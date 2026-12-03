# InterviewerAI job API

A private HTTPS API for one external application. It sits in front of one durable queue, `interviewer-ai`, on the same service and origin as the public walkthrough. It has three endpoints: publish, claim, acknowledge.

The behavioral contract is `docs/broker-contract.md`. This document describes only the HTTP surface and its lease rules. "Acknowledged" and "complete" mean what the contract says: the queue copy's completion is durably recorded. Your worker finishing its own work is not an acknowledgement.

## What goes through the queue

Only identifiers. A job is `type`, `interviewId` and `jobId`. Any other field is rejected with `unknown_field`, so transcripts, résumés, answers and Gemini credentials cannot enter the broker through this API. The worker fetches the real content from InterviewerAI using `interviewId`.

| Field | Rule |
|---|---|
| `type` | `interview.plan` or `interview.evaluate` |
| `interviewId` | 1-128 characters: letters, digits, `.` `_` `:` `-`, starting with a letter or digit |
| `jobId` | same rule. Stable: use the same value on every retry of the same unit of work |

Delivery is at least once. The same job can reach a worker more than once (lease expiry, a lost acknowledgement, a producer retry after an unknown publish outcome). **The worker must be idempotent and deduplicate on `jobId`.** The `messageId` is stable across redeliveries of one publish; a producer retry creates a new `messageId` for the same `jobId`.

## Authentication

Send `Authorization: Bearer <token>` on every request. Two tokens, two roles:

| Token | Opens |
|---|---|
| producer (`INTERVIEWER_PRODUCER_TOKEN`) | `POST /api/v1/jobs` only |
| worker (`INTERVIEWER_WORKER_TOKEN`) | `POST /api/v1/jobs/claim` and `POST /api/v1/jobs/ack` only |

A missing token gets `401` (with `WWW-Authenticate: Bearer`). A wrong token, or the right token on the wrong endpoint, gets `403`. Authentication happens before the body is read. Tokens are compared in constant time and are never logged.

Every error body has the same shape: `{"error":{"code":"...","message":"..."}}`.

## Publish a job

```sh
curl -sS -X POST "$BASE/api/v1/jobs" \
  -H "Authorization: Bearer $INTERVIEWER_PRODUCER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"type":"interview.plan","interviewId":"iv-8841","jobId":"plan-iv-8841-1"}'
```

`201 Created`, only after the broker has durably recorded the job (written and synced to disk):

```json
{"status":"queued","durable":true,"type":"interview.plan","interviewId":"iv-8841","jobId":"plan-iv-8841-1","messageId":"c3bb001f-f91a-422f-be0a-7b1a555bb362"}
```

| Status | `error.code` | Meaning and what to do |
|---|---|---|
| 400 | `invalid_json`, `invalid_type`, `invalid_field`, `unknown_field` | Fix the request. Nothing was queued. |
| 401 / 403 | `unauthorized` / `forbidden` | Token missing / wrong for this endpoint. |
| 413 / 415 | `body_too_large` / `unsupported_media_type` | Body over 4 KiB / not `application/json`. |
| 429 | `queue_full` | The broker is at its capacity limit. Nothing was queued. Retry after `Retry-After` seconds. |
| 502 | `publish_outcome_unknown` | The connection dropped before confirmation. The job **may** be queued. Retrying is safe because the worker deduplicates on `jobId`. |
| 503 | `broker_unavailable`, `queue_unavailable` | Nothing was queued. Retry after `Retry-After` seconds. |

## Claim a job (worker)

```sh
curl -sS -i -X POST "$BASE/api/v1/jobs/claim" \
  -H "Authorization: Bearer $INTERVIEWER_WORKER_TOKEN"
```

`204 No Content` when the queue is empty. Poll again later; the service neither pushes nor holds the request open.

`200 OK` when a job was claimed:

```json
{"job":{"type":"interview.plan","interviewId":"iv-8841","jobId":"plan-iv-8841-1","messageId":"c3bb001f-f91a-422f-be0a-7b1a555bb362"},"redelivered":false,"receipt":"MeqdgCjobhOhSCuf_RHIODKvl0BGlAgHmts6nT35qmY","leaseExpiresAt":"2026-12-03T18:32:55.253Z","leaseSeconds":5}
```

- `receipt` is opaque. Keep it, and send it back to acknowledge. It is valid for exactly this attempt.
- `leaseExpiresAt` / `leaseSeconds` say how long you hold the job. Acknowledge before then.
- `redelivered: true` guarantees this job was handed out before and that attempt was lost. `false` guarantees nothing; do not read it as "first time".

| Status | `error.code` | Meaning and what to do |
|---|---|---|
| 401 / 403 | `unauthorized` / `forbidden` | As above. |
| 429 | `too_many_leases` | The bound on outstanding leases is reached (`INTERVIEWER_MAX_LEASES`). Acknowledge a job or wait for a lease to expire. See `Retry-After`. |
| 500 | `invalid_job` | The next job in the queue is not one this service published. It was released untouched; an operator must look at it. |
| 503 | `broker_unavailable` | Retry later. |

## Acknowledge a job (worker)

```sh
curl -sS -X POST "$BASE/api/v1/jobs/ack" \
  -H "Authorization: Bearer $INTERVIEWER_WORKER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"receipt":"MeqdgCjobhOhSCuf_RHIODKvl0BGlAgHmts6nT35qmY"}'
```

`200 OK`, only after the broker has durably recorded the queue copy as complete. It will never be delivered again:

```json
{"status":"acknowledged","durable":true,"jobId":"plan-iv-8841-1"}
```

The receipt goes in the body, never in the URL.

| Status | `error.code` | Meaning and what to do |
|---|---|---|
| 200 | | `"status":"already_acknowledged"` if you repeat an ack that was already confirmed (for example after a lost response). Harmless. |
| 400 | `invalid_body` | The body must be exactly `{"receipt":"..."}`. |
| 409 | `stale_receipt` | The receipt does not name a current lease: the lease expired, the receipt belongs to an earlier attempt, or the service restarted. **Nothing changed.** The job is, or will be, claimable again; do not retry this receipt. |
| 409 | `ack_in_progress` | Another request is already acknowledging this receipt. |
| 502 | `ack_outcome_unknown` / `ack_failed` | The connection dropped before confirmation. The job may or may not be complete and may be delivered again; deduplicate on `jobId`. |

## Lease behavior

- A claimed job belongs to one broker connection that the service keeps open for you, one connection per outstanding lease. **The HTTP request ending does not release the job.** The job stays yours until you acknowledge or the lease expires.
- **Expiry.** When `leaseExpiresAt` passes, the service closes that connection. The broker notices the close and returns the same message to ready, with a new delivery ID. The next claim returns it with `redelivered: true` and a **new** receipt. The old receipt is dead and gets `409 stale_receipt`, so it can never acknowledge the newer attempt. Because the broker applies the close asynchronously, the job can show up a moment after the expiry; poll.
- **Restart.** Leases and receipts live only in the service's memory and the broker's connections end with the process. After a restart (a deploy, a crash), the broker's journal recovery makes every unfinished job ready again. Receipts from before the restart get `409 stale_receipt`.
- **Choosing the duration.** `INTERVIEWER_LEASE_SECONDS` (default 900, allowed 5 to 86400) must be longer than the worker's maximum execution time, including Gemini calls and retries. A job still running when its lease expires will be delivered to another attempt while the first is still working; the late acknowledgement is rejected. There is no renewal endpoint.
- **Bound.** At most `INTERVIEWER_MAX_LEASES` (default 16, allowed 1 to 256) jobs are leased at once; further claims get `429 too_many_leases`.
- A worker that crashes simply stops; its lease expires and the job is redelivered.

## Railway variables

| Variable | Required | Meaning |
|---|---|---|
| `INTERVIEWER_PRODUCER_TOKEN` | yes, to enable | Bearer token for `POST /api/v1/jobs`. At least 32 characters; must differ from the worker token. |
| `INTERVIEWER_WORKER_TOKEN` | yes, to enable | Bearer token for claim and ack. At least 32 characters. |
| `INTERVIEWER_LEASE_SECONDS` | no | Lease duration. Default `900`. |
| `INTERVIEWER_MAX_LEASES` | no | Most simultaneous leased jobs. Default `16`. |

Generate each token with, for example, `node -e "console.log(require('crypto').randomBytes(32).toString('base64url'))"`. Set them as Railway service variables, not in the repository, and share the producer token only with the producer and the worker token only with the worker.

If either token is missing, or invalid (too short, or equal), the endpoints are not mounted (they answer 404), the `interviewer-ai` queue is not declared, and the service starts exactly as before. The reason is logged, never the value. Redeploy after changing variables. Keep running **one replica**; the journal is owned by a single process.

The base URL is the service's public origin (`PUBLIC_ORIGIN`), over HTTPS.

## What the public Operations page shows

The Operations page lists `interviewer-ai` (marked "private") from real broker state, with the same definitions as every queue: ready, in flight, outstanding, workers holding deliveries and oldest-ready age. The row stays visible when the queue is idle. The broker-wide Ready and In flight totals include it. Selecting the row shows Recent activity: time, event type and attempt number for durable publish, claim, return to ready (the lease expired or its connection closed; the broker cannot tell which) and "Broker acknowledged". That last label means the queue copy's completion is durably recorded. It says nothing about whether the worker's own work succeeded. History is process-local, bounded by the usual timeline limits, and starts when the process started.

The server builds this view from an explicit allowlist (queue name, counts, ages, event kind, attempt number) and applies it to `/api/snapshot`, `/api/queues`, `/api/timeline` and the SSE stream. Payloads, `interviewId`, `jobId`, message and delivery IDs, receipts, tokens and connection labels are not sent to the browser for this queue, and its connections are not listed. Public access stays read-only. Tokens and receipts are not logged: the log records only lease events by `jobId`. A receipt exists in memory only as a SHA-256 digest.
