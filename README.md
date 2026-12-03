# Persistent message broker (work in progress)

A single-node, RabbitMQ-inspired message broker in Node.js and TypeScript. Behavior is defined by [`docs/broker-contract.md`](docs/broker-contract.md); implementation and tests must follow it.

**Current milestone: bounded consumption, overload handling, requeue on disconnect, and heartbeat detection of silent peers, on top of the in-memory broker served over TCP.** A worker can hold one job while another keeps completing others. If the holder's connection closes, its job goes back to ready for another worker. If producers fill the broker, the next publish is explicitly rejected and enqueues nothing. There is no persistence or crash recovery yet. Everything the broker holds is volatile, so its `enqueued` and `accepted` responses are **not** the contract's durable confirmations.

### Current limitations

- **Restarting the broker loses all state.** Queues, bindings, and every message are in memory only. There is no crash recovery.
- **Silent peers are detected by heartbeats, approximately and only for connection liveness.** A peer that stays connected but stops answering is closed after roughly the idle interval plus the grace period (defaults 15 s + 10 s, plus up to one sweep tick). There is still no job deadline or acknowledgement timeout: a live worker may hold a delivery as long as it likes. A peer that is alive at the TCP level but never acknowledges is not touched.
- **Existing clients must answer pings.** Heartbeats were added to protocol v1 without a version bump or negotiation, so a client that does not answer pings (and sends nothing else) is closed after the idle interval plus grace. See "Heartbeats".
- **Delivery is still at-least-once.** A worker that finished its side effect and then disconnected before its acknowledgement was accepted will see the job again (`redelivered: true`). Handlers must be idempotent and deduplicate on `messageId`.
- **Not bounded yet:** the number of declared queues, bindings, and open connections. The budgets below bound only queue copies and retained payload bytes.
- No authentication and no push-based delivery. The broker binds to loopback by default; do not expose it to a network.

## Layout

| Path | Purpose | State |
|---|---|---|
| `packages/protocol` | Wire protocol shared by broker and SDK: framing, limits, validation, message types | Implemented |
| `packages/broker` | Node.js broker process | In-memory queue and direct-routing core (`src/core.ts`) served over TCP (`src/server.ts`); long-running |
| `packages/sdk` | TypeScript client SDK | `BrokerClient`: connect, declare, bind, publish, claim, acknowledge |
| `packages/console` | React management console (Vite) | Builds and renders a static shell |
| `packages/demo` | Demo producer, worker, CSV export handler | A fixture-file demo (no broker) and a TCP demo through the broker and SDK |

## Requirements

Node.js 22.18 or newer (developed on 24; `.nvmrc` says 24) and pnpm. TypeScript sources run directly under Node's built-in type stripping, so the dev commands need no extra tooling.

## Commands (run from the repository root; PowerShell or Linux)

```
pnpm install            # install (use --frozen-lockfile in CI)
pnpm typecheck          # strict tsc across all packages
pnpm build              # tsc for node packages, vite build for the console
pnpm test               # node:test suites in protocol, sdk, broker and demo
pnpm demo               # fixture-file demo, no broker (see below)
pnpm demo:tcp           # real round trip over TCP through the broker and SDK
pnpm broker             # run the broker (default 127.0.0.1:7070); stop with Ctrl+C
pnpm console            # Vite dev server for the console
```

## The fixture demo (temporary, not broker delivery)

`pnpm demo` runs one producer process, then two worker processes (`worker-1`, `worker-2`) that each read the **same local fixture file**. There is no broker in this path. This path predates the broker protocol and is kept as a baseline; the file stands in for a message only so the export handler can run on its own. The real round trip is `pnpm demo:tcp`. A real broker would hand each queue copy to one worker at a time; here both workers process the same file on purpose, to show that reprocessing is safe.

- Producer: writes a deterministic `report.requested` fixture to `packages/demo/.data/fixtures/report-requested.json`. It does not publish anything.
- Worker: `node packages/demo/src/worker.ts --worker-id <id> --fixture <path> [--out-dir <dir>]`. The output directory defaults to `EXPORT_DIR`, then `.data/exports` relative to the working directory (`pnpm demo` runs from `packages/demo`, so exports land in `packages/demo/.data/exports/`). Both `.data` folders are ignored by Git.
- Export file name: a readable slug of the job ID plus a hash of the exact ID (for example `demo-report-0001-99669d5ebb178adc.csv`), so any job ID maps to a safe, distinct name.
- Output: the CSV is built in a uniquely named temporary file in the output directory, then renamed into place, so the final file is never partial. Reprocessing the same job rewrites identical bytes and leaves one file.

### What the worker's result means

When the export handler returns, **the CSV has been written, and nothing more.** It is not an acknowledgement and not a durable completion; logs say "export written" for that reason. The handler also does not flush to disk, so a written file is not crash-durable. In the contract, "acknowledged" and "complete" will mean that the broker durably recorded completion for a specific queue copy, and a future broker acknowledgement response will mean exactly that. Delivery can repeat, so exports must be idempotent. That is why reprocessing a job here is safe.

The `jobId` is a caller-supplied business identifier. It is independent of the broker message ID and delivery ID, which the broker assigns and the demo only logs.

## Running the broker

`pnpm broker` starts a long-running TCP server on `127.0.0.1:7070`. Override with `--host` / `--port` (for example `node packages/broker/src/main.ts --port 0`) or the `BROKER_HOST` / `BROKER_PORT` environment variables. Port 0 picks a free port. Flow-control budgets are described under "Tuning and overload". Once it is accepting connections it prints a readiness line, which the TCP demo waits for:

```
broker listening host=127.0.0.1 port=7070
```

Each connection gets a server-generated, opaque consumer identity. Acknowledgement ownership comes from that identity, never from anything a client sends: a delivery can only be acknowledged by the connection that claimed it, and any other connection gets `stale`.

## The TCP demo

`pnpm demo:tcp` starts a broker on a free port and waits for its readiness line. A producer process then publishes a `report.requested` fixture through the SDK. A separate worker process claims it through the SDK, validates the payload it received, runs the CSV export handler, and acknowledges only after the handler succeeds. The demo checks the CSV, confirms the acknowledged message is not delivered again, and stops every process it started, on success or failure. Output lands in `packages/demo/.data/tcp-exports/` (ignored by Git).

The worker claims once and exits; continuous consumption and scheduling come later. "Export written" still means only that the CSV was written. The broker's `accepted` response means only that the broker's in-memory state changed.

## Wire protocol (version 1)

Newline-delimited UTF-8 JSON over TCP. Each frame is one JSON object followed by `\n`. Every request carries a client-chosen string `id` (1-64 characters), and the response echoes it, so responses can be matched out of order. Payload bytes are standard base64. The consumer identity is never on the wire.

| Operation | Request fields | Result `kind` |
|---|---|---|
| `declareQueue` | `queue` | `declared` |
| `bind` | `queue`, `routingKey` | `bound` |
| `publish` | `routingKey`, `payload` | `enqueued` (`messageId`, `queues`), `unroutable`, or `rejected` (`reason`) |
| `claim` | `queue` | `delivery` (`queue`, `messageId`, `deliveryId`, `payload`, `redelivered`), `empty`, or `at_limit` |
| `acknowledge` | `queue`, `deliveryId` | `accepted` or `stale` |

How a client should handle each outcome:

| Outcome | Meaning | What to do |
|---|---|---|
| `enqueued` | Recorded in broker memory for each listed queue. Not durable | Done |
| `unroutable` | No queue is bound to that key. Nothing was enqueued | Fix routing; retrying changes nothing |
| `rejected` | The broker is full (`copy_budget` or `byte_budget`). **Definitely** not enqueued, zero copies, no capacity used | Back off, then publish again. This is safe: it cannot duplicate. Capacity returns as workers acknowledge |
| `delivery` | You now hold this job and one unit of credit | Do the work, then acknowledge. `redelivered: true` means an earlier attempt was lost; `false` guarantees nothing |
| `empty` | Nothing is ready in that queue. You have credit | Ask again when *you* choose. The broker does not push or hold the request open |
| `at_limit` | This connection holds its prefetch limit across all queues | Do not poll. Acknowledge a held delivery on this connection first. The queue may have work |
| `accepted` | The delivery is complete (in memory). Releases one credit | Done |
| `stale` | Not your current delivery (unknown, repeated, someone else's, or requeued after a disconnect). Nothing changed and no credit was released | Do not retry. Treat the job as no longer yours |

**Compatibility.** These outcomes and the `redelivered` field were added to protocol version 1 without a version bump. Broker and SDK are developed and shipped together and no released client exists. An older SDK would treat `rejected`, `at_limit` or a delivery without `redelivered` as a protocol violation. Once clients can outlive their broker, a new response outcome needs a version bump or negotiation.

Every request also carries `"v": 1` and `"op"`. Unknown fields are rejected. Worked example (UUIDs shortened), one frame per line; `→` is client to broker and `←` is broker to client:

```
→ {"v":1,"id":"1","op":"declareQueue","queue":"reports"}
← {"v":1,"id":"1","ok":true,"result":{"kind":"declared"}}
→ {"v":1,"id":"2","op":"bind","queue":"reports","routingKey":"report.requested"}
← {"v":1,"id":"2","ok":true,"result":{"kind":"bound"}}
→ {"v":1,"id":"3","op":"publish","routingKey":"report.requested","payload":"aGVsbG8="}
← {"v":1,"id":"3","ok":true,"result":{"kind":"enqueued","messageId":"be9be0ac-…","queues":["reports"]}}
→ {"v":1,"id":"4","op":"claim","queue":"reports"}
← {"v":1,"id":"4","ok":true,"result":{"kind":"delivery","queue":"reports","messageId":"be9be0ac-…","deliveryId":"7dd61fe9-…","payload":"aGVsbG8=","redelivered":false}}
→ {"v":1,"id":"4b","op":"claim","queue":"reports"}
← {"v":1,"id":"4b","ok":true,"result":{"kind":"at_limit"}}
→ {"v":1,"id":"5","op":"acknowledge","queue":"reports","deliveryId":"7dd61fe9-…"}
← {"v":1,"id":"5","ok":true,"result":{"kind":"accepted"}}
→ {"v":1,"id":"6","op":"acknowledge","queue":"reports","deliveryId":"7dd61fe9-…"}
← {"v":1,"id":"6","ok":true,"result":{"kind":"stale"}}
→ {"v":1,"id":"6b","op":"publish","routingKey":"report.requested","payload":"aGVsbG8="}
← {"v":1,"id":"6b","ok":true,"result":{"kind":"rejected","reason":"copy_budget"}}   (only when the broker is full)
→ {"v":1,"id":"7","op":"claim","queue":"missing"}
← {"v":1,"id":"7","ok":false,"error":{"code":"unknown_queue","message":"queue is not declared: \"missing\""}}
```

### Limits

| Limit | Value |
|---|---|
| Frame size, excluding the newline, either direction | 512 KiB (524,288 bytes), enforced as bytes arrive, including unterminated frames |
| Payload | 256 KiB (262,144 bytes) raw. Its base64 form is about 349,528 characters, so even a maximum delivery response (with worst-case names) fits in a frame |
| Queue name, routing key, delivery ID | 255 UTF-8 bytes |
| Request ID | 64 characters |
| SDK requests in flight per connection | 16 by default (`maxInFlight`) |
| SDK requests waiting locally | 128 by default (`maxQueued`); beyond that, calls reject with `ClientOverloadedError` and nothing is sent |
| Unacknowledged deliveries per connection (prefetch) | 1 by default, shared across all queues on that connection. Enforced by the broker, not the SDK |
| Queue copies not yet complete, broker-wide | 10,000 by default. Ready **and** claimed copies count, and a message in N queues is N copies |
| Retained payload bytes, broker-wide | 64 MiB by default. Each message is counted once, however many queues it reached, until its last copy completes |

### Tuning and overload

The three broker budgets are set with flags or environment variables (flag wins), and `pnpm broker` prints the effective values at startup:

| Setting | Flag | Environment variable | Default |
|---|---|---|---|
| Prefetch per connection | `--prefetch` | `BROKER_PREFETCH` | 1 |
| Max queue copies | `--max-copies` | `BROKER_MAX_COPIES` | 10,000 |
| Max retained payload bytes | `--max-payload-bytes` | `BROKER_MAX_RETAINED_BYTES` | 67,108,864 (64 MiB) |

The byte budget must be at least 262,144 (the protocol's payload limit), or a maximum-size message could never be published. The defaults suit a small VM: retained payloads cannot exceed 64 MiB (at most 256 maximum-size messages), and 10,000 copies add a few MB of bookkeeping. Payload bytes live in typed arrays, which are mostly allocated outside the JS heap. Budgets bound broker memory, not the number of queues, bindings, or connections.

**How admission works.** A publish resolves its destination queues, checks both budgets against the *whole* fan-out, and only then enqueues. If either budget would be exceeded, it is `rejected` with zero copies and no capacity used. A fan-out that would fit in only some queues is rejected entirely. An `unroutable` publish consumes nothing. Capacity is held until completion: claiming a job, a worker disconnecting, and redelivery neither consume extra capacity nor free any. A copy's slot is released when it is acknowledged, and a payload's bytes when its last copy is.

**Slow readers.** The server answers a connection's requests one at a time and stops reading that connection while its socket is backed up. A client that sends requests but never reads replies stalls only itself: unsent responses are bounded by the socket buffer plus one response, other connections keep working, and the server resumes when the client reads.

### Requeue on disconnect

When the server observes a connection close (including after an error), everything that connection held goes back to ready, exactly once. Each copy keeps its message ID and queue and gets a fresh delivery ID on its next claim; the old delivery ID is dead and its acknowledgement is `stale`. Copies already completed, in this or other queues, are untouched. This also covers a claim the broker granted just before the socket died, whose response the client never saw.

**Ready order.** Returned copies are served before never-claimed ones. Copies returned by one disconnect keep their original enqueue order; copies from earlier disconnects go first. The contract promises no order after a redelivery (section 7), so consumers must not rely on this. First delivery of never-claimed copies is still in publish order.

### Heartbeats

The broker probes idle connections so a silent peer (hung process, partition, half-open socket) does not hold deliveries forever. When the broker declares a peer dead it destroys that socket; the normal close path then requeues what the connection held, exactly once, and `connection-closed` is emitted only after that cleanup finished.

**Frames.** Heartbeats are not requests or responses. They have no `id`, `op` or `ok`, consume no credit, and cannot settle an SDK request:

```
broker -> client   {"v":1,"heartbeat":"ping"}
client -> broker   {"v":1,"heartbeat":"pong"}
```

Exactly those two keys. A malformed heartbeat from a client gets `invalid_request`; from the broker it is a protocol violation and the SDK closes the connection.

**Automatic, not negotiated.** There is no handshake. The broker always sends pings unless disabled, and the SDK answers every ping on its own, even while the application is waiting on a long job (it is answered from the socket's read path, not from application code). Heartbeats were added to v1 without a version bump, consistent with the v1 policy (additive frames, no released clients). **A raw TCP client must do one of these:** reply to each ping with the pong frame, send any other frame (any inbound bytes count as liveness) at least once per idle interval, or run against a broker started with the interval set to 0.

**Timing (approximate).** A connection that has sent nothing for `interval` ms gets one ping. If it then sends nothing for `grace` ms it is closed. Any inbound data resets both. One shared timer sweeps all connections every `max(5 ms, min(interval, grace) / 4)`, so detection takes about `interval + grace` plus up to one tick, never a guaranteed bound. Time is measured with a monotonic clock. At most one ping is outstanding per connection.

**Backpressure.** No ping is written while the socket is backed up, so pings never pile up behind a blocked write. A connection whose writes stay blocked for `interval + grace` is treated as dead.

| Setting | Flag | Environment | Default |
| --- | --- | --- | --- |
| Idle time before a probe (0 disables heartbeats) | `--heartbeat-interval-ms` | `BROKER_HEARTBEAT_INTERVAL_MS` | 15000 |
| Silence allowed after a probe | `--heartbeat-grace-ms` | `BROKER_HEARTBEAT_GRACE_MS` | 10000 |

Keep the grace longer than the worst pause a healthy peer can have in its event loop. A worker that blocks its event loop (a tight synchronous loop) cannot answer pings and will be closed; that is intended.

### Error codes

A request that fails validation or cannot be executed gets `{"ok":false,"error":{"code","message"}}` and the connection stays open. The exception is `frame_too_large`: the broker sends that error and then closes that one connection. Other connections are never affected.

| Code | Meaning |
|---|---|
| `malformed_frame` | Not valid UTF-8 JSON, or not a JSON object. `id` is null |
| `unsupported_version` | `v` is not 1 |
| `unknown_operation` | `op` is not one of the five operations |
| `invalid_request` | Missing, extra, or badly typed fields, bad base64, a name over its limit, or a missing or invalid `id` (then the response `id` is null) |
| `payload_too_large` | Payload over 256 KiB |
| `frame_too_large` | A frame over 512 KiB. `id` is null. The connection is closed |
| `unknown_queue` | The queue was never declared |
| `internal_error` | Unexpected broker fault |

## SDK

```ts
import { BrokerClient } from "@broker/sdk";

const client = await BrokerClient.connect({ port: 7070 });
await client.declareQueue("reports");
await client.bind({ queue: "reports", routingKey: "report.requested" });

await client.publish({ routingKey: "report.requested", payload: new TextEncoder().encode("hello") });
const claimed = await client.claim({ queue: "reports" });
if (claimed.kind === "delivery") {
  await client.acknowledge({ queue: "reports", deliveryId: claimed.deliveryId }); // { kind: "accepted" }
}
await client.close();
```

Requests are pipelined and matched to callers by ID. The SDK writes at most `maxInFlight` requests at a time, holds at most `maxQueued` more, and stops writing while the socket is backed up.

**Connection loss and unknown outcomes.** When the connection closes, every pending call settles exactly once with a `ConnectionClosedError`. Its `outcome` says what is known:

- `"not-sent"`: the request never reached the socket, so it was definitely not applied.
- `"unknown"`: the request was written but no response arrived. The broker may or may not have applied it. A publish may have created a message (a retry may duplicate it). An acknowledgement may or may not have completed the delivery. A claim may have been granted to the dead connection; once the broker sees that connection close, it returns the copy to ready (and the next claim shows `redelivered: true`).

This is not the same as a `rejected` publish, which is a normal result: the broker answered, and it is certain nothing was enqueued, so publishing again later is safe. Overload is never reported as an error or an unknown outcome.

The SDK never retries or reconnects on its own. A request the broker refuses as invalid rejects with `BrokerError` and a stable `code`.

**Worker loop sketch.** Claim; on `delivery`, do the work and acknowledge; on `empty`, wait however long suits you before asking again; on `at_limit`, acknowledge what you already hold. Never loop on `at_limit` or `empty` without waiting or making progress.
