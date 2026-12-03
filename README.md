# Persistent message broker (work in progress)

A single-node, RabbitMQ-inspired message broker in Node.js and TypeScript. Behavior is defined by [`docs/broker-contract.md`](docs/broker-contract.md); implementation and tests must follow it.

**Current milestone: restart recovery and disk reclamation for the durable journal, on top of durable confirmations, bounded consumption, requeue on disconnect and heartbeats.** A worker can hold one job while another keeps completing others. If the holder's connection closes, its job goes back to ready for another worker. If producers fill the broker, the next publish is explicitly rejected and enqueues nothing. Started with `--data-dir` (see "Durable mode") the broker journals its state and answers `confirmed` / `ack_confirmed` only after a synced write. Restarting on the same directory resumes every queue copy that was not complete. Without `--data-dir` everything is volatile, and `enqueued` and `accepted` are **not** the contract's durable confirmations.

### Current limitations

- **Durable mode survives a process crash; power loss is only as good as the disk.** Recovery is tested by killing the broker process (`SIGKILL`). Power-loss behavior was not tested: it relies on `fsync` and on the filesystem and drive honoring it (contract A1). Memory mode (no `--data-dir`) loses everything on every restart.
- **One data directory, one local filesystem, one host.** The ownership lock needs hard links and process IDs; network and shared filesystems are unsupported (see "Recovery, compaction and disk space").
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
| `packages/console` | React operations console (Vite) | Queue table, activity timeline, connections, demo controls; served by the broker's management listener |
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
pnpm verify:recovery    # kill a worker and the broker mid-flight, restart, reconcile (see below)
pnpm bench:broker       # durable-mode benchmark: latency, throughput, drain, restart (see Benchmark)
pnpm demo:console      # durable broker + operations console + two demo workers (see Operations console)
pnpm build:production  # build the console assets the production start serves
node packages/demo/src/start-production.ts   # production start (pnpm start:production); see Visitor walkthrough and production start
pnpm broker             # run the broker (default 127.0.0.1:7070); stop with Ctrl+C
pnpm console            # Vite dev server for the console (needs a broker started with --management-port; use demo:console for the full demo)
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

### Durable mode

```
node packages/broker/src/main.ts --data-dir ./.data/broker
```

Run the same command again to restart: the broker recovers the journal first and only then listens. (Equivalent: `BROKER_DATA_DIR`. Relative paths resolve against the directory you run the command from, which is why this runs `node` from the repository root: `pnpm broker` runs inside `packages/broker`, so pass it an absolute path.) The directory is created if needed. Without `--data-dir` the broker is in memory mode and nothing below applies.

**What is journaled.** One append-only file, `journal.log`, written by a single writer: queue declarations, bindings, each accepted publish (stable message ID, payload, and the complete set of destination queues in one record) and each completed queue copy (message ID and queue). Claims, delivery IDs, prefetch credit, delivery attempts, connections and heartbeats are never written. Records are `[length][crc32][type][fields]` behind an 8-byte versioned header (format in `packages/broker/src/journal-format.ts`), so replay can tell a complete record from a torn tail. A publish whose record would exceed 1 MiB (payload plus every destination name, so a very wide fan-out) is `rejected` with reason `record_size`.

**What each success response guarantees.** The responses differ by mode, and the two sets never mix:

| Operation | Memory mode | Durable mode |
|---|---|---|
| declare queue | `declared`: in memory only | `declare_confirmed`: on disk |
| bind | `bound`: in memory only | `bind_confirmed`: on disk |
| publish | `enqueued`: in memory only | `confirmed`: the message and all its destination queues are written and synced; it survives a broker crash and is never exposed to workers earlier |
| acknowledge | `accepted`: in memory only | `ack_confirmed`: this queue copy's completion is written and synced; it will never be redelivered. Says nothing about the message's copies in other queues |

`unroutable`, `rejected` and `stale` keep their meanings and are definite answers. `rejected` and `unroutable` mean nothing was recorded. Durable here means what the storage layer reports after `fsync`; power-loss behavior is only as good as the disk (contract A1).

**Ordering and visibility.** A queue, binding or message becomes visible to other clients only after its record is durable. A publish holds admission budget from the moment it is accepted, so concurrent producers cannot oversubscribe while disks are busy. An acknowledgement is validated once and then the copy is Completing: a second acknowledgement of the same delivery waits for the same flush and gets the same `ack_confirmed`, and a disconnect meanwhile does not requeue it. If the flush then succeeds the copy is complete even though its worker is gone.

**Group commit.** Concurrent operations share a sync. An idle journal flushes the next event-loop turn, so a lone publish does not wait for company; operations that arrive during a sync go in the next batch (at most 512 records or 4 MiB), and at most 16 MiB of unsynced records are pending before further operations wait. A connection pipelines at most 32 durable requests; declarations and bindings wait for earlier requests of that connection and block later ones, so declare-then-bind works pipelined. Responses can arrive in a different order than the requests, which is why they carry the request ID.

**Storage failure.** If a write or sync fails, the broker stops serving: it emits `storage-failure`, stops listening, and closes every connection **without answering** the requests that were waiting on the disk. Clients see a `ConnectionClosedError` with outcome `unknown`: the record may or may not be on disk, nothing says a retry is safe, and a retried publish is a new message. The process exits with code 4. The journal file is left as it was, and restarting recovers whatever complete records reached it, **including records whose clients never got a response** (a complete valid record is honored).

**Orderly shutdown** (`SIGINT`/`SIGTERM`) stops reading new requests, finishes the flush for what was already admitted, sends those responses, then closes connections and the journal. `kill -9` runs none of that: a confirmed response is already on disk, an unconfirmed one may or may not be.

### Recovery, compaction and disk space

**Recovery** runs before the broker listens, and nothing is accepted until it succeeds. The journal is streamed with bounded reads (about 1.3 MiB of buffer, however long the history), so memory use is the recovered backlog, not the history. It rebuilds declared queues, bindings, and every message that still has a queue copy owed, using the destination set stored in each publish record (later bindings never receive older messages). A copy with a durable completion stays complete even if another queue still owes the same message. Every remaining copy is ready, in publish order, with a fresh delivery ID when claimed; connections, claims, credit and heartbeats are gone. `redelivered` is `false` after a restart: the disk cannot say whether a copy was ever dispatched (contract A6), so treat it as "unknown", never "first time". Handlers must still be idempotent. Replay does not go through publish admission and writes nothing: a backlog above a newly lowered `--max-copies` or byte budget is kept whole, workers drain it, and new publishes are `rejected` until it fits.

**Tail repair policy.**
- A final record that is *incomplete* (the file ends inside it) is a torn write from a crash. It was never confirmed, so it is cut off: the broker logs the offset and discarded byte count, truncates to the last valid boundary, syncs, and then appends.
- *Anything else* refuses to start (exit code 3) and leaves the file untouched: a checksum failure (including on a complete final record), an impossible length, a bad header, or records that contradict earlier ones (a bind to an undeclared queue, a completion of a copy that was never owed). The message gives the file and byte offset. The broker never skips past damage. Restore from a backup, or move the file aside to start empty. A tail that was zero-filled by the filesystem after a power loss looks like corruption and is also refused.

**Compaction.** Completed history is reclaimed by rewriting the live state into a new journal file with the same record format: topology, then each message once, with only the destinations it still owes. It runs automatically when the journal is at least `--compact-min-bytes` (default 16 MiB; `0` disables), has more than doubled since the last compaction, and at least half of it is completed history. A journal that is mostly live backlog is therefore not rewritten repeatedly. While it runs, durable mutations (publish, acknowledge, declare, bind) are **held, not refused**, for about the time it takes to write the live backlog and sync it (the pause is logged); claims, heartbeats and connections are unaffected, and held work is bounded by the connection pipeline limit and the admission budgets.

Cutover: the replacement is written to `journal.<n+1>.tmp` in the same directory, synced, re-read and checked against the state it was written from, and only then renamed to `journal.<n+1>.log`, a name that did not exist. The journal with the **highest generation number** is authoritative (`journal.log` is generation 0, the Step 7 name). A crash before the rename leaves the old journal authoritative and a `.tmp` file; a crash after it leaves two complete journals and the higher one wins. Startup validates the authoritative file first, then deletes `.tmp` files and older generations; it never chooses by timestamp. If a compaction fails (including no space), the `.tmp` file is removed, the old journal stays authoritative, a warning is logged, and automatic compaction waits for the journal to grow before trying again. Compaction does not start unless the filesystem reports room for the replacement.

**Disk headroom.** Free space (from `statfs`) is sampled at start, every second and after flushes. While free space minus unsynced bytes is below `--min-free-bytes` (default 64 MiB; `0` disables), new publishes get `rejected` with reason `disk_space` (definite: nothing was recorded). Acknowledgements, claims, declarations and bindings are still accepted, so workers can drain and compaction can reclaim space; publishing resumes automatically. This is advisory: on a filesystem shared with other writers, or with quotas the free-space figure does not show, space can vanish between samples. A write that then fails with `ENOSPC` is a storage failure (above), and unreadable free space turns the check off with a warning.

**Ownership lock.** The directory is owned through `journal.lock.<n>` files: a broker claims generation n+1 by hard-linking a private file that already names it (`pid:uuid`) to `journal.lock.<n+1>`, which succeeds for exactly one contender, and refuses to start if the highest lock belongs to a live process. A crashed broker's lock is taken over the same way, without unlinking anything first, so two brokers restarting at the same moment cannot both win. Releasing writes a "released" marker instead of deleting, so generation numbers never go back. Supported: a local filesystem with hard links (NTFS, ext4, xfs, APFS) with all brokers on one host. Not supported: network or shared filesystems (a pid means nothing across hosts, and hard-link semantics vary). If a reused process ID makes a dead broker's lock look alive, startup refuses with instructions: make sure no broker runs, delete `journal.lock.*` in the directory, start again. The lock is advisory, so someone deleting it while a broker runs defeats it.

**Not here yet:** `already-complete` answers, hosted Grafana Cloud wiring. The `confirmed` and `ack_confirmed` outcomes are additions to protocol v1 without a version bump, like the earlier ones, so use the SDK built with this broker.

## Benchmark

`pnpm bench:broker` (tens of seconds) measures the durable broker the way a client sees it. The broker is its own process on a fresh temporary directory per case; the benchmark drives it over loopback TCP with the public SDK and times with a monotonic clock. Options: `--messages`, `--backlog`, `--restart-backlog`, `--in-flight`, `--warmup`, `--rounds`, `--payload-bytes`, `--data-root` (put the data directory on the disk you want to test; on Linux the default `/tmp` may be tmpfs, which makes sync nearly free), `--case-timeout-s`. It exits nonzero and marks a row **INCOMPLETE** if anything was not published and acknowledged, or hit a deadline.

**Definitions.** *Confirm latency* runs from calling `publish()` to receiving `confirmed`. *Acked copies/s* counts only copies that got `ack_confirmed` (a worker finishing is not that). Every case has one queue and one copy per publish, so messages and copies are equal. Rejected, failed and unknown outcomes are counted separately and never enter latency percentiles. Percentiles are nearest-rank over the stated sample count. Broker RSS is sampled about every 200 ms (a peak between samples is missed).

**Workload.** Durable mode, broker prefetch 8, 1024-byte payload, 100 warm-up messages outside every timed window. A worker claims one delivery, acknowledges it, then claims the next. Steady-state workers wait on an in-process signal raised when a publish is confirmed instead of polling; drain-only workers stop at the first `empty`.

| Case | Setup |
|---|---|
| serial producer | 1000 messages, one outstanding publish, one worker draining |
| concurrent producer | same, 32 publishes in flight on one connection |
| burst and drain | 2000-message backlog published with no consumers, then 1 or 2 workers; window is first claim to last `ack_confirmed` |
| restart | 5000-copy backlog, broker `SIGKILL`ed, then a replacement is launched; *startup to ready* runs from spawn to the readiness line, so it includes launching Node. An empty-journal start is the baseline |

**Results, Windows (not Linux).** Windows 11 Enterprise 10.0.26200, Node v24.22.3, Intel Core Ultra 7 155U (14 logical), 31.5 GiB, KIOXIA KXG8 NVMe SSD, NTFS, data under `%TEMP%`. One run on 2026-12-03.

| Case | in flight | workers | confirm p50 / p95 / p99 (ms) | n | confirmed/s | acked copies/s | broker RSS peak (MiB) | rejected/failed/unknown |
|---|---|---|---|---|---|---|---|---|
| serial producer | 1 | 1 | 1.05 / 1.45 / 1.69 | 1000 | 914 | 913 | 69 | 0/0/0 |
| concurrent, group commit (default), median of 3 | 32 | 1 | 2.30 / 3.72 / 5.64 | 1000 | 13291 | 1167 | 75 | 0/0/0 |
| concurrent, one sync per record, median of 3 | 32 | 1 | 17.22 / 23.17 / 25.66 | 1000 | 1776 | 748 | 75 | 0/0/0 |
| burst and drain, 1 worker (fill latency) | 32 | 1 | 2.23 / 3.80 / 4.97 | 2000 | 13027 | 878 | 77 | 0/0/0 |
| burst and drain, 2 workers (fill latency) | 32 | 2 | 4.03 / 7.00 / 7.63 | 2000 | 7404 | 1530 | 78 | 0/0/0 |

Restart: 5000 copies (5,430,051 journal bytes, 5.1 MB of payload) startup to ready **226 ms** (runs 229, 226, 211) against **169 ms** for an empty journal (166, 169, 180), so recovery of that backlog costs roughly 55 ms on top of Node startup.

**Reading it.**
- A serial producer is bounded by one sync per publish (about 1 ms here).
- *Group commit vs one sync per record.* The only difference between the two concurrent rows is `--journal-max-batch-records` (default 512 vs `1`, a benchmark and tuning knob, not a durability setting): both confirm only after the record's sync, and syncing is never disabled. Confirmed publishes/s went from about 1,780 to 9,500-13,700, with p99 5.6 ms versus 25.7 ms, in all three alternating rounds. The one-sync figure is a steady 1.77k in every round; the default varied (9.5k-13.7k). The ratio is large, but the journal also carries the worker's acknowledgements, so it is the effect of batching on this mixed workload, not on publishes alone.
- Acked copies/s is bounded by the single worker's claim-then-acknowledge round trip, one durable ack at a time (about 1.2k/s). Producers confirm about 10x faster than one worker completes, so a backlog builds. Two workers drained 1.7x faster (878 to 1530 copies/s) because their acknowledgements share syncs.
- The burst fill ran concurrently with nothing else, which is why its confirm rate matches the concurrent case.

**Defaults kept.** Nothing here identifies a bottleneck that a default change would fix: batching limits (512 records, 4 MiB, 16 MiB pending) are never reached at 32 in flight with 1 KiB records, group commit already delivers the large win, the consumer limit is the worker's own serial round trip (more workers or more prefetch use is a client choice), and recovery is quick. No default was changed.

**Limits of these numbers.**
- Windows only, one laptop, one run (three rounds for the group-commit comparison). Linux performance and Linux recovery verification are still pending; ext4 sync cost and `/proc` RSS will differ.
- Producers and workers share the benchmark process's event loop, so client CPU is in every figure and caps what can be driven.
- Laptop storage with a power-loss-protected or volatile write cache may make `fh.sync()` faster than on a cloud VM disk. Absolute numbers are not portable; the ratios are indicative.
- Windows RSS comes from `tasklist` (working set), sampled, so it is approximate.
- Restart time includes process launch; the empty-journal start is the baseline for that.
- Latency percentiles at n=1000 rest on only ten samples above p99.
- Run-to-run noise for the default concurrent case is wide (9.5k-13.7k confirmed/s).

Broker flag `--journal-max-batch-records` (env `BROKER_JOURNAL_MAX_BATCH_RECORDS`, default 512) caps how many records one sync covers; `1` means one sync per record.

## Operations console and metrics

```
pnpm demo:console       # builds the console, then starts everything below; Ctrl+C stops it
```

Open **http://127.0.0.1:7071/** (it lands on the visitor walkthrough; the dashboard below is the Operations tab). The command starts a durable broker on a temporary data directory, the management listener (same origin for the console, the API, SSE and `/metrics`), and two demo workers. Stopping it (Ctrl+C) kills the workers and the broker and **deletes the temporary directory (journal and exported CSVs)**. Nothing from a demo run survives.

| URL | What |
|---|---|
| `/` | React console |
| `/api/snapshot`, `/api/overview`, `/api/queues`, `/api/connections` | JSON, all read-only (only `GET` is routed) |
| `/api/timeline?queue=&messageId=&kind=&limit=` | Recent activity, newest last, bounded |
| `/api/events` | SSE: a full snapshot on connect, then one at most per second when something changed (and at least every 5 s) |
| `/metrics` | Prometheus text format (prom-client) |
| `/healthz` | `200` once the broker listens and, in durable mode, recovery finished; `503` before |

**Running a broker with the console, without the demo:** `pnpm broker --data-dir <dir> --management-port 7071` (after `pnpm build` so the console assets exist). The management listener is **opt-in**: without `--management-port` (env `BROKER_MANAGEMENT_PORT`) nothing extra listens, which also keeps the benchmark and verifier runs unchanged. `--management-host` defaults to loopback and has no authentication (it is read-only, but queue names and message IDs are visible: do not expose it). `--timeline-max-events` (default 5000) and `--timeline-max-age-seconds` (default 900) bound the activity history; `--management-static-dir` points at another console build. The management port is bound only after recovery and the TCP listener are up, so a durable broker is never reported ready early.

### What the numbers mean

One observation model (`packages/broker/src/management/observer.ts`) feeds the API, SSE and `/metrics`, so they agree. Ready, in-flight and completing counts are **derived from the core's own structures at snapshot time** (cost grows with queues and held deliveries, not with backlog). Totals are constant-cost counters bumped where the state changes, not from client responses. Snapshots are cached for 250 ms and shared by every viewer.

- **Ready**: claimable now. **In flight**: claimed, not acknowledged. **Completing**: a worker's acknowledgement was accepted but its completion is not yet synced (contract W5); such a copy is not ready and not complete, and is still **outstanding**. **Outstanding** = ready + in flight + completing: queue copies not yet complete.
- **Copies vs publishes.** A message routed to N queues is N copies. `publishes` counts logical messages (durably confirmed in durable mode); `published copies` counts what they created; `completed copies` counts completions (durable in durable mode), exactly once per copy.
- **Workers holding deliveries**: distinct TCP connections holding at least one in-flight or completing delivery of that queue. The pull protocol has no subscriptions and no worker identity, so a connection is the only identity, shown as a process-local label (`c3`) and its peer address. The broker cannot tell a worker from a producer.
- **Publish and completion rate**: broker-wide, over about the last 10 s. There are no per-queue rates.
- **Oldest ready**: how long the oldest ready copy has been claimable **in this process** (from its confirmed publish; a copy returned to ready keeps its original time). After a restart the journal records no timestamps, so a recovered copy at the head of a queue shows **unavailable**, never a guess.
- **Recent activity** records only publish, claim (with attempt number and `redelivered`), requeue after a closed connection, completion, and disconnect, with queue, message ID, delivery ID and connection label. No payloads. It is **process-local**: it starts empty on every restart (the console shows the recovered queue counts and says so), keeps at most the configured count and age, and shows the oldest retained time and how many events were discarded. A claim's attempt number counts attempts this process has seen. `redelivered` means the broker observed an earlier attempt being lost to a disconnect; after a restart it stays unknown (contract A6).
- A slow dashboard viewer cannot make the broker buffer: each viewer's socket is checked before every broadcast, whole-state snapshots are skipped while it is full, and it is dropped after 5 skipped ticks (at most 32 viewers). The console reconnects and receives a fresh snapshot first. A viewer silent for 12 s is shown as reconnecting.

### Metrics

Labels are bounded: only `reason` (four reject reasons plus `other`) and `mode`. Queue names, message IDs, delivery IDs and connections are never labels (the console shows those).

| Metric | Type | Meaning |
|---|---|---|
| `broker_info{mode}` / `broker_ready` | gauge | durable or memory; 1 once ready |
| `broker_queues`, `broker_connections` | gauge | declared queues, open TCP connections |
| `broker_queue_copies_ready` / `_in_flight` / `_completing` / `_outstanding` | gauge | queue **copies**, summed over queues |
| `broker_retained_payload_bytes` | gauge | payload bytes retained, each message once (includes publishes awaiting confirmation) |
| `broker_publishes_total` | counter | logical messages accepted (not multiplied by fan-out) |
| `broker_published_copies_total` | counter | copies those created |
| `broker_copies_completed_total` | counter | completed copies |
| `broker_publishes_rejected_total{reason}` | counter | definite rejections: `copy_budget`, `byte_budget`, `record_size`, `disk_space`, `other` |
| `broker_redeliveries_total` | counter | deliveries granted for a copy whose earlier attempt was lost to an observed disconnect |
| `broker_requeued_copies_total` | counter | copies returned to ready by a closed connection |
| `broker_publish_confirm_duration_seconds` | histogram | durable mode: **broker admission to durable confirmation** |

**Latency boundary.** The clock starts after admission (budgets and disk reserve passed, capacity reserved) and stops when the record is synced and the message is claimable. It excludes reading the socket, parsing, and writing the response, so it is smaller than the client round trip the Step 10 benchmark reports. Buckets are 0.5, 1, 1.5, 2, 3, 4, 6, 8, 10, 15, 20, 30, 50, 100, 250 ms and 0.5, 1, 2.5 s: fine over the 1-30 ms range seen in the benchmark, and they reach slow disks. Process metrics (`process_*`, `nodejs_*`) come from prom-client's defaults.

### Grafana dashboard

`grafana/broker-dashboard.json`: backlog (ready, in flight, completing, outstanding copies), accepted publishes (messages/s) against routed and completed copies/s, rejections by reason, redeliveries and requeues, and p50/p95/p99 broker-side confirmation latency. To import: Grafana → Dashboards → New → Import → upload the file, then pick your Prometheus data source in the **Prometheus data source** dropdown at the top (it is a dashboard variable, so there is nothing to edit). Prometheus needs a scrape job for `127.0.0.1:7071` (`/metrics` is the default path). Panel descriptions state units and fan-out semantics. Hosted Grafana Cloud wiring and credentials are a later milestone; the JSON was validated against the broker's exported metric names (`packages/broker/test/dashboard.test.ts`) but **not imported into a live Grafana**.

### The failure story in the demo

The demo panel (shown only when the launcher advertises it) acts only on the two worker processes and the sample jobs it started (200 jobs and 25 scenario runs per run). The controls are on a separate loopback port, accept only the console's origin with a JSON content type, and the broker's own management API stays read-only. **Run failure scenario** pauses worker-2, makes worker-1 hold the next job (an explicit demo hold point), publishes a job, stops worker-1 abruptly while it holds the delivery, then lets worker-2 reclaim the same message. The message timeline shows: published, claimed (attempt 1, one connection), returned to ready because that connection closed, claimed again (attempt 2, a different connection, a new delivery ID, `redelivery`), completed. Manual **Enqueue**, **Hold next job**, **Release**, **Stop** and **Restart** are also available. Demo workers poll an empty queue every 200 ms (the pull protocol has no wait-for-work operation); the "export written" step is each worker's own work, not an acknowledgement.

## Visitor walkthrough and production start

The console opens on **Trace your message**; the queue dashboard is the **Operations** tab (`#/operations`).

**The walkthrough.** A visitor edits a small JSON payload and sends it to the `demo.echo` handler. The trace shows only what the broker observed for that one message: publish confirmed on disk, claimed by worker A, and then (the demo's deliberate hold point) worker A is paused before running the handler. **Finish job** runs the handler and sends the acknowledgement; **Simulate disconnect** closes worker A's real TCP connection, and the trace shows the broker's own requeue, the **same message ID**, a **new delivery ID**, worker B's claim, the handler result, and worker B's durable acknowledgement. The handler result is labelled as the worker's own work, not an acknowledgement.

**Scoping and bounds.**
- A run is addressed only by a secret token (header `X-Run-Token`) kept in the visitor's own browser tab (`sessionStorage`). There is no run listing. Every action acts on the token's own run, so one visitor cannot finish, stop or even see another visitor's job, payload or result. State-changing requests must also come from the site's own origin and be JSON.
- Each run owns a **lane**: one durable queue (`demo.echo.laneN`) with its own routing key and its own two worker connections (real SDK connections inside the broker process, not shared processes). Lanes are a fixed set, which bounds simultaneous runs (`DEMO_LANES`, default 4; more get a 409 with a retry hint) and the number of queues ever declared. **Abandoned jobs.** Runs live in memory, so a restart (or an expired run) leaves a held job without an owner; after a restart the journal recovers it as an ordinary ready copy (at-least-once: it was delivered, never completed). When a lane is taken and when its run ends, the demo inspects the lane with its own short-lived connection. A message that is recognizably a demo-run job (`demo.echo` envelope with a `visit-<runId>` job ID) belongs to no live run by then, and gets one explicit outcome: it is **acknowledged without running the handler**, logged as `abandoned job <jobId> (message <id>)` (never the payload), and counted in `/visit/limits` as `abandonedJobs`. The broker records an ordinary completion; its public trace shows one claim and one acknowledgement and no handler result. Anything that is **not** recognizably demo work is left untouched: the lane is quarantined (visitors get a 503) until an operator deals with it. A run's worker also refuses a message that is not the one its own publish returned. Nothing is purged and the journal and broker semantics are unchanged.
- Payload: valid JSON, at most `DEMO_MAX_PAYLOAD_BYTES` (default 2048). Idle runs end after `DEMO_RUN_IDLE_SECONDS` (default 120); no run lives past 10 minutes. Finished runs stay readable for one more idle period; at most 64 are kept.
- The visitor's payload and result are returned only to their own run. They are not in `/metrics`, `/api/snapshot` or the public activity feed (the timeline holds IDs and event kinds, never payloads). The shared Operations view does show every run's message ID, lane name and timings, so do not put anything in a payload you would not want a stranger to know exists; the payload itself is private to the run.
- Not here: external developer API access and public sandboxes. There is no per-IP rate limit; the lane count is the only global bound.

`pnpm demo:console` also serves the walkthrough (and keeps the local-only shared-worker controls under Operations).

### Production start (Railway-compatible)

One process: the real broker, its public HTTP origin (React console, Express API, SSE, `/metrics`, visitor actions) on `0.0.0.0:$PORT`, and the broker's TCP protocol on loopback only (`127.0.0.1:$BROKER_PORT`). It serves prebuilt assets and never rebuilds React at start.

| | Command |
|---|---|
| Build | `pnpm install --frozen-lockfile && pnpm build:production` |
| Start | `node packages/demo/src/start-production.ts` (same as `pnpm start:production`) |

| Variable | Required | Meaning |
|---|---|---|
| `PORT` | yes | Public HTTP port (Railway injects it) |
| `PUBLIC_ORIGIN` | yes, in practice | Public origin, e.g. `https://your-app.up.railway.app`. Falls back to `https://$RAILWAY_PUBLIC_DOMAIN`. Without it only loopback `Host` names are accepted, so browsers get 421 |
| `BROKER_DATA_DIR` | no | Durable directory. Default `/data/broker`. Never deleted by this program or by shutdown |
| `BROKER_PORT` | no | Loopback TCP port for the broker protocol. Default 7070 |
| `DEMO_LANES`, `DEMO_MAX_PAYLOAD_BYTES`, `DEMO_RUN_IDLE_SECONDS` | no | Visitor limits (4, 2048, 120) |

The existing checks use the configured origin: requests for any other `Host` get 421, state-changing visitor requests must carry the public (or loopback) `Origin`, and a platform health checker (`healthcheck.railway.app`) may reach `/healthz` and `/readyz` only. `/metrics` is served on the public origin: it carries only bounded counters and gauges, never payloads or per-run labels. Restrict it at the platform if you do not want it public.

**Railway dashboard actions.** (1) Create a service from this repository and set the build and start commands above. (2) Add a **Volume** to the service and mount it at `/data/broker` (without it the journal is lost on every deploy). (3) Under Settings → Networking, generate a public domain, then set `PUBLIC_ORIGIN` to `https://<that domain>` (or rely on `RAILWAY_PUBLIC_DOMAIN`, which Railway sets once a domain exists). (4) Optionally set the health check path to `/healthz`. (5) Use a Node version of at least 22.18 (the repository pins 24 in `.nvmrc`). Run **one replica**: the journal directory is owned by a single process (see "Ownership lock").

**Private job API.** Setting `INTERVIEWER_PRODUCER_TOKEN` and `INTERVIEWER_WORKER_TOKEN` also enables a private HTTPS API (`/api/v1/jobs`, `/jobs/claim`, `/jobs/ack`) over one durable queue for an external application. Without them nothing changes. See `docs/interviewer-api.md`.

## Crash verification

`pnpm verify:recovery` runs one end-to-end crash scenario against a real durable broker through the production TCP interface and SDK, in about ten seconds, and exits nonzero if recovery is wrong. The broker, a producer and the workers are separate OS processes on a temporary data directory (kept only if the run fails). The verifier process stays alive outside everything it kills and keeps the only record of what happened, built from SDK responses and its own routing table. It never reads the journal or the recovery code, so a recovery bug cannot also corrupt the expectation.

What it does: publishes through two routing keys (`order.created` fans out to `fulfilment` and `audit`, `invoice.issued` goes to `billing`) with a unique application ID in every payload; completes some copies (`ack_confirmed`); leaves two claimed and unacknowledged; kills a worker that holds a delivery and checks the survivor receives that copy with the same message ID and a new delivery ID; publishes more that is never claimed; publishes one message whose reply is swallowed by a verifier-owned proxy after the broker confirmed it; kills the broker with `SIGKILL`; restarts it on the same directory; and drains every queue with fresh workers. The only wait loop polls (bounded, 15 s) for the broker to notice the killed worker, which it does not announce. Every step has a deadline and the run has a 90 s limit.

**Reading the counts.** A *copy* is one message ID on one queue, and only `ack_confirmed` completes it; a worker having received a message proves nothing.

| Line | Meaning |
|---|---|
| confirmed copies | What the broker owes: every queue each confirmed publish reached (checked against the routing table) |
| completed before the broker kill | Copies with an observed `ack_confirmed` before the kill. They must never come back |
| outstanding at the broker kill | Confirmed copies not complete at that moment, split into *claimed, not acknowledged* and *never claimed* |
| completed after the restart | Copies that got `ack_confirmed` after recovery |
| expected redeliveries | Extra delivery attempts that follow an attempt the verifier itself interrupted (a killed worker, the killed broker). A duplicate attempt is allowed; losing the copy is not |
| missing copies, delivered after completion, unexpected deliveries, unexplained duplicates, payload mismatches | Must all be zero. Each nonzero count is listed under `problems:` with the application ID and queue |
| publishes with unknown outcome | Publishes whose reply never reached the producer. Reported separately and kept out of every confirmed total; the run checks that the message was found durable after the restart, matched by its application ID |

Reconciliation uses message IDs, never `redelivered`: after a restart `redelivered: false` cannot show that a copy was never seen. `packages/demo/test/reconcile.test.ts` feeds the reconciliation broken evidence (lost, resurrected, stray and unexplained deliveries) to show each is reported.

Scope: this is a *process-crash* check (`SIGKILL`), not a power-loss test. Lost-confirmation is exercised end to end only for the case where the broker confirmed and the reply was cut; a crash between the journal write and the reply is not separately provoked. Corruption, compaction and lock behavior are covered by the broker's own tests, not repeated here.

## The TCP demo

`pnpm demo:tcp` starts a broker on a free port and waits for its readiness line. A producer process then publishes a `report.requested` fixture through the SDK. A separate worker process claims it through the SDK, validates the payload it received, runs the CSV export handler, and acknowledges only after the handler succeeds. The demo checks the CSV, confirms the acknowledged message is not delivered again, and stops every process it started, on success or failure. Output lands in `packages/demo/.data/tcp-exports/` (ignored by Git).

The worker claims once and exits; continuous consumption and scheduling come later. "Export written" still means only that the CSV was written. The broker's `accepted` response means only that the broker's in-memory state changed.

## Wire protocol (version 1)

Newline-delimited UTF-8 JSON over TCP. Each frame is one JSON object followed by `\n`. Every request carries a client-chosen string `id` (1-64 characters), and the response echoes it, so responses can be matched out of order. Payload bytes are standard base64. The consumer identity is never on the wire.

| Operation | Request fields | Result `kind` |
|---|---|---|
| `declareQueue` | `queue` | `declared` (memory mode) or `declare_confirmed` (durable mode) |
| `bind` | `queue`, `routingKey` | `bound` (memory mode) or `bind_confirmed` (durable mode) |
| `publish` | `routingKey`, `payload` | `enqueued` (memory mode) or `confirmed` (durable mode), each with `messageId`, `queues`; `unroutable`; or `rejected` (`reason`) |
| `claim` | `queue` | `delivery` (`queue`, `messageId`, `deliveryId`, `payload`, `redelivered`), `empty`, or `at_limit` |
| `acknowledge` | `queue`, `deliveryId` | `accepted` (memory mode), `ack_confirmed` (durable mode), or `stale` |

How a client should handle each outcome:

| Outcome | Meaning | What to do |
|---|---|---|
| `enqueued` | Recorded in broker memory for each listed queue. Not durable | Done |
| `confirmed` | Durable mode: the message and all listed queues are on disk (written and synced). Says nothing about delivery | Done |
| `unroutable` | No queue is bound to that key. Nothing was enqueued | Fix routing; retrying changes nothing |
| `rejected` | The broker is full (`copy_budget` or `byte_budget`), or in durable mode the record would not fit (`record_size`) or the disk is below its reserve (`disk_space`). **Definitely** nothing recorded, zero copies, no capacity used | Back off, then publish again. This is safe: it cannot duplicate. Capacity returns as workers acknowledge |
| `delivery` | You now hold this job and one unit of credit | Do the work, then acknowledge. `redelivered: true` means an earlier attempt was lost; `false` guarantees nothing |
| `empty` | Nothing is ready in that queue. You have credit | Ask again when *you* choose. The broker does not push or hold the request open |
| `at_limit` | This connection holds its prefetch limit across all queues | Do not poll. Acknowledge a held delivery on this connection first. The queue may have work |
| `accepted` | The delivery is complete (in memory). Releases one credit | Done |
| `ack_confirmed` | Durable mode: this queue copy's completion is on disk; it is never redelivered. Releases one credit | Done |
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
| Journal record (durable mode) | 1 MiB for one record, including every destination queue name of a publish |
| Disk reserve (durable mode) | 64 MiB free by default; below it, publishes are `rejected` (`disk_space`) |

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
  await client.acknowledge({ queue: "reports", deliveryId: claimed.deliveryId }); // { kind: "accepted" }, or "ack_confirmed" against a durable broker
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
