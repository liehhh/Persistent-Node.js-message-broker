# Persistent message broker (work in progress)

A single-node, RabbitMQ-inspired message broker in Node.js and TypeScript. Behavior is defined by [`docs/broker-contract.md`](docs/broker-contract.md); implementation and tests must follow it.

**Current milestone: workspace scaffold plus a demo workload.** There is no queue, network protocol, storage or routing yet.

## Layout

| Path | Purpose | State |
|---|---|---|
| `packages/broker` | Node.js broker process | Entry point only; prints a notice and exits |
| `packages/sdk` | TypeScript client SDK | Empty package boundary; waits for a protocol |
| `packages/console` | React management console (Vite) | Builds and renders a static shell |
| `packages/demo` | Demo producer, worker entry point, CSV export handler | Works against a local fixture file |

## Requirements

Node.js 22.18 or newer (developed on 24; `.nvmrc` says 24) and pnpm. TypeScript sources run directly under Node's built-in type stripping, so the dev commands need no extra tooling.

## Commands (run from the repository root; PowerShell or Linux)

```
pnpm install            # install (use --frozen-lockfile in CI)
pnpm typecheck          # strict tsc across all packages
pnpm build              # tsc for node packages, vite build for the console
pnpm test               # node:test suite in packages/demo
pnpm demo               # run the fixture demo (see below)
pnpm broker             # run the broker scaffold entry point
pnpm console            # Vite dev server for the console
```

## The fixture demo (temporary, not broker delivery)

`pnpm demo` runs one producer process, then two worker processes (`worker-1`, `worker-2`) that each read the **same local fixture file**. There is no broker in this path. The file stands in for a message only so the export handler can be exercised before a protocol exists. A real broker would hand each queue copy to one worker at a time; here both workers process the same file on purpose, to show that reprocessing is safe.

- Producer: writes a deterministic `report.requested` fixture to `packages/demo/.data/fixtures/report-requested.json`. It does not publish anything.
- Worker: `node packages/demo/src/worker.ts --worker-id <id> --fixture <path> [--out-dir <dir>]`. The output directory defaults to `EXPORT_DIR`, then `.data/exports` relative to the working directory (`pnpm demo` runs from `packages/demo`, so exports land in `packages/demo/.data/exports/`). Both `.data` folders are ignored by Git.
- Export file name: a readable slug of the job ID plus a hash of the exact ID (for example `demo-report-0001-99669d5ebb178adc.csv`), so any job ID maps to a safe, distinct name.
- Output: the CSV is built in a uniquely named temporary file in the output directory, then renamed into place, so the final file is never partial. Reprocessing the same job rewrites identical bytes and leaves one file.

### What the worker's result means

When the export handler returns, **the CSV has been written, and nothing more.** It is not an acknowledgement and not a durable completion; logs say "export written" for that reason. The handler also does not flush to disk, so a written file is not crash-durable. In the contract, "acknowledged" and "complete" will mean that the broker durably recorded completion for a specific queue copy, and a future broker acknowledgement response will mean exactly that. Delivery can repeat, so exports must be idempotent. That is why reprocessing a job here is safe.

The `jobId` is a caller-supplied business identifier. It is independent of the broker message ID and delivery ID that later milestones will add.
