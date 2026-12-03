// Long-running worker for the console demo. A managed child of run-console-demo.ts, which controls it
// over the IPC channel (hold the next job, release it, pause, resume). It also dies when the parent dies.
//
// It uses the public SDK only. The pull protocol has no wait-for-work operation, so an empty queue is
// retried every POLL_MS; this is a bounded demo worker, not a pattern for production consumers.
//
// Vocabulary: "export written" is the worker finishing its own work. Only the broker's `ack_confirmed`
// means the queue copy is complete.
import { mkdir } from "node:fs/promises";
import { BrokerClient } from "@broker/sdk";
import { parseArgs } from "node:util";
import { setTimeout as delay } from "node:timers/promises";
import { exportReport } from "./export-csv.ts";
import { parseReportRequested } from "./fixture.ts";
import { REPORT_QUEUE, REPORT_ROUTING_KEY } from "./tcp-topology.ts";

const POLL_MS = 200;
const WORK_MS = 600;

const { values } = parseArgs({
  options: { port: { type: "string" }, "worker-id": { type: "string" }, "out-dir": { type: "string" } },
});
const workerId = values["worker-id"];
if (values.port === undefined || workerId === undefined || values["out-dir"] === undefined || process.send === undefined) {
  console.error("console-demo-worker is started by run-console-demo.ts (needs --port, --worker-id, --out-dir and an IPC channel)");
  process.exit(2);
}
const send = (message: Record<string, unknown>) => process.send!({ worker: workerId, ...message });
const log = (message: string) => console.log(`[${workerId}] ${message}`);

let holdNext = false;
let paused = false;
let pausedReported = false;
let release: (() => void) | undefined;
process.on("message", (message: { cmd?: string }) => {
  if (message.cmd === "hold-next") holdNext = true;
  else if (message.cmd === "pause") paused = true;
  else if (message.cmd === "resume") {
    paused = false;
    pausedReported = false;
  }
  else if (message.cmd === "release") release?.();
});
process.on("disconnect", () => process.exit(0)); // the orchestrator is gone

await mkdir(values["out-dir"], { recursive: true });
const client = await BrokerClient.connect({ port: Number(values.port) });
await client.declareQueue(REPORT_QUEUE);
await client.bind({ queue: REPORT_QUEUE, routingKey: REPORT_ROUTING_KEY });
send({ event: "ready" });
log("connected");

for (;;) {
  if (paused) {
    if (!pausedReported) {
      pausedReported = true;
      send({ event: "paused" }); // lets the orchestrator know no further claim will be made until resume
    }
    await delay(POLL_MS);
    continue;
  }
  const claimed = await client.claim({ queue: REPORT_QUEUE });
  if (claimed.kind !== "delivery") {
    await delay(POLL_MS);
    continue;
  }
  const job = parseReportRequested(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(claimed.payload)));
  const info = { jobId: job.jobId, messageId: claimed.messageId, deliveryId: claimed.deliveryId, redelivered: claimed.redelivered };
  log(`claimed job=${job.jobId} messageId=${claimed.messageId} deliveryId=${claimed.deliveryId} redelivered=${claimed.redelivered}`);
  send({ event: "claimed", ...info });

  if (holdNext) {
    holdNext = false;
    send({ event: "holding", ...info });
    log(`holding job=${job.jobId} (demo hold point: waiting for release or for this process to be stopped)`);
    await new Promise<void>((resolve) => (release = resolve));
    release = undefined;
  } else {
    await delay(WORK_MS);
  }

  const written = await exportReport(job, values["out-dir"]);
  log(`export written: job=${job.jobId} rows=${written.rows} bytes=${written.bytes}`);
  const ack = await client.acknowledge({ queue: REPORT_QUEUE, deliveryId: claimed.deliveryId });
  log(`broker response to acknowledge: ${ack.kind}`);
  send({ event: "acknowledged", ...info, result: ack.kind });
}
