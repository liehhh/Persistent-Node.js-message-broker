// TCP demo worker (one-shot): claims one delivery through the SDK, validates its payload,
// runs the CSV export handler, and acknowledges only after the handler succeeds.
//
// "Export written" means only that the CSV file was written. The broker's `accepted`
// response to the acknowledgement is an in-memory result, not a durable one.
import { BrokerClient } from "@broker/sdk";
import { resolve } from "node:path";
import { parseArgs } from "node:util";
import { exportReport } from "./export-csv.ts";
import { parseReportRequested } from "./fixture.ts";
import { REPORT_QUEUE, REPORT_ROUTING_KEY } from "./tcp-topology.ts";

const { values } = parseArgs({
  options: {
    host: { type: "string", default: "127.0.0.1" },
    port: { type: "string" },
    "worker-id": { type: "string" },
    "out-dir": { type: "string" },
  },
});
const workerId = values["worker-id"];
if (values.port === undefined || workerId === undefined || !/^[A-Za-z0-9_-]{1,32}$/.test(workerId)) {
  console.error("--port and --worker-id (1-32 characters: letters, digits, _ or -) are required");
  process.exit(2);
}
// workerId is only a log label. The broker identifies this connection itself.
const log = (message: string) => console.log(`[tcp-worker ${workerId}] ${message}`);
const outDir = resolve(values["out-dir"] ?? process.env["EXPORT_DIR"] ?? ".data/exports");

const client = await BrokerClient.connect({ host: values.host, port: Number(values.port) });
try {
  await client.declareQueue(REPORT_QUEUE);
  await client.bind({ queue: REPORT_QUEUE, routingKey: REPORT_ROUTING_KEY });

  const claimed = await client.claim({ queue: REPORT_QUEUE });
  if (claimed.kind === "empty") {
    log("nothing to claim");
    process.exitCode = 3;
  } else if (claimed.kind === "at_limit") {
    // Cannot happen for a one-shot worker on a fresh connection; a long-running worker would
    // acknowledge something it already holds instead of asking again.
    log("this connection is at its prefetch limit; acknowledge a held delivery first");
    process.exitCode = 4;
  } else {
    log(`claimed messageId=${claimed.messageId} deliveryId=${claimed.deliveryId} redelivered=${claimed.redelivered}`);

    // Validate the delivered bytes. On failure the delivery is deliberately NOT acknowledged.
    const job = parseReportRequested(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(claimed.payload)));
    const written = await exportReport(job, outDir);
    log(`export written: job=${job.jobId} rows=${written.rows} bytes=${written.bytes} file=${written.path}`);

    const ack = await client.acknowledge({ queue: REPORT_QUEUE, deliveryId: claimed.deliveryId });
    log(`broker response to acknowledge: ${ack.kind} (in broker memory only, not durable)`);
    if (ack.kind !== "accepted") process.exitCode = 1;
  }
} catch (err) {
  console.error(
    `[tcp-worker ${workerId}] failed; any claimed delivery was not acknowledged: ${err instanceof Error ? err.message : String(err)}`,
  );
  process.exitCode = 1;
} finally {
  await client.close();
}
