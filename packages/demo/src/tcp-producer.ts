// TCP demo producer: publishes one report.requested fixture to a running broker via the SDK.
import { BrokerClient, ConnectionClosedError } from "@broker/sdk";
import { parseArgs } from "node:util";
import { buildSampleFixture } from "./fixture.ts";
import { REPORT_QUEUE, REPORT_ROUTING_KEY } from "./tcp-topology.ts";

const { values } = parseArgs({
  options: {
    host: { type: "string", default: "127.0.0.1" },
    port: { type: "string" },
    "job-id": { type: "string", default: "demo-report-0001" },
  },
});
if (values.port === undefined) {
  console.error("--port is required");
  process.exit(2);
}

const fixture = buildSampleFixture(values["job-id"]);
const client = await BrokerClient.connect({ host: values.host, port: Number(values.port) });
try {
  // Declaring and binding are idempotent, so producer and worker may both do it.
  await client.declareQueue(REPORT_QUEUE);
  await client.bind({ queue: REPORT_QUEUE, routingKey: REPORT_ROUTING_KEY });

  const result = await client.publish({
    routingKey: REPORT_ROUTING_KEY,
    payload: new TextEncoder().encode(JSON.stringify(fixture)),
  });
  if (result.kind === "rejected") {
    // A definite refusal: nothing was enqueued, so publishing again later cannot duplicate it.
    throw new Error(`broker is full (${result.reason}); the message was not enqueued`);
  }
  if (result.kind !== "enqueued") throw new Error(`publish was ${result.kind}; no queue is bound to ${REPORT_ROUTING_KEY}`);
  console.log(
    `[tcp-producer] broker response: enqueued (in broker memory only, not durable) job=${fixture.jobId} messageId=${result.messageId}`,
  );
} catch (err) {
  if (err instanceof ConnectionClosedError && err.outcome === "unknown") {
    console.error(`[tcp-producer] publish outcome unknown: ${err.message}. Not retrying; a retry could duplicate the message.`);
  } else {
    console.error(`[tcp-producer] failed: ${err instanceof Error ? err.message : String(err)}`);
  }
  process.exitCode = 1;
} finally {
  await client.close();
}
