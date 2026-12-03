// Broker process entry point: serves one in-memory BrokerCore over TCP.
//
// LIMITATIONS (see README): all state is in memory and is lost when this process exits.
// A closed connection's deliveries are returned to ready, and heartbeats close connections
// whose peer has gone silent. There is no persistence or crash recovery.
// Behavior is governed by docs/broker-contract.md.

import { parseArgs } from "node:util";
import {
  DEFAULT_MAX_OUTSTANDING_COPIES,
  DEFAULT_MAX_RETAINED_PAYLOAD_BYTES,
  DEFAULT_PREFETCH,
} from "./core.ts";
import { BrokerServer, DEFAULT_HEARTBEAT_GRACE_MS, DEFAULT_HEARTBEAT_INTERVAL_MS } from "./server.ts";

const DEFAULT_PORT = 7070;
const LOOPBACK_HOSTS = new Set(["127.0.0.1", "::1", "localhost"]);

const { values } = parseArgs({
  options: {
    host: { type: "string" },
    port: { type: "string" },
    prefetch: { type: "string" },
    "max-payload-bytes": { type: "string" },
    "max-copies": { type: "string" },
    "heartbeat-interval-ms": { type: "string" },
    "heartbeat-grace-ms": { type: "string" },
  },
});

function fail(message: string): never {
  console.error(`broker: ${message}`);
  process.exit(2);
}

/** Flag, then environment variable, then default. Must be a whole number in [min, max]. */
function integerSetting(flag: string | undefined, env: string, fallback: number, min: number, max: number, name: string): number {
  const text = flag ?? process.env[env];
  if (text === undefined) return fallback;
  const value = /^\d+$/.test(text) ? Number(text) : NaN;
  if (!(value >= min && value <= max)) fail(`invalid ${name} ${JSON.stringify(text)} (use a whole number from ${min} to ${max})`);
  return value;
}

const host = values.host ?? process.env["BROKER_HOST"] ?? "127.0.0.1";
const port = integerSetting(values.port, "BROKER_PORT", DEFAULT_PORT, 0, 65535, "port");
const prefetch = integerSetting(values.prefetch, "BROKER_PREFETCH", DEFAULT_PREFETCH, 1, 1_000_000, "prefetch");
const maxRetainedPayloadBytes = integerSetting(
  values["max-payload-bytes"],
  "BROKER_MAX_RETAINED_BYTES",
  DEFAULT_MAX_RETAINED_PAYLOAD_BYTES,
  1,
  Number.MAX_SAFE_INTEGER,
  "max-payload-bytes",
);
const maxOutstandingCopies = integerSetting(
  values["max-copies"],
  "BROKER_MAX_COPIES",
  DEFAULT_MAX_OUTSTANDING_COPIES,
  1,
  Number.MAX_SAFE_INTEGER,
  "max-copies",
);

const heartbeatIntervalMs = integerSetting(
  values["heartbeat-interval-ms"],
  "BROKER_HEARTBEAT_INTERVAL_MS",
  DEFAULT_HEARTBEAT_INTERVAL_MS,
  0,
  3_600_000,
  "heartbeat-interval-ms",
);
const heartbeatGraceMs = integerSetting(
  values["heartbeat-grace-ms"],
  "BROKER_HEARTBEAT_GRACE_MS",
  DEFAULT_HEARTBEAT_GRACE_MS,
  1,
  3_600_000,
  "heartbeat-grace-ms",
);

let server: BrokerServer;
try {
  server = new BrokerServer({
    host,
    port,
    limits: { prefetch, maxRetainedPayloadBytes, maxOutstandingCopies },
    heartbeat: { intervalMs: heartbeatIntervalMs, graceMs: heartbeatGraceMs },
  });
} catch (err) {
  fail(err instanceof Error ? err.message : String(err));
}

try {
  const address = await server.listen();
  console.log("broker: in-memory only. Queues and messages are lost when this process exits.");
  console.log(
    `broker: limits prefetch=${prefetch} max-copies=${maxOutstandingCopies} max-payload-bytes=${maxRetainedPayloadBytes}`,
  );
  console.log(
    heartbeatIntervalMs === 0
      ? "broker: heartbeats disabled; silent peers are never detected"
      : `broker: heartbeat probe after ${heartbeatIntervalMs} ms idle, close after ${heartbeatGraceMs} ms more of silence (approximate)`,
  );
  if (!LOOPBACK_HOSTS.has(host)) console.warn(`broker: WARNING listening on non-loopback host ${host}; the protocol has no authentication.`);
  // Readiness signal, parsed by the TCP demo. Keep this format stable.
  console.log(`broker listening host=${address.host} port=${address.port}`);
} catch (err) {
  console.error(`broker: could not listen on ${host}:${port}: ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
}

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => {
    void server.close().finally(() => process.exit(0));
  });
}
