// Broker process entry point: serves one in-memory BrokerCore over TCP.
//
// Two modes (see README). Without --data-dir all state is in memory and is lost when this process
// exits. With --data-dir, queue declarations, bindings, publishes and completions are appended to
// a journal and confirmed to clients only after they are synced to disk. On start the journal is
// recovered BEFORE the broker listens: every queue copy not yet complete is ready again. A torn
// final record is cut off and reported; any other damage refuses to start and leaves the file as is.
// Completed history is reclaimed by compaction. A closed connection's deliveries are returned to
// ready, and heartbeats close connections whose peer has gone silent.
// Behavior is governed by docs/broker-contract.md.

import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import {
  DEFAULT_MAX_OUTSTANDING_COPIES,
  DEFAULT_MAX_RETAINED_PAYLOAD_BYTES,
  DEFAULT_PREFETCH,
} from "./core.ts";
import {
  DEFAULT_COMPACT_MIN_BYTES,
  DEFAULT_MAX_BATCH_RECORDS,
  DEFAULT_MIN_FREE_BYTES,
  Journal,
  JournalCorruptError,
  JournalLockedError,
  type CompactionResult,
} from "./journal.ts";
import { BrokerServer, DEFAULT_HEARTBEAT_GRACE_MS, DEFAULT_HEARTBEAT_INTERVAL_MS } from "./server.ts";
import { ManagementServer } from "./management/http.ts";
import { createMetrics } from "./management/metrics.ts";
import { BrokerObserver, DEFAULT_TIMELINE_MAX_AGE_MS, DEFAULT_TIMELINE_MAX_EVENTS } from "./management/observer.ts";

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
    "data-dir": { type: "string" },
    "compact-min-bytes": { type: "string" },
    "min-free-bytes": { type: "string" },
    "journal-max-batch-records": { type: "string" },
    "management-port": { type: "string" },
    "management-host": { type: "string" },
    "management-static-dir": { type: "string" },
    "timeline-max-events": { type: "string" },
    "timeline-max-age-seconds": { type: "string" },
    "demo-controls-url": { type: "string" },
    "management-plugin": { type: "string" },
    "management-public-origin": { type: "string" },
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

const dataDir = values["data-dir"] ?? process.env["BROKER_DATA_DIR"];
if (dataDir !== undefined && dataDir.length === 0) fail("--data-dir must not be empty");

const compactMinBytes = integerSetting(
  values["compact-min-bytes"],
  "BROKER_COMPACT_MIN_BYTES",
  DEFAULT_COMPACT_MIN_BYTES,
  0,
  Number.MAX_SAFE_INTEGER,
  "compact-min-bytes",
);
const minFreeBytes = integerSetting(values["min-free-bytes"], "BROKER_MIN_FREE_BYTES", DEFAULT_MIN_FREE_BYTES, 0, Number.MAX_SAFE_INTEGER, "min-free-bytes");

// A tuning and benchmarking knob, not a durability setting: every record is still synced before it is
// confirmed. 1 means one sync per record (no group commit); the default shares syncs between concurrent operations.
const maxBatchRecords = integerSetting(
  values["journal-max-batch-records"],
  "BROKER_JOURNAL_MAX_BATCH_RECORDS",
  DEFAULT_MAX_BATCH_RECORDS,
  1,
  1_000_000,
  "journal-max-batch-records",
);

// Management listener (read-only API, SSE, /metrics, console). Opt-in: without a port nothing extra listens.
const managementPortText = values["management-port"] ?? process.env["BROKER_MANAGEMENT_PORT"];
const managementPort = managementPortText === undefined ? undefined : integerSetting(managementPortText, "BROKER_MANAGEMENT_PORT", 0, 0, 65535, "management-port");
const managementHost = values["management-host"] ?? process.env["BROKER_MANAGEMENT_HOST"] ?? "127.0.0.1";
const managementStaticDir = path.resolve(values["management-static-dir"] ?? fileURLToPath(new URL("../../console/dist", import.meta.url)));
const timelineMaxEvents = integerSetting(values["timeline-max-events"], "BROKER_TIMELINE_MAX_EVENTS", DEFAULT_TIMELINE_MAX_EVENTS, 1, 1_000_000, "timeline-max-events");
const timelineMaxAgeMs =
  1000 * integerSetting(values["timeline-max-age-seconds"], "BROKER_TIMELINE_MAX_AGE_SECONDS", DEFAULT_TIMELINE_MAX_AGE_MS / 1000, 1, 86_400, "timeline-max-age-seconds");
const demoControlsUrl = values["demo-controls-url"];
const managementPlugin = values["management-plugin"] ?? process.env["BROKER_MANAGEMENT_PLUGIN"];
const managementPublicOrigin = values["management-public-origin"] ?? process.env["BROKER_MANAGEMENT_PUBLIC_ORIGIN"];
// Queues of a private integration: counted in aggregates, hidden from the public queue list, connection list and timeline.
const privateQueues = new Set((process.env["BROKER_PRIVATE_QUEUES"] ?? "").split(",").map((q) => q.trim()).filter((q) => q.length > 0));

let journal: Journal | undefined;
if (dataDir !== undefined) {
  try {
    journal = await Journal.open(dataDir, { compactMinBytes, minFreeBytes, maxBatchRecords });
  } catch (err) {
    if (err instanceof JournalLockedError || err instanceof JournalCorruptError) {
      console.error(`broker: refusing to start: ${err.message}`);
      process.exit(3);
    }
    console.error(`broker: could not open the data directory ${JSON.stringify(dataDir)}: ${err instanceof Error ? err.message : String(err)}`);
    process.exit(1);
  }
  const r = journal.recovery;
  console.log(
    `broker: recovered generation ${r.generation}: ${r.records} records, ${r.messages} messages with ${r.copies} queue copies (${r.payloadBytes} payload bytes) still owed`,
  );
  if (r.tornTail !== undefined) {
    console.warn(
      `broker: WARNING repaired a torn final record: discarded ${r.tornTail.discardedBytes} bytes at offset ${r.tornTail.offset} (a write cut short by a crash; it was never confirmed)`,
    );
  }
  if (r.removedFiles.length > 0) console.log(`broker: removed leftover files from an interrupted compaction: ${r.removedFiles.join(", ")}`);
  journal.on("compaction", (c: CompactionResult) =>
    console.log(`broker: compacted journal to generation ${c.generation}: ${c.bytesBefore} -> ${c.bytesAfter} bytes, appends held ${Math.round(c.pausedMs)} ms`),
  );
  journal.on("compaction-failure", (e: Error) => console.error(`broker: WARNING compaction failed, the previous journal is intact: ${e.message}`));
  journal.on("disk-low", (free: number) => console.warn(`broker: WARNING free disk space is ${free} bytes, below the ${minFreeBytes} byte reserve: refusing new publishes until space is freed`));
  journal.on("disk-ok", (free: number) => console.log(`broker: free disk space recovered (${free} bytes); accepting publishes again`));
  journal.on("disk-check-failure", (e: Error) => console.warn(`broker: WARNING cannot read free disk space, so the disk reserve is not enforced: ${e.message}`));
}

const r0 = journal?.recovery;
const observer =
  managementPort === undefined
    ? undefined
    : new BrokerObserver({
        mode: journal === undefined ? "memory" : "durable",
        limits: { prefetch, maxOutstandingCopies, maxRetainedPayloadBytes },
        ...(r0 === undefined ? {} : { recovered: { generation: r0.generation, records: r0.records, messages: r0.messages, copies: r0.copies, payloadBytes: r0.payloadBytes } }),
        maxEvents: timelineMaxEvents,
        maxAgeMs: timelineMaxAgeMs,
        privateQueues,
        ...(demoControlsUrl === undefined ? {} : { demoControlsUrl }),
      });

let management: ManagementServer | undefined;
let server: BrokerServer;
try {
  server = new BrokerServer({
    host,
    port,
    limits: { prefetch, maxRetainedPayloadBytes, maxOutstandingCopies },
    heartbeat: { intervalMs: heartbeatIntervalMs, graceMs: heartbeatGraceMs },
    ...(journal === undefined ? {} : { journal }),
    ...(observer === undefined ? {} : { observer }),
  });
} catch (err) {
  await journal?.close();
  fail(err instanceof Error ? err.message : String(err));
}
server.on("storage-failure", () => {
  // The server already stopped serving and logged why. Nothing in memory can be trusted to match the journal.
  void Promise.allSettled([management?.close(), server.close()]).finally(() => process.exit(4));
});

try {
  const address = await server.listen();
  console.log(
    dataDir === undefined
      ? "broker: in-memory only. Queues and messages are lost when this process exits. Responses never mean durable."
      : `broker: durable mode, journal in ${dataDir}. Responses named confirmed are on disk; a restart on this directory resumes every queue copy not yet complete.`,
  );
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
  if (observer !== undefined) {
    // Only now: recovery finished before the journal opened, and the TCP listener is up. Same-origin API and console.
    observer.attach(server);
    if (!LOOPBACK_HOSTS.has(managementHost) && managementPublicOrigin === undefined) {
      console.warn("broker: WARNING the management listener is public but no --management-public-origin is set: only loopback Host names are accepted, so a browser using the public name will get 421.");
    }
    management = new ManagementServer({
      observer,
      metrics: createMetrics(observer),
      host: managementHost,
      port: managementPort ?? 0,
      staticDir: managementStaticDir,
      healthCheckHosts: ["healthcheck.railway.app"],
      ...(managementPublicOrigin === undefined ? {} : { publicOrigin: managementPublicOrigin }),
      ...(managementPlugin === undefined
        ? {}
        : {
            plugin: {
              tcp: { host: address.host, port: address.port },
              // Operator-supplied module whose default export creates the plugin. Loaded after recovery and the TCP listener.
              create: async (context) => (await import(pathToFileURL(path.resolve(managementPlugin)).href)).default(context),
            },
          }),
    });
    const where = await management.listen();
    observer.markReady();
    if (!LOOPBACK_HOSTS.has(managementHost)) console.warn(`broker: WARNING management listener on non-loopback host ${managementHost}; it has no authentication (read-only).`);
    // Readiness signal for the demo orchestrator. Keep this format stable.
    console.log(`broker management listening url=http://${where.host.includes(":") ? `[${where.host}]` : where.host}:${where.port}`);
  }
} catch (err) {
  console.error(`broker: could not listen on ${host}:${port}: ${err instanceof Error ? err.message : String(err)}`);
  await management?.close();
  await journal?.close();
  process.exit(1);
}

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => {
    void (async () => {
      observer?.stop();
      await management?.close();
      await server.close();
    })().finally(() => process.exit(0));
  });
}
