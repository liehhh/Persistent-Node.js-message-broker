// One command for the operations-console demo (`pnpm demo:console`): a durable broker on temporary
// data with its management console, two managed demo workers, and a small control server that lets a
// visitor enqueue a bounded number of sample jobs and stop a worker while it holds a delivery.
//
// Scope of the controls: they act only on the two worker processes this script started and on jobs it
// publishes. The broker's own management interface stays read-only; the controls live here, on a separate
// loopback port, and are advertised to the console through the broker's `--demo-controls-url`.
// Everything is temporary: the data directory (journal and exports) is deleted when this process exits.
import { spawn, type ChildProcess } from "node:child_process";
import { EventEmitter } from "node:events";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { BrokerClient } from "@broker/sdk";
import { buildSampleFixture } from "./fixture.ts";
import { REPORT_QUEUE, REPORT_ROUTING_KEY } from "./tcp-topology.ts";

const { values } = parseArgs({
  options: {
    "management-port": { type: "string", default: "7071" },
    "control-port": { type: "string", default: "0" },
  },
});
const STEP_TIMEOUT_MS = 20_000;
const MAX_JOBS_TOTAL = 200;
const MAX_JOBS_PER_REQUEST = 10;
const MAX_SCENARIOS = 25;
const WORKER_IDS = ["worker-1", "worker-2"] as const;
type WorkerId = (typeof WORKER_IDS)[number];

const localScript = (file: string) => fileURLToPath(new URL(file, import.meta.url));
const brokerMain = fileURLToPath(import.meta.resolve("@broker/broker/main"));
const log = (message: string) => console.log(`[console-demo] ${message}`);

interface WorkerState {
  readonly id: WorkerId;
  child: ChildProcess | undefined;
  state: "starting" | "running" | "holding" | "stopped";
  /** The delivery this worker currently holds, as it reported it. */
  current: { jobId: string; messageId: string; deliveryId: string; redelivered: boolean } | undefined;
  /** Jobs this worker finished and whose acknowledgement the broker confirmed. */
  acknowledged: number;
}
const workers = new Map<WorkerId, WorkerState>(WORKER_IDS.map((id) => [id, { id, child: undefined, state: "stopped", current: undefined, acknowledged: 0 }]));
const workerEvents = new EventEmitter();
const children = new Set<ChildProcess>();

let tempDir = "";
let brokerPort = 0;
let producer: BrokerClient | undefined;
let jobsPublished = 0;
let scenarios = 0;
let busy = false;
let lastScenario: Record<string, unknown> | undefined;
let allowedOrigins = new Set<string>();
let shuttingDown = false;
let broker: ChildProcess | undefined;

function waitFor<T>(label: string, predicate: (message: Record<string, any>) => T | undefined, timeoutMs = STEP_TIMEOUT_MS): Promise<T> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      workerEvents.off("message", onMessage);
      reject(new Error(`timed out waiting for ${label}`));
    }, timeoutMs);
    const onMessage = (message: Record<string, any>) => {
      const found = predicate(message);
      if (found !== undefined) {
        clearTimeout(timer);
        workerEvents.off("message", onMessage);
        resolve(found);
      }
    };
    workerEvents.on("message", onMessage);
  });
}

function spawnWorker(id: WorkerId): Promise<void> {
  const state = workers.get(id)!;
  const ready = waitFor(`${id} to connect`, (m) => (m["worker"] === id && m["event"] === "ready" ? true : undefined)).then(() => undefined);
  const child = spawn(process.execPath, [localScript("./console-demo-worker.ts"), "--port", String(brokerPort), "--worker-id", id, "--out-dir", path.join(tempDir, "exports")], {
    stdio: ["ignore", "inherit", "inherit", "ipc"],
  });
  children.add(child);
  state.child = child;
  state.state = "starting";
  state.current = undefined;
  child.on("message", (message: Record<string, any>) => {
    if (state.child !== child) return;
    if (message["event"] === "ready") state.state = "running";
    else if (message["event"] === "claimed") state.current = { jobId: message["jobId"], messageId: message["messageId"], deliveryId: message["deliveryId"], redelivered: message["redelivered"] };
    else if (message["event"] === "holding") state.state = "holding";
    else if (message["event"] === "acknowledged") {
      state.state = "running";
      state.current = undefined;
      if (message["result"] === "ack_confirmed") state.acknowledged++;
    }
    workerEvents.emit("message", message);
  });
  child.once("exit", () => {
    children.delete(child);
    if (state.child === child) {
      state.state = "stopped";
      state.current = undefined;
    }
    workerEvents.emit("message", { worker: id, event: "exited" });
  });
  return ready;
}

async function stopWorker(id: WorkerId): Promise<void> {
  const child = workers.get(id)!.child;
  if (child === undefined || child.exitCode !== null || child.signalCode !== null) return;
  const gone = new Promise<void>((resolve) => child.once("exit", () => resolve()));
  child.kill("SIGKILL"); // abrupt on purpose: the broker sees the connection drop
  await gone;
}

const command = (id: WorkerId, cmd: string) => workers.get(id)!.child?.send({ cmd });

async function publishJobs(count: number, label: string): Promise<string[]> {
  if (!Number.isInteger(count) || count < 1 || count > MAX_JOBS_PER_REQUEST) throw new HttpError(400, `count must be 1-${MAX_JOBS_PER_REQUEST}`);
  if (jobsPublished + count > MAX_JOBS_TOTAL) throw new HttpError(409, `the demo is limited to ${MAX_JOBS_TOTAL} jobs per run (${jobsPublished} used)`);
  const ids: string[] = [];
  for (let i = 0; i < count; i++) {
    const jobId = `${label}-${String(jobsPublished + 1).padStart(4, "0")}`;
    const result = await producer!.publish({ routingKey: REPORT_ROUTING_KEY, payload: new TextEncoder().encode(JSON.stringify(buildSampleFixture(jobId))) });
    if (result.kind !== "confirmed") throw new HttpError(409, `publish was ${result.kind}${result.kind === "rejected" ? ` (${result.reason})` : ""}`);
    jobsPublished++;
    ids.push(jobId);
  }
  return ids;
}

/**
 * The failure story, deterministic: worker-2 is paused so worker-1 certainly gets the job, worker-1 is told
 * to hold it, then worker-1 is killed while it holds it. The broker requeues the copy when it sees the
 * connection close, and worker-2 reclaims the same message with a fresh delivery ID and completes it.
 */
async function runScenario(): Promise<Record<string, unknown>> {
  if (scenarios >= MAX_SCENARIOS) throw new HttpError(409, `the demo is limited to ${MAX_SCENARIOS} scenario runs`);
  for (const w of workers.values()) {
    if (w.state === "holding") throw new HttpError(409, `${w.id} is holding a job: release or stop it first`);
    if (w.state === "stopped") await spawnWorker(w.id);
  }
  scenarios++;
  try {
    const paused = waitFor("worker-2 to pause", (m) => (m["worker"] === "worker-2" && m["event"] === "paused" ? true : undefined));
    command("worker-2", "pause");
    await paused;
    command("worker-1", "hold-next");
    const [published] = await publishJobs(1, "failure");
    const held = await waitFor("worker-1 to hold a job", (m) => (m["worker"] === "worker-1" && m["event"] === "holding" ? m : undefined));
    log(`worker-1 holds job=${held["jobId"]} messageId=${held["messageId"]} deliveryId=${held["deliveryId"]}; stopping it`);
    const redelivered = waitFor("worker-2 to finish the reclaimed job", (m) => (m["worker"] === "worker-2" && m["event"] === "acknowledged" && m["messageId"] === held["messageId"] ? m : undefined));
    await stopWorker("worker-1");
    command("worker-2", "resume");
    const done = await redelivered;
    const result = {
      publishedJob: published,
      jobId: held["jobId"],
      messageId: held["messageId"],
      firstDeliveryId: held["deliveryId"],
      secondDeliveryId: done["deliveryId"],
      redelivered: done["redelivered"],
      acknowledgeResult: done["result"],
      finishedBy: "worker-2",
    };
    lastScenario = result;
    log(`worker-2 reclaimed messageId=${result.messageId} with a new deliveryId and the broker answered ${result.acknowledgeResult}`);
    return result;
  } finally {
    command("worker-2", "resume");
  }
}

// --- control server ------------------------------------------------------------------------------

class HttpError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

function stateJson() {
  return {
    workers: [...workers.values()].map((w) => ({ id: w.id, state: w.state, pid: w.child?.pid ?? null, holding: w.state === "holding" ? w.current ?? null : null, current: w.current ?? null, acknowledged: w.acknowledged })),
    jobsPublished,
    jobsLimit: MAX_JOBS_TOTAL,
    scenarioRuns: scenarios,
    scenarioLimit: MAX_SCENARIOS,
    busy,
    lastScenario: lastScenario ?? null,
  };
}

async function readJson(req: IncomingMessage): Promise<Record<string, any>> {
  let size = 0;
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    size += (chunk as Buffer).length;
    if (size > 1024) throw new HttpError(413, "body too large");
    chunks.push(chunk as Buffer);
  }
  if (chunks.length === 0) return {};
  try {
    const parsed: unknown = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    if (typeof parsed !== "object" || parsed === null) throw new Error();
    return parsed as Record<string, any>;
  } catch {
    throw new HttpError(400, "body must be a JSON object");
  }
}

function workerFrom(body: Record<string, any>): WorkerId {
  const id = body["worker"];
  if (!WORKER_IDS.includes(id)) throw new HttpError(400, `worker must be one of ${WORKER_IDS.join(", ")}`);
  return id;
}

async function route(method: string, url: string, body: Record<string, any>): Promise<unknown> {
  if (method === "GET" && url === "/demo/state") return stateJson();
  if (method !== "POST") throw new HttpError(404, "not found");
  if (busy) throw new HttpError(409, "another demo action is still running");
  busy = true;
  try {
    switch (url) {
      case "/demo/enqueue":
        return { jobs: await publishJobs(Number(body["count"] ?? 1), "sample") };
      case "/demo/hold": {
        const id = workerFrom(body);
        const w = workers.get(id)!;
        if (w.state === "stopped") throw new HttpError(409, `${id} is stopped`);
        command(id, "hold-next");
        return { armed: id };
      }
      case "/demo/release": {
        const id = workerFrom(body);
        if (workers.get(id)!.state !== "holding") throw new HttpError(409, `${id} is not holding a job`);
        command(id, "release");
        return { released: id };
      }
      case "/demo/stop": {
        const id = workerFrom(body);
        await stopWorker(id);
        return { stopped: id };
      }
      case "/demo/restart": {
        const id = workerFrom(body);
        if (workers.get(id)!.state !== "stopped") throw new HttpError(409, `${id} is already running`);
        await spawnWorker(id);
        return { started: id };
      }
      case "/demo/scenario":
        return await runScenario();
      default:
        throw new HttpError(404, "not found");
    }
  } finally {
    busy = false;
  }
}

async function handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
  const origin = req.headers.origin;
  const allowed = origin !== undefined && allowedOrigins.has(origin);
  if (allowed) {
    res.setHeader("Access-Control-Allow-Origin", origin);
    res.setHeader("Vary", "Origin");
    res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
    res.setHeader("Access-Control-Allow-Headers", "Content-Type");
  }
  const send = (status: number, payload: unknown) => {
    res.writeHead(status, { "Content-Type": "application/json", "Cache-Control": "no-store" });
    res.end(JSON.stringify(payload));
  };
  try {
    if (req.method === "OPTIONS") {
      res.writeHead(allowed ? 204 : 403).end();
      return;
    }
    // Controls act on processes, so a page we did not serve must not be able to drive them: require our
    // console's origin on every request and a JSON content type (which forces a CORS preflight).
    if (!allowed) throw new HttpError(403, "controls may only be used from the console served by this demo");
    if (req.method === "POST" && !String(req.headers["content-type"] ?? "").startsWith("application/json")) throw new HttpError(415, "send application/json");
    send(200, await route(req.method ?? "GET", (req.url ?? "/").split("?")[0]!, req.method === "POST" ? await readJson(req) : {}));
  } catch (err) {
    if (err instanceof HttpError) send(err.status, { error: err.message });
    else {
      console.error("[console-demo] control error:", err);
      send(500, { error: err instanceof Error ? err.message : "internal error" });
    }
  }
}

// --- lifecycle -----------------------------------------------------------------------------------

function startBroker(controlUrl: string): Promise<{ port: number; managementUrl: string }> {
  const args = [
    brokerMain,
    "--port", "0",
    "--data-dir", path.join(tempDir, "data"),
    "--prefetch", "1",
    "--management-port", values["management-port"]!,
    "--demo-controls-url", controlUrl,
    "--management-plugin", localScript("./visitor/plugin.ts"),
  ];
  broker = spawn(process.execPath, args, { stdio: ["ignore", "pipe", "inherit"] });
  children.add(broker);
  const child = broker;
  return new Promise((resolve, reject) => {
    let port: number | undefined;
    const timer = setTimeout(() => reject(new Error("broker did not report readiness in time")), STEP_TIMEOUT_MS);
    child.once("exit", (code) => {
      children.delete(child);
      if (shuttingDown) return;
      reject(new Error(`broker exited (code ${code})`));
      void shutdown(1, `broker exited unexpectedly (code ${code})`);
    });
    createInterface({ input: child.stdout! }).on("line", (line) => {
      console.log(`[broker] ${line}`);
      const tcp = /^broker listening host=\S+ port=(\d+)$/.exec(line);
      if (tcp) port = Number(tcp[1]);
      const web = /^broker management listening url=(\S+)$/.exec(line);
      if (web && port !== undefined) {
        clearTimeout(timer);
        resolve({ port, managementUrl: web[1]! });
      }
    });
  });
}

async function shutdown(code: number, reason: string): Promise<void> {
  if (shuttingDown) return;
  shuttingDown = true;
  log(`stopping: ${reason}`);
  for (const id of WORKER_IDS) await stopWorker(id).catch(() => {});
  await producer?.close().catch(() => {});
  if (broker !== undefined && broker.exitCode === null && broker.signalCode === null) {
    const gone = new Promise<void>((resolve) => broker!.once("exit", () => resolve()));
    broker.kill("SIGTERM");
    const killer = setTimeout(() => broker!.kill("SIGKILL"), 5000);
    await gone;
    clearTimeout(killer);
  }
  control.close();
  control.closeAllConnections();
  if (tempDir !== "") {
    await rm(tempDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }).catch((err) => console.error(`[console-demo] could not remove ${tempDir}: ${err}`));
    log(`removed the temporary data directory ${tempDir} (journal and exports)`);
  }
  process.exit(code);
}

const control = createServer((req, res) => void handle(req, res));
for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => void shutdown(0, signal));

try {
  tempDir = await mkdtemp(path.join(os.tmpdir(), "broker-console-demo-"));
  await new Promise<void>((resolve, reject) => {
    control.once("error", reject);
    control.listen(Number(values["control-port"]), "127.0.0.1", resolve);
  });
  const controlUrl = `http://127.0.0.1:${(control.address() as { port: number }).port}`;
  const started = await startBroker(controlUrl);
  brokerPort = started.port;
  const origin = new URL(started.managementUrl);
  allowedOrigins = new Set([`http://127.0.0.1:${origin.port}`, `http://localhost:${origin.port}`]);

  producer = await BrokerClient.connect({ port: brokerPort });
  await producer.declareQueue(REPORT_QUEUE);
  await producer.bind({ queue: REPORT_QUEUE, routingKey: REPORT_ROUTING_KEY });
  await Promise.all(WORKER_IDS.map((id) => spawnWorker(id)));

  log(`console: http://127.0.0.1:${origin.port}/   metrics: http://127.0.0.1:${origin.port}/metrics`);
  log(`two demo workers are running against the durable queue "${REPORT_QUEUE}". Press Ctrl+C to stop; temporary data is deleted on exit.`);
  console.log(`console demo ready url=http://127.0.0.1:${origin.port}/`);
} catch (err) {
  console.error(`[console-demo] FAILED: ${err instanceof Error ? err.message : String(err)}`);
  await shutdown(1, "startup failed");
}
