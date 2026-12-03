// Benchmark of the durable broker as a client experiences it.
//
//   pnpm bench:broker                (see the README for options)
//
// The broker is its own process (durable mode, a fresh temporary data directory per case). This
// process drives it over loopback TCP with the public SDK and times everything with
// performance.now(). Producers and workers therefore share this process's event loop: the numbers
// include client-side CPU and cannot exceed what one Node process can drive.
//
// Definitions
//   publish latency   from calling publish() to receiving `confirmed`. Only confirmed publishes count.
//   confirmed/s       confirmed publishes / (first publish call -> last confirmation)
//   acked copies/s    copies that got `ack_confirmed` / (window start -> last ack_confirmed). One queue and
//                     one copy per publish, so messages and copies are equal in every case here.
//   RSS               broker process resident memory, sampled about every 200 ms (so a peak between
//                     samples is missed): /proc on Linux, tasklist on Windows, ps on macOS.
// Rejected, failed and unknown outcomes are counted separately and excluded from latencies. A run
// that did not publish and complete everything is marked INCOMPLETE and says why.
//
// Consumers: each worker claims one delivery and acknowledges it before claiming the next. The
// pull interface has no wait-for-work operation, so steady-state workers do not poll the broker:
// they wait on an in-process signal raised when a publish is confirmed (confirmed means claimable),
// and drain-only workers stop at the first `empty`.
import { execFile, spawn, type ChildProcess } from "node:child_process";
import { mkdtemp, readdir, readFile, rm, stat } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { parseArgs, promisify } from "node:util";
import { fileURLToPath } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { BrokerClient, ConnectionClosedError } from "@broker/sdk";
import { median, perSecond, summarize, type Summary } from "./bench-stats.ts";

const run = promisify(execFile);

const { values: args } = parseArgs({
  options: {
    messages: { type: "string", default: "1000" },
    backlog: { type: "string", default: "2000" },
    "restart-backlog": { type: "string", default: "5000" },
    "in-flight": { type: "string", default: "32" },
    warmup: { type: "string", default: "100" },
    rounds: { type: "string", default: "3" },
    "payload-bytes": { type: "string", default: "1024" },
    "data-root": { type: "string" },
    "case-timeout-s": { type: "string", default: "240" },
  },
});
const num = (v: string | undefined) => Number(v);
const MESSAGES = num(args.messages);
const BACKLOG = num(args.backlog);
const RESTART_BACKLOG = num(args["restart-backlog"]);
const IN_FLIGHT = num(args["in-flight"]);
const WARMUP = num(args.warmup);
const ROUNDS = num(args.rounds);
const PAYLOAD_BYTES = num(args["payload-bytes"]);
const CASE_MS = num(args["case-timeout-s"]) * 1000;
const DATA_ROOT = args["data-root"] ?? os.tmpdir();
const BROKER_PREFETCH = 8;
const READY_MS = 20_000;
const QUEUE = "bench";
const KEY = "bench.key";
const PAYLOAD = new Uint8Array(PAYLOAD_BYTES).fill(0x61);
for (const [name, v] of Object.entries({ MESSAGES, BACKLOG, RESTART_BACKLOG, IN_FLIGHT, WARMUP, ROUNDS, PAYLOAD_BYTES, CASE_MS })) {
  if (!Number.isInteger(v) || v < 1) throw new Error(`${name} must be a positive integer`);
}

const brokerMain = fileURLToPath(import.meta.resolve("@broker/broker/main"));
const children = new Set<ChildProcess>();
const dirs = new Set<string>();
const log = (message: string) => console.error(`[bench] ${message}`);

// --- processes and memory ---------------------------------------------------------------------

interface RunningBroker {
  readonly child: ChildProcess;
  readonly port: number;
  /** spawn() to the readiness line, in ms. Includes launching Node. */
  readonly readyMs: number;
  readonly recoveredLine: string | undefined;
}

async function startBroker(dir: string, extra: string[] = []): Promise<RunningBroker> {
  const startedAt = performance.now();
  const child = spawn(process.execPath, [brokerMain, "--port", "0", "--data-dir", dir, "--prefetch", String(BROKER_PREFETCH), ...extra], {
    stdio: ["ignore", "pipe", "pipe"],
  });
  children.add(child);
  let recoveredLine: string | undefined;
  const output: string[] = [];
  const port = await new Promise<number>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`broker was not ready within ${READY_MS} ms:\n${output.join("\n")}`)), READY_MS);
    child.once("exit", (code) => reject(new Error(`broker exited with code ${code} before it was ready:\n${output.join("\n")}`)));
    for (const stream of [child.stdout!, child.stderr!]) {
      createInterface({ input: stream }).on("line", (line) => {
        output.push(line);
        if (line.startsWith("broker: recovered ")) recoveredLine = line;
        const match = /^broker listening host=\S+ port=(\d+)$/.exec(line);
        if (match) {
          clearTimeout(timer);
          resolve(Number(match[1]));
        }
      });
    }
  });
  return { child, port, readyMs: performance.now() - startedAt, recoveredLine };
}

async function kill(child: ChildProcess): Promise<void> {
  if (child.exitCode === null && child.signalCode === null) {
    child.kill("SIGKILL");
    await new Promise<void>((resolve) => child.once("exit", () => resolve()));
  }
}

async function readRssKiB(pid: number): Promise<number | undefined> {
  try {
    if (process.platform === "linux") {
      const status = await readFile(`/proc/${pid}/status`, "utf8");
      return Number(/^VmRSS:\s+(\d+) kB/m.exec(status)?.[1]);
    }
    if (process.platform === "win32") {
      const { stdout } = await run("tasklist", ["/FI", `PID eq ${pid}`, "/FO", "CSV", "/NH"]);
      const field = /"([\d.,\s]+) K"\s*$/m.exec(stdout.trim())?.[1];
      return field === undefined ? undefined : Number(field.replace(/[^\d]/g, ""));
    }
    const { stdout } = await run("ps", ["-o", "rss=", "-p", String(pid)]);
    return Number(stdout.trim());
  } catch {
    return undefined;
  }
}

/** Samples a process's RSS in the background until stopped. */
function sampleRss(pid: number): { stop(): Promise<{ peakMiB: number | undefined; samples: number }> } {
  let running = true;
  let peak: number | undefined;
  let samples = 0;
  const loop = (async () => {
    while (running) {
      const kib = await readRssKiB(pid);
      if (kib !== undefined && Number.isFinite(kib)) {
        samples++;
        peak = Math.max(peak ?? 0, kib);
      }
      await delay(200);
    }
  })();
  return {
    async stop() {
      running = false;
      await loop;
      const last = await readRssKiB(pid);
      if (last !== undefined && Number.isFinite(last)) peak = Math.max(peak ?? 0, last);
      return { peakMiB: peak === undefined ? undefined : peak / 1024, samples };
    },
  };
}

async function journalBytes(dir: string): Promise<number> {
  let total = 0;
  for (const name of await readdir(dir)) if (/^journal(\.\d+)?\.log$/.test(name)) total += (await stat(path.join(dir, name))).size;
  return total;
}

async function freshDir(): Promise<string> {
  const dir = await mkdtemp(path.join(DATA_ROOT, "broker-bench-"));
  dirs.add(dir);
  return dir;
}

// --- workload pieces --------------------------------------------------------------------------

interface Tally {
  latenciesMs: number[];
  rejected: number;
  failed: number;
  unknown: number;
  firstStart: number | undefined;
  lastConfirm: number | undefined;
}
const newTally = (): Tally => ({ latenciesMs: [], rejected: 0, failed: 0, unknown: 0, firstStart: undefined, lastConfirm: undefined });

/** Signal from producer to consumer: how many publishes are confirmed (claimable), and whether publishing is over. */
class Gate {
  confirmed = 0;
  done = false;
  #waiters: Array<() => void> = [];
  notify(): void {
    for (const wake of this.#waiters.splice(0)) wake();
  }
  change(): Promise<void> {
    return new Promise((resolve) => this.#waiters.push(resolve));
  }
}

/** Publishes `total` messages with at most `inFlight` outstanding. Records into `tally` only when it is given. */
async function publishPool(client: BrokerClient, total: number, inFlight: number, deadline: number, tally?: Tally, gate?: Gate): Promise<void> {
  let next = 0;
  const loop = async () => {
    while (next < total && performance.now() < deadline) {
      next++;
      const start = performance.now();
      if (tally !== undefined && tally.firstStart === undefined) tally.firstStart = start;
      try {
        const result = await client.publish({ routingKey: KEY, payload: PAYLOAD });
        const end = performance.now();
        if (result.kind === "confirmed") {
          if (tally !== undefined) {
            tally.latenciesMs.push(end - start);
            tally.lastConfirm = end;
          }
          if (gate !== undefined) {
            gate.confirmed++;
            gate.notify();
          }
        } else if (result.kind === "rejected") {
          if (tally !== undefined) tally.rejected++;
        } else if (tally !== undefined) {
          tally.failed++; // enqueued (memory mode) or unroutable: neither is expected here
        }
      } catch (err) {
        if (tally !== undefined) {
          if (err instanceof ConnectionClosedError && err.outcome === "unknown") tally.unknown++;
          else tally.failed++;
        }
      }
    }
  };
  await Promise.all(Array.from({ length: inFlight }, loop));
}

interface ConsumeResult {
  acked: number;
  failures: number;
  lastAck: number | undefined;
}

/** Claim then acknowledge, one delivery at a time, until `stop()` says there is nothing more to wait for. */
async function consume(worker: BrokerClient, deadline: number, next: () => Promise<"claim" | "stop">): Promise<ConsumeResult> {
  const result: ConsumeResult = { acked: 0, failures: 0, lastAck: undefined };
  while (performance.now() < deadline && (await next()) === "claim") {
    const claimed = await worker.claim({ queue: QUEUE });
    if (claimed.kind !== "delivery") {
      if (claimed.kind !== "empty") result.failures++;
      break;
    }
    const ack = await worker.acknowledge({ queue: QUEUE, deliveryId: claimed.deliveryId });
    if (ack.kind === "ack_confirmed") {
      result.acked++;
      result.lastAck = performance.now();
    } else result.failures++;
  }
  return result;
}

/** Outside any timed window: publish and drain `WARMUP` messages so connections, the journal file and the JIT are warm. */
async function warmUp(producer: BrokerClient, worker: BrokerClient, inFlight: number): Promise<void> {
  await publishPool(producer, WARMUP, inFlight, Infinity);
  await consume(worker, Infinity, async () => "claim");
}

async function setup(client: BrokerClient): Promise<void> {
  await client.declareQueue(QUEUE);
  await client.bind({ queue: QUEUE, routingKey: KEY });
}

// --- cases ------------------------------------------------------------------------------------

interface Row {
  readonly name: string;
  readonly policy: string;
  readonly inFlight: number;
  readonly workers: number;
  readonly attempted: number;
  readonly confirmed: number;
  readonly latency: Summary | undefined;
  readonly confirmedPerSec: number | undefined;
  readonly ackedCopies: number;
  readonly ackedPerSec: number | undefined;
  readonly windowSeconds: number;
  readonly rssPeakMiB: number | undefined;
  readonly rejected: number;
  readonly failed: number;
  readonly unknown: number;
  readonly incomplete: string[];
}

function finishRow(
  base: Pick<Row, "name" | "policy" | "inFlight" | "workers" | "attempted">,
  tally: Tally,
  consumed: ConsumeResult[],
  ackWindowStart: number,
  rss: number | undefined,
  gate: { timedOut: boolean },
): Row {
  const acked = consumed.reduce((n, c) => n + c.acked, 0);
  const consumeFailures = consumed.reduce((n, c) => n + c.failures, 0);
  const lastAck = Math.max(...consumed.map((c) => c.lastAck ?? 0), 0);
  const confirmed = tally.latenciesMs.length;
  const incomplete: string[] = [];
  if (gate.timedOut) incomplete.push("hit the case deadline");
  if (confirmed !== base.attempted) incomplete.push(`only ${confirmed} of ${base.attempted} publishes confirmed`);
  if (acked !== confirmed) incomplete.push(`only ${acked} of ${confirmed} confirmed copies reached ack_confirmed`);
  if (consumeFailures > 0) incomplete.push(`${consumeFailures} consumer failures`);
  if (tally.rejected + tally.failed + tally.unknown > 0) incomplete.push("rejected, failed or unknown publish outcomes");
  return {
    ...base,
    confirmed,
    latency: summarize(tally.latenciesMs),
    confirmedPerSec: tally.firstStart === undefined || tally.lastConfirm === undefined ? undefined : perSecond(confirmed, tally.lastConfirm - tally.firstStart),
    ackedCopies: acked,
    ackedPerSec: perSecond(acked, lastAck - ackWindowStart),
    windowSeconds: (lastAck - ackWindowStart) / 1000,
    rssPeakMiB: rss,
    rejected: tally.rejected,
    failed: tally.failed,
    unknown: tally.unknown,
    incomplete,
  };
}

/** Case: producer(s) publish while a worker drains. `inFlight` 1 is the serial producer. */
async function steadyCase(name: string, inFlight: number, brokerArgs: string[], policy: string): Promise<Row> {
  const dir = await freshDir();
  const broker = await startBroker(dir, brokerArgs);
  const rss = sampleRss(broker.child.pid!);
  const producer = await BrokerClient.connect({ port: broker.port, maxInFlight: inFlight, maxQueued: 0 });
  const worker = await BrokerClient.connect({ port: broker.port });
  const timeout = { timedOut: false };
  try {
    await setup(producer);
    await warmUp(producer, worker, inFlight);

    const deadline = performance.now() + CASE_MS;
    const gate = new Gate();
    const tally = newTally();
    const windowStart = performance.now();
    const producing = publishPool(producer, MESSAGES, inFlight, deadline, tally, gate).then(() => {
      gate.done = true;
      gate.notify();
    });
    let claimed = 0;
    const consuming = consume(worker, deadline, async () => {
      while (claimed >= gate.confirmed && !gate.done) await gate.change();
      if (claimed >= gate.confirmed) return "stop";
      claimed++;
      return "claim";
    });
    await producing;
    const consumed = await consuming;
    timeout.timedOut = performance.now() >= deadline;
    const peak = (await rss.stop()).peakMiB;
    return finishRow({ name, policy, inFlight, workers: 1, attempted: MESSAGES }, tally, [consumed], windowStart, peak, timeout);
  } finally {
    await Promise.allSettled([producer.close(), worker.close()]);
    await rss.stop().catch(() => {});
    await kill(broker.child);
  }
}

/** Case: publish a known backlog first, then start `workers` consumers and time the drain. */
async function burstCase(workers: number): Promise<Row> {
  const dir = await freshDir();
  const broker = await startBroker(dir);
  const rss = sampleRss(broker.child.pid!);
  const producer = await BrokerClient.connect({ port: broker.port, maxInFlight: IN_FLIGHT, maxQueued: 0 });
  const consumers = await Promise.all(Array.from({ length: workers }, () => BrokerClient.connect({ port: broker.port })));
  try {
    await setup(producer);
    await warmUp(producer, consumers[0]!, IN_FLIGHT);

    const deadline = performance.now() + CASE_MS;
    const tally = newTally();
    await publishPool(producer, BACKLOG, IN_FLIGHT, deadline, tally); // the fill, with no consumers running
    const drainStart = performance.now();
    const consumed = await Promise.all(consumers.map((c) => consume(c, deadline, async () => "claim")));
    const peak = (await rss.stop()).peakMiB;
    return finishRow({ name: "burst and drain", policy: "group commit (default)", inFlight: IN_FLIGHT, workers, attempted: BACKLOG }, tally, consumed, drainStart, peak, {
      timedOut: performance.now() >= deadline,
    });
  } finally {
    await Promise.allSettled([producer.close(), ...consumers.map((c) => c.close())]);
    await rss.stop().catch(() => {});
    await kill(broker.child);
  }
}

interface RestartResult {
  readonly backlogCopies: number;
  readonly journalBytes: number;
  readonly startupMs: number[];
  readonly emptyStartupMs: number[];
  readonly recovered: string | undefined;
  readonly incomplete: string[];
}

/** Case: a known durable backlog, the broker killed, then launch a replacement and time startup to ready. */
async function restartCase(): Promise<RestartResult> {
  const dir = await freshDir();
  const first = await startBroker(dir);
  const producer = await BrokerClient.connect({ port: first.port, maxInFlight: IN_FLIGHT, maxQueued: 0 });
  const incomplete: string[] = [];
  const tally = newTally();
  try {
    await setup(producer);
    await publishPool(producer, RESTART_BACKLOG, IN_FLIGHT, performance.now() + CASE_MS, tally);
  } finally {
    await producer.close().catch(() => {});
    await kill(first.child); // abrupt: the journal is exactly what was confirmed
  }
  if (tally.latenciesMs.length !== RESTART_BACKLOG) incomplete.push(`only ${tally.latenciesMs.length} of ${RESTART_BACKLOG} backlog publishes confirmed`);
  const bytes = await journalBytes(dir);

  const startupMs: number[] = [];
  let recovered: string | undefined;
  for (let i = 0; i < 3; i++) {
    const again = await startBroker(dir); // spawn to readiness, includes launching Node and recovering the journal
    startupMs.push(again.readyMs);
    recovered = again.recoveredLine;
    await kill(again.child);
  }
  const emptyStartupMs: number[] = [];
  for (let i = 0; i < 3; i++) {
    const emptyDir = await freshDir();
    const empty = await startBroker(emptyDir);
    emptyStartupMs.push(empty.readyMs);
    await kill(empty.child);
  }
  return { backlogCopies: tally.latenciesMs.length, journalBytes: bytes, startupMs, emptyStartupMs, recovered, incomplete };
}

// --- environment and reporting ----------------------------------------------------------------

async function describeStorage(dir: string): Promise<string> {
  try {
    if (process.platform === "win32") {
      const drive = path.parse(path.resolve(dir)).root.replace(/[:\\]/g, "");
      const { stdout } = await run("powershell", [
        "-NoProfile",
        "-Command",
        `$d = Get-Partition -DriveLetter ${drive} | Get-Disk | Get-PhysicalDisk; "$($d.FriendlyName), $($d.MediaType), $($d.BusType)"; (Get-Volume -DriveLetter ${drive}).FileSystem`,
      ], { timeout: 20_000 });
      const [disk, fs] = stdout.trim().split(/\r?\n/);
      return `${disk ?? "unknown disk"}, ${fs ?? "unknown fs"}, drive ${drive}:`;
    }
    const { stdout } = await run("df", ["-T", dir]);
    return stdout.trim().split("\n").at(-1)?.replace(/\s+/g, " ") ?? "unknown";
  } catch {
    return "unknown (could not query)";
  }
}

const fmt = (v: number | undefined, digits = 1) => (v === undefined || !Number.isFinite(v) ? "n/a" : v.toFixed(digits));
const latencyCell = (row: Row) => (row.latency === undefined ? "n/a" : `${fmt(row.latency.p50, 2)} / ${fmt(row.latency.p95, 2)} / ${fmt(row.latency.p99, 2)} (n=${row.latency.n})`);
const flag = (row: Row) => (row.incomplete.length === 0 ? "" : ` **INCOMPLETE: ${row.incomplete.join("; ")}**`);
const outcomes = (row: Row) => `${row.rejected}/${row.failed}/${row.unknown}`;

const hardStop = setTimeout(() => {
  console.error("[bench] FAILED: overall deadline exceeded");
  for (const c of children) c.kill("SIGKILL");
  process.exit(1);
}, CASE_MS * 12);

let failed = false;
try {
  const storage = await describeStorage(DATA_ROOT);
  const cpus = os.cpus();
  const environment = [
    `OS: ${os.type()} ${os.release()} (${os.version()}) ${os.arch()}`,
    `Node: ${process.version}`,
    `CPU: ${cpus[0]?.model.trim() ?? "unknown"} x ${cpus.length} logical`,
    `Memory: ${(os.totalmem() / 1024 ** 3).toFixed(1)} GiB`,
    `Storage under test: ${DATA_ROOT} on ${storage}`,
  ];
  log(environment.join(" | "));

  const rows: Row[] = [];
  log(`serial producer: ${MESSAGES} messages`);
  rows.push(await steadyCase("serial producer", 1, [], "group commit (default)"));
  log(`concurrent producer vs one-sync-per-record, ${ROUNDS} alternating rounds, ${IN_FLIGHT} in flight`);
  const comparison: Row[] = [];
  for (let round = 0; round < ROUNDS; round++) {
    comparison.push(await steadyCase("concurrent producer", IN_FLIGHT, [], "group commit (default)"));
    comparison.push(await steadyCase("concurrent producer", IN_FLIGHT, ["--journal-max-batch-records", "1"], "one sync per record"));
  }
  for (const workers of [1, 2]) {
    log(`burst and drain: ${BACKLOG} backlog, ${workers} worker(s)`);
    rows.push(await burstCase(workers));
  }
  log(`restart: ${RESTART_BACKLOG} backlog`);
  const restart = await restartCase();

  const header = "| case | in flight | workers | confirm p50 / p95 / p99 ms (n) | confirmed/s | acked copies/s | window s | broker RSS peak MiB | rejected/failed/unknown |\n|---|---|---|---|---|---|---|---|---|";
  const line = (r: Row) =>
    `| ${r.name}${r.name === "burst and drain" ? ` (${r.attempted} backlog; latency is the fill)` : ""}${flag(r)} | ${r.inFlight} | ${r.workers} | ${latencyCell(r)} | ${fmt(r.confirmedPerSec, 0)} | ${fmt(r.ackedPerSec, 0)} | ${fmt(r.windowSeconds, 2)} | ${fmt(r.rssPeakMiB, 0)} | ${outcomes(r)} |`;

  console.log(`\n### Environment\n\n${environment.map((e) => `- ${e}`).join("\n")}`);
  console.log(`\n### Workload\n\n- Durable mode, fresh temp directory per case, broker prefetch ${BROKER_PREFETCH}, payload ${PAYLOAD_BYTES} bytes, one queue, one copy per publish (messages = copies), warm-up ${WARMUP} messages outside the timed window.`);
  console.log(`- Serial and concurrent cases: ${MESSAGES} messages, one worker (claim, then ack, one at a time). Burst: ${BACKLOG} backlog. Concurrent: ${IN_FLIGHT} publishes in flight on one connection.`);
  console.log(`\n### Results\n\n${header}\n${rows.map(line).join("\n")}`);
  console.log(`\n### Group commit vs one sync per record (concurrent producer, ${IN_FLIGHT} in flight, ${ROUNDS} alternating rounds)\n\n${header}\n${comparison.map((r) => line({ ...r, name: `${r.policy}` })).join("\n")}`);
  const byPolicy = (policy: string) => comparison.filter((r) => r.policy === policy);
  for (const policy of ["group commit (default)", "one sync per record"]) {
    const set = byPolicy(policy);
    console.log(`\n- ${policy}: median confirmed/s ${fmt(median(set.map((r) => r.confirmedPerSec ?? NaN)), 0)} (runs: ${set.map((r) => fmt(r.confirmedPerSec, 0)).join(", ")}), median p99 ${fmt(median(set.map((r) => r.latency?.p99 ?? NaN)), 2)} ms`);
  }
  const restartNote = restart.recovered?.replace(/^broker: /, "") ?? "no recovery line seen";
  console.log(
    `\n### Restart (startup to ready, includes launching Node)\n\n| backlog copies | journal bytes | startup to ready ms (3 runs, median) | empty-journal startup ms (3 runs, median) |\n|---|---|---|---|\n| ${restart.backlogCopies}${restart.incomplete.length ? ` **INCOMPLETE: ${restart.incomplete.join("; ")}**` : ""} | ${restart.journalBytes} | ${fmt(median(restart.startupMs), 0)} (${restart.startupMs.map((m) => fmt(m, 0)).join(", ")}) | ${fmt(median(restart.emptyStartupMs), 0)} (${restart.emptyStartupMs.map((m) => fmt(m, 0)).join(", ")}) |\n\nBroker said: ${restartNote}`,
  );
  if ([...rows, ...comparison].some((r) => r.incomplete.length > 0) || restart.incomplete.length > 0) {
    failed = true;
    console.error("[bench] some cases were INCOMPLETE; see the tables");
  }
} catch (err) {
  failed = true;
  console.error(`[bench] FAILED: ${err instanceof Error ? err.stack ?? err.message : String(err)}`);
} finally {
  clearTimeout(hardStop);
  for (const c of children) if (c.exitCode === null && c.signalCode === null) c.kill("SIGKILL");
  await Promise.all([...children].map((c) => (c.exitCode === null && c.signalCode === null ? new Promise<void>((r) => c.once("exit", () => r())) : Promise.resolve())));
  for (const dir of dirs) await rm(dir, { recursive: true, force: true }).catch(() => {});
}
process.exitCode = failed ? 1 : 0;
