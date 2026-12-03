// End-to-end crash verification of the durable broker, through its production TCP interface.
//
//   pnpm verify:recovery
//
// Separate OS processes: the broker, a producer and the workers (the last two are
// recovery-actor.ts, driven over IPC, using the production SDK). This process is the verifier. It
// is never killed, and it keeps the only record of what was published, delivered and acknowledged,
// built from SDK responses and the scenario's own routing table, never from the broker's journal.
//
// Scenario
//   1. Producer publishes order-1, order-2 (routing key "order.created" fans out to fulfilment and
//      audit) and invoice-1, invoice-2 ("invoice.issued" -> billing). Workers complete three copies.
//   2. Worker w2 and w1 each hold a billing copy. w1 is killed. w2 must receive w1's copy: same
//      message ID, new delivery ID. (A duplicate attempt; no work lost.)
//   3. Producer publishes order-3, order-4, invoice-3 (never claimed) and lost-1. A verifier-owned
//      proxy swallows the broker's reply to lost-1 after the broker confirmed it, so the producer
//      sees an unknown outcome although the message is durable.
//   4. The broker is killed (SIGKILL) with a known mix outstanding, restarted on the same data
//      directory, and fresh workers drain every queue.
//   5. Reconcile (reconcile.ts): nothing completed was redelivered, nothing owed was lost, nothing
//      unintended was delivered, and every extra delivery is explained by a kill.
//
// No sleeps for correctness. The only wait loop polls for the broker to notice a dead worker, an
// event the broker does not announce; it is bounded. Every step has a deadline, the whole run has
// one, and every process is killed on the way out.
import { fork, spawn, type ChildProcess } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import {
  reconcile,
  type AckRecord,
  type DeliveryRecord,
  type Interruption,
  type PublishRecord,
  type Routes,
} from "./reconcile.ts";

const STEP_MS = 15_000;
const OVERALL_MS = 90_000;
const PREFETCH = 4; // lets a worker hold several unacknowledged deliveries
const ROUTES: Routes = { "order.created": ["fulfilment", "audit"], "invoice.issued": ["billing"] };
const LOST_APP_ID = "lost-1";

const brokerMain = fileURLToPath(import.meta.resolve("@broker/broker/main"));
const actorScript = fileURLToPath(new URL("./recovery-actor.ts", import.meta.url));

const children = new Set<ChildProcess>();
const brokerOutput: string[] = [];
const log = (message: string) => console.log(`[verify] ${message}`);

function killAll(): void {
  for (const child of children) if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
}

function exited(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) return Promise.resolve();
  return new Promise((resolve) => child.once("exit", () => resolve()));
}

async function kill(child: ChildProcess): Promise<void> {
  child.kill("SIGKILL"); // abrupt: nothing in the process gets to clean up
  await exited(child);
}

// --- processes ------------------------------------------------------------------------------

class Actor {
  readonly name: string;
  readonly child: ChildProcess;
  #next = 1;
  readonly #pending = new Map<number, { resolve: (reply: any) => void; reject: (error: Error) => void }>();

  private constructor(name: string, child: ChildProcess) {
    this.name = name;
    this.child = child;
    child.on("exit", () => {
      for (const p of this.#pending.values()) p.reject(new Error(`${name} exited`));
      this.#pending.clear();
    });
    child.on("message", (reply: any) => {
      const p = this.#pending.get(reply.id);
      if (p === undefined) return;
      this.#pending.delete(reply.id);
      if (reply.kind === "error") p.reject(new Error(`${name}: ${reply.message}`));
      else p.resolve(reply);
    });
  }

  static async start(name: string): Promise<Actor> {
    const child = fork(actorScript, [], { stdio: ["ignore", "inherit", "inherit", "ipc"] });
    children.add(child);
    const actor = new Actor(name, child);
    await actor.#expect(0);
    return actor;
  }

  #expect(id: number): Promise<any> {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.#pending.delete(id);
        reject(new Error(`${this.name} did not answer within ${STEP_MS} ms`));
      }, STEP_MS);
      this.#pending.set(id, {
        resolve: (reply) => (clearTimeout(timer), resolve(reply)),
        reject: (error) => (clearTimeout(timer), reject(error)),
      });
    });
  }

  call(cmd: string, fields: Record<string, unknown> = {}): Promise<any> {
    const id = this.#next++;
    const reply = this.#expect(id);
    this.child.send({ id, cmd, ...fields });
    return reply;
  }
}

async function startBroker(dir: string, label: string): Promise<{ child: ChildProcess; port: number }> {
  const child = spawn(process.execPath, [brokerMain, "--port", "0", "--data-dir", dir, "--prefetch", String(PREFETCH)], {
    stdio: ["ignore", "pipe", "pipe"],
  });
  children.add(child);
  const port = await new Promise<number>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`${label} did not report readiness within ${STEP_MS} ms`)), STEP_MS);
    child.once("exit", (code) => reject(new Error(`${label} exited with code ${code} before it was ready`)));
    for (const stream of [child.stdout!, child.stderr!]) {
      createInterface({ input: stream }).on("line", (line) => {
        brokerOutput.push(`[${label}] ${line}`);
        if (/^broker: recovered /.test(line) || /torn|WARNING/.test(line)) log(`${label}: ${line.replace(/^broker: /, "")}`);
        const match = /^broker listening host=\S+ port=(\d+)$/.exec(line);
        if (match) {
          clearTimeout(timer);
          resolve(Number(match[1]));
        }
      });
    }
  });
  return { child, port };
}

/** Splits a byte stream into complete newline-terminated frames. */
function lineSplitter(onLine: (line: Buffer) => void): (chunk: Buffer) => void {
  let rest = Buffer.alloc(0);
  return (chunk) => {
    rest = Buffer.concat([rest, chunk]);
    for (let at = rest.indexOf(10); at !== -1; at = rest.indexOf(10)) {
      onLine(rest.subarray(0, at));
      rest = rest.subarray(at + 1);
    }
  };
}

/**
 * Sits between the producer and the broker. It forwards everything unchanged except one thing: the
 * broker's reply to the publish carrying LOST_APP_ID is swallowed and both sockets are closed.
 * That is the moment after the broker durably confirmed the message and before the producer heard.
 * It lives in the verifier; the broker has no fault-injection hook.
 */
function startLossyProxy(upstreamPort: () => number): Promise<{ port: number; confirmedOnTheWire: Set<string>; close(): void }> {
  const confirmedOnTheWire = new Set<string>();
  const server = net.createServer((client) => {
    const upstream = net.connect({ host: "127.0.0.1", port: upstreamPort() });
    const doomed = new Map<string, string>(); // request id -> application ID
    const drop = () => (client.destroy(), upstream.destroy());
    client.on("error", drop).on("close", drop);
    upstream.on("error", drop).on("close", drop);

    client.on("data", (chunk) => upstream.write(chunk));
    client.on("data", lineSplitter((line) => {
      try {
        const request = JSON.parse(line.toString("utf8"));
        if (request.op !== "publish") return;
        const payload = JSON.parse(Buffer.from(request.payload, "base64").toString("utf8"));
        if (payload.appId === LOST_APP_ID) doomed.set(request.id, payload.appId);
      } catch {
        // not a frame we care about
      }
    }));
    upstream.on("data", lineSplitter((line) => {
      let appId: string | undefined;
      try {
        const response = JSON.parse(line.toString("utf8"));
        appId = doomed.get(response.id);
        if (appId !== undefined && response.ok === true && response.result?.kind === "confirmed") confirmedOnTheWire.add(appId);
      } catch {
        // forward whatever it is
      }
      if (appId !== undefined) return drop(); // swallow the reply, then cut the connection
      client.write(Buffer.concat([line, Buffer.from("\n")]));
    }));
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve({ port: (server.address() as net.AddressInfo).port, confirmedOnTheWire, close: () => server.close() }));
  });
}

// --- evidence ---------------------------------------------------------------------------------

let seq = 0;
let epoch = 1;
const publishes: PublishRecord[] = [];
const deliveries: DeliveryRecord[] = [];
const acks: AckRecord[] = [];
const interruptions: Interruption[] = [];
const sentPayloads = new Map<string, string>(); // application ID -> payload the verifier sent

async function publish(producer: Actor, proxy: { confirmedOnTheWire: Set<string> }, appId: string, routingKey: string): Promise<void> {
  const payload = JSON.stringify({ appId, key: routingKey });
  sentPayloads.set(appId, payload);
  const reply = await producer.call("publish", { routingKey, payload });
  if (reply.kind === "confirmed") {
    publishes.push({ appId, routingKey, outcome: "confirmed", messageId: reply.messageId, queues: reply.queues });
  } else if (reply.kind === "unknown-outcome") {
    publishes.push({ appId, routingKey, outcome: "unknown", confirmedOnTheWire: proxy.confirmedOnTheWire.has(appId) });
  } else {
    throw new Error(`publish ${appId} got ${JSON.stringify(reply)}`);
  }
}

async function claim(worker: Actor, queue: string): Promise<DeliveryRecord | undefined> {
  const reply = await worker.call("claim", { queue });
  if (reply.kind === "empty") return undefined;
  if (reply.kind !== "delivery") throw new Error(`${worker.name} claim on ${queue} got ${reply.kind}`);
  let appId: string | undefined;
  try {
    appId = JSON.parse(reply.payload).appId;
  } catch {
    // unreadable payload: appId stays undefined and the reconciliation flags it
  }
  const record: DeliveryRecord = {
    seq: ++seq,
    epoch,
    worker: worker.name,
    queue,
    messageId: reply.messageId,
    deliveryId: reply.deliveryId,
    appId,
    payloadMatches: appId !== undefined && sentPayloads.get(appId) === reply.payload,
    redelivered: reply.redelivered,
  };
  deliveries.push(record);
  return record;
}

async function ack(worker: Actor, delivery: DeliveryRecord): Promise<void> {
  const reply = await worker.call("ack", { queue: delivery.queue, deliveryId: delivery.deliveryId });
  acks.push({ seq: ++seq, epoch, worker: worker.name, queue: delivery.queue, messageId: delivery.messageId, deliveryId: delivery.deliveryId, result: reply.kind });
  if (reply.kind !== "ack_confirmed") throw new Error(`${worker.name} acknowledgement of ${delivery.appId}@${delivery.queue} got ${reply.kind}`);
}

function need<T>(value: T | undefined, what: string): T {
  if (value === undefined) throw new Error(`precondition failed: ${what}`);
  return value;
}

async function drain(worker: Actor, queue: string): Promise<number> {
  let completed = 0;
  for (let i = 0; i < 100; i++) {
    const delivery = await claim(worker, queue);
    if (delivery === undefined) return completed;
    await ack(worker, delivery);
    completed++;
  }
  throw new Error(`queue ${queue} did not drain within 100 deliveries`);
}

// --- scenario ---------------------------------------------------------------------------------

const hardStop = setTimeout(() => {
  console.error(`[verify] FAILED: the run exceeded its overall deadline of ${OVERALL_MS} ms`);
  killAll();
  process.exit(1);
}, OVERALL_MS);

const dataDir = await mkdtemp(path.join(os.tmpdir(), "broker-verify-recovery-"));
let failed = false;
try {
  log(`temporary data directory ${dataDir}`);
  log(`platform ${process.platform} ${os.release()}, node ${process.version}`);

  // 1. Broker #1, producer (via the lossy proxy), two workers.
  let brokerPort = 0;
  const broker1 = await startBroker(dataDir, "broker#1");
  brokerPort = broker1.port;
  const proxy = await startLossyProxy(() => brokerPort);
  const [producer, w1, w2] = await Promise.all([Actor.start("producer"), Actor.start("w1"), Actor.start("w2")]);
  await producer.call("connect", { port: proxy.port });
  await producer.call("setup", { routes: ROUTES });
  await w1.call("connect", { port: broker1.port });
  await w2.call("connect", { port: broker1.port });
  log(`broker#1 on port ${broker1.port}; topology ${JSON.stringify(ROUTES)}`);

  // 2. First wave of work.
  for (const [appId, key] of [["order-1", "order.created"], ["order-2", "order.created"], ["invoice-1", "invoice.issued"], ["invoice-2", "invoice.issued"]] as const) {
    await publish(producer, proxy, appId, key);
  }
  for (const queue of ["fulfilment", "audit", "fulfilment"]) await ack(w1, need(await claim(w1, queue), `a ${queue} copy to claim`));
  log("w1 completed three copies (ack_confirmed): fan-out is per queue, so order-2's audit copy stays owed");

  // 3. Kill a worker that holds a known delivery; the survivor must get that copy.
  const heldByW2 = need(await claim(w2, "billing"), "a billing copy for w2");
  const heldByW1 = need(await claim(w1, "billing"), "a billing copy for w1");
  log(`w2 holds ${heldByW2.appId} (delivery ${heldByW2.deliveryId.slice(0, 8)}), w1 holds ${heldByW1.appId} (delivery ${heldByW1.deliveryId.slice(0, 8)})`);
  await kill(w1.child);
  interruptions.push({ seq: ++seq, kind: "worker-killed", worker: "w1" });
  log("killed w1 while it held an unacknowledged delivery; w2 now waits for the broker to notice");
  const waitUntil = Date.now() + STEP_MS;
  let reclaimed: DeliveryRecord | undefined;
  while (reclaimed === undefined) {
    const next = await claim(w2, "billing");
    if (next === undefined) {
      if (Date.now() > waitUntil) throw new Error("the broker did not hand w1's copy to w2 within the deadline");
      await delay(25); // polling for the broker's own disconnect detection, bounded above
      continue;
    }
    if (next.messageId !== heldByW1.messageId) throw new Error(`w2 received ${next.appId}, not the killed worker's copy`);
    reclaimed = next;
  }
  if (reclaimed.deliveryId === heldByW1.deliveryId) throw new Error("the reclaimed copy kept the dead worker's delivery ID");
  log(`w2 reclaimed ${reclaimed.appId}: same message ID, new delivery ID (redelivered hint: ${reclaimed.redelivered})`);

  // 4. Second wave, including a publish whose reply is lost after the broker confirmed it.
  for (const [appId, key] of [["order-3", "order.created"], ["order-4", "order.created"], ["invoice-3", "invoice.issued"], [LOST_APP_ID, "invoice.issued"]] as const) {
    await publish(producer, proxy, appId, key);
  }
  const lost = publishes.find((p) => p.appId === LOST_APP_ID)!;
  if (lost.outcome !== "unknown") throw new Error("the lost-reply publish should have ended in an unknown outcome");
  if (!lost.confirmedOnTheWire) throw new Error("the proxy never saw the broker confirm lost-1, so the scenario did not reach its boundary");
  log("lost-1: the broker confirmed it, the proxy swallowed the reply, the SDK reported an unknown outcome");
  proxy.close();
  await kill(producer.child); // its connection is already gone

  // 5. Abruptly terminate the broker with a known mix outstanding.
  log("killing broker#1 with completed, claimed-but-unacknowledged and never-claimed copies outstanding");
  await kill(broker1.child);
  interruptions.push({ seq: ++seq, kind: "broker-killed" });
  await kill(w2.child);
  log("broker#1 exited (SIGKILL); restarting on the same data directory");

  // 6. Restart, reconnect fresh workers, drain every queue.
  epoch = 2;
  const broker2 = await startBroker(dataDir, "broker#2");
  const [w3, w4] = await Promise.all([Actor.start("w3"), Actor.start("w4")]);
  await w3.call("connect", { port: broker2.port });
  await w4.call("connect", { port: broker2.port });
  log(`broker#2 on port ${broker2.port}; draining`);
  const drained = [await drain(w3, "fulfilment"), await drain(w3, "audit"), await drain(w4, "billing")];
  log(`completed after restart: fulfilment ${drained[0]}, audit ${drained[1]}, billing ${drained[2]}`);
  await Promise.all([w3.call("exit"), w4.call("exit")]);
  await kill(broker2.child);

  // 7. Reconcile.
  const { counts, problems } = reconcile({ routes: ROUTES, publishes, deliveries, acks, interruptions });
  const row = (label: string, value: number, note = "") => console.log(`  ${label.padEnd(46, ".")} ${String(value).padStart(3)}  ${note}`);
  console.log("\n== reconciliation (a copy is one message ID on one queue) ==");
  row("confirmed publishes", counts.publishesConfirmed);
  row("confirmed copies (what the broker owes)", counts.confirmedCopies, "fan-out counted per queue");
  row("completed before the broker kill", counts.ackedBeforeBrokerKill, "ack_confirmed observed");
  row("outstanding at the broker kill", counts.outstandingAtBrokerKill);
  row("  of which claimed, not acknowledged", counts.outstandingClaimedAtKill);
  row("  of which never claimed", counts.outstandingNeverClaimedAtKill);
  row("completed after the restart", counts.completedAfterRestart, "ack_confirmed observed");
  row("deliveries (all)", counts.deliveriesTotal, `${counts.deliveriesAfterRestart} after the restart`);
  row("expected redeliveries", counts.expectedRedeliveries, "follow a killed worker or the killed broker");
  console.log("  -- must be zero --");
  row("missing copies (never ack_confirmed)", counts.missingCopies);
  row("delivered after completion", counts.deliveredAfterCompletion);
  row("unexpected deliveries (unintended queue/message)", counts.unexpectedDeliveries);
  row("unexplained duplicate deliveries", counts.unexpectedDuplicates);
  row("payload mismatches", counts.payloadMismatches);
  console.log("  -- kept out of the confirmed totals --");
  row("publishes with unknown outcome", counts.publishesUnknownOutcome, "producer never got an answer");
  row("  found durable after the restart", counts.unknownOutcomeFoundAfterRestart, "correlated by application ID");
  if (problems.length > 0) {
    console.log("\nproblems:");
    for (const problem of problems) console.log(`  - ${problem}`);
    throw new Error(`${problems.length} reconciliation problem(s)`);
  }
  console.log(`\nRESULT: PASS. Every confirmed copy was either completed before the crash or recovered and completed after it; nothing completed came back; nothing went to the wrong queue.`);
} catch (err) {
  failed = true;
  console.error(`\n[verify] FAILED: ${err instanceof Error ? err.message : String(err)}`);
  if (brokerOutput.length > 0) console.error(`[verify] broker output:\n  ${brokerOutput.slice(-20).join("\n  ")}`);
  console.error(`[verify] data directory kept for inspection: ${dataDir}`);
} finally {
  clearTimeout(hardStop);
  killAll();
  await Promise.all([...children].map(exited));
  if (!failed) await rm(dataDir, { recursive: true, force: true });
}
process.exitCode = failed ? 1 : 0;
