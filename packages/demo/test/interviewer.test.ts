// The private InterviewerAI job API against a real durable broker and the real HTTP routes. No timing
// thresholds: waits poll for an observable state, bounded.
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { after, test } from "node:test";
import { ManagementServer } from "@broker/broker/management";
import { createMetrics } from "@broker/broker/metrics";
import { Journal } from "@broker/broker/journal";
import { BrokerObserver } from "@broker/broker/observer";
import { BrokerServer } from "@broker/broker/server";
import { createInterviewerPlugin, readInterviewerConfig } from "../src/interviewer/plugin.ts";
import { createVisitorPlugin } from "../src/visitor/plugin.ts";

const PRODUCER = "p".repeat(40);
const WORKER = "w".repeat(40);

const cleanups: Array<() => Promise<void>> = [];
after(async () => {
  for (const cleanup of cleanups.reverse()) await cleanup();
});

async function start(options: { dir?: string; leaseMs?: number; maxLeases?: number } = {}) {
  const dir = options.dir ?? (await mkdtemp(path.join(os.tmpdir(), "interviewer-test-")));
  const logs: string[] = [];
  const journal = await Journal.open(dir);
  const observer = new BrokerObserver({
    mode: "durable",
    limits: { prefetch: 1, maxOutstandingCopies: 10_000, maxRetainedPayloadBytes: 64 * 1024 * 1024 },
    privateQueues: new Set(["interviewer-ai"]),
  });
  const server = new BrokerServer({ port: 0, journal, observer, limits: { prefetch: 1 } });
  const tcp = await server.listen();
  observer.attach(server);
  const config = { producerToken: PRODUCER, workerToken: WORKER, leaseSeconds: 900, maxLeases: options.maxLeases ?? 16 };
  const management = new ManagementServer({
    observer,
    metrics: createMetrics(observer),
    port: 0,
    log: (m) => logs.push(m),
    plugin: {
      tcp,
      create: async (context) => createInterviewerPlugin(context, config, options.leaseMs === undefined ? {} : { leaseMs: options.leaseMs }),
    },
  });
  const web = await management.listen();
  observer.markReady();
  const base = `http://127.0.0.1:${web.port}`;
  let stopped = false;
  const stop = async () => {
    if (stopped) return;
    stopped = true;
    observer.stop();
    await management.close();
    await server.close();
  };
  cleanups.push(async () => {
    await stop();
    if (options.dir === undefined) await rm(dir, { recursive: true, force: true });
  });

  const call = async (route: string, token: string | null, body?: unknown) => {
    const response = await fetch(`${base}/api/v1${route}`, {
      method: "POST",
      headers: { "Content-Type": "application/json", ...(token === null ? {} : { Authorization: `Bearer ${token}` }) },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    const text = await response.text();
    return { status: response.status, headers: response.headers, body: text === "" ? undefined : (JSON.parse(text) as any) };
  };
  const publish = (jobId: string, type = "interview.plan") => call("/jobs", PRODUCER, { type, interviewId: "iv-1", jobId });
  const claim = () => call("/jobs/claim", WORKER);
  const ack = (receipt: string) => call("/jobs/ack", WORKER, { receipt });
  const claimUntilJob = async () => {
    for (let i = 0; i < 100; i++) {
      const result = await claim();
      if (result.status === 200) return result;
      assert.equal(result.status, 204);
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    assert.fail("the job never became claimable");
  };
  return { base, dir, call, publish, claim, ack, claimUntilJob, logs, stop };
}

test("durable publish, claim and ack; credentials gate each route; nothing private reaches public surfaces", async () => {
  const { base, call, publish, claim, ack, logs } = await start();

  // Authentication and validation come first and change nothing.
  assert.equal((await call("/jobs", null, { type: "interview.plan", interviewId: "iv-1", jobId: "j-0" })).status, 401);
  assert.equal((await call("/jobs", "x".repeat(40), { type: "interview.plan", interviewId: "iv-1", jobId: "j-0" })).status, 403);
  assert.equal((await call("/jobs", WORKER, { type: "interview.plan", interviewId: "iv-1", jobId: "j-0" })).status, 403, "the worker token cannot publish");
  assert.equal((await call("/jobs/claim", PRODUCER)).status, 403, "the producer token cannot claim");
  assert.equal((await call("/jobs/ack", PRODUCER, { receipt: "r".repeat(30) })).status, 403);
  assert.equal((await call("/jobs", PRODUCER, { type: "interview.plan", interviewId: "iv-1", jobId: "j-0", transcript: "SECRET-TRANSCRIPT" })).body.error.code, "unknown_field");
  assert.equal((await call("/jobs", PRODUCER, { type: "interview.score", interviewId: "iv-1", jobId: "j-0" })).body.error.code, "invalid_type");
  assert.equal((await call("/jobs", PRODUCER, { type: "interview.plan", interviewId: "has spaces", jobId: "j-0" })).body.error.code, "invalid_field");
  assert.equal((await claim()).status, 204, "nothing was queued by the rejected requests");

  const published = await publish("job-100", "interview.evaluate");
  assert.equal(published.status, 201);
  assert.equal(published.body.durable, true);
  assert.equal(published.body.status, "queued");

  const claimed = await claim();
  assert.equal(claimed.status, 200);
  assert.deepEqual(
    { ...claimed.body.job, messageId: undefined },
    { type: "interview.evaluate", interviewId: "iv-1", jobId: "job-100", messageId: undefined },
  );
  assert.equal(claimed.body.job.messageId, published.body.messageId, "the message ID is stable");
  assert.equal(claimed.body.redelivered, false);
  assert.ok(Date.parse(claimed.body.leaseExpiresAt) > Date.now());
  assert.equal(typeof claimed.body.receipt, "string");

  // Held, not released: a second worker finds nothing while the lease lives.
  assert.equal((await claim()).status, 204);
  assert.equal((await ack("r".repeat(40))).status, 409, "an unknown receipt acknowledges nothing");

  const acked = await ack(claimed.body.receipt);
  assert.equal(acked.status, 200);
  assert.equal(acked.body.status, "acknowledged");
  assert.equal(acked.body.durable, true);
  assert.equal(acked.body.jobId, "job-100");
  assert.equal((await ack(claimed.body.receipt)).body.status, "already_acknowledged", "a retried ack is harmless");
  assert.equal((await claim()).status, 204, "a completed job is never delivered again");

  // Public surfaces: an allowlisted view of the queue (counts, ages, event kinds, attempts), and no identifier, payload or secret.
  const snapshot = (await (await fetch(`${base}/api/snapshot`)).json()) as any;
  assert.equal(snapshot.totals.publishes, 1);
  assert.equal(snapshot.totals.completedCopies, 1);
  const row = snapshot.queues.find((q: any) => q.name === "interviewer-ai");
  assert.deepEqual(Object.keys(row).sort(), ["completing", "inFlight", "name", "oldestReady", "outstanding", "private", "ready", "workersHoldingDeliveries"]);
  assert.deepEqual([row.private, row.ready, row.inFlight, row.outstanding, row.workersHoldingDeliveries], [true, 0, 0, 0, 0]);
  assert.equal(snapshot.connections.filter((c: any) => c.claims > 0).length, 0, "the claiming connection is not listed");
  const events = ((await (await fetch(`${base}/api/timeline?queue=interviewer-ai`)).json()) as any).events;
  assert.deepEqual(events.map((e: any) => [e.kind, e.attempt]), [["publish", null], ["claim", 1], ["complete", 1]]);
  for (const e of events) assert.deepEqual([e.messageId, e.deliveryId, e.connection, e.queues], [null, null, null, ["interviewer-ai"]]);
  const sse = await fetch(`${base}/api/events`);
  const reader = sse.body!.getReader();
  const decoder = new TextDecoder();
  const frame = decoder.decode((await reader.read()).value) + decoder.decode((await reader.read()).value);
  await reader.cancel();
  const shared = [JSON.stringify(snapshot), frame, await (await fetch(`${base}/api/timeline?limit=1000`)).text(), await (await fetch(`${base}/metrics`)).text(), await (await fetch(`${base}/api/queues`)).text()].join(" ");
  assert.ok(frame.includes('"interviewer-ai"'), "the SSE frame carries the same projected queue");
  for (const secret of [PRODUCER, WORKER, claimed.body.receipt, "SECRET-TRANSCRIPT", "job-100", "iv-1", published.body.messageId]) {
    assert.ok(!shared.includes(secret), `public surfaces must not contain ${secret.slice(0, 12)}`);
  }
  assert.ok(!logs.join("\n").includes(PRODUCER) && !logs.join("\n").includes(WORKER) && !logs.join("\n").includes(claimed.body.receipt), "no secret or receipt in logs");
});

test("lease expiry returns the job to ready; the old receipt cannot acknowledge the newer attempt", async () => {
  const { publish, claimUntilJob, ack, claim, logs } = await start({ leaseMs: 300 });
  const published = await publish("job-200");
  assert.equal(published.status, 201);

  const first = await claimUntilJob();
  assert.equal(first.body.redelivered, false);

  // The first worker never acknowledges. When the lease ends the gateway closes the claiming connection and
  // the broker's own requeue makes the same message claimable again, with a new receipt.
  const second = await claimUntilJob();
  assert.equal(second.body.job.messageId, first.body.job.messageId, "same message");
  assert.equal(second.body.job.jobId, "job-200");
  assert.equal(second.body.redelivered, true);
  assert.notEqual(second.body.receipt, first.body.receipt);

  const stale = await ack(first.body.receipt);
  assert.equal(stale.status, 409);
  assert.equal(stale.body.error.code, "stale_receipt");
  assert.equal((await claim()).status, 204, "the stale ack changed nothing: the newer attempt is still held");

  assert.equal((await ack(second.body.receipt)).status, 200, "the current receipt completes the job");
  assert.ok(logs.some((l) => l.includes("job-200") && l.includes("expired")));
});

test("outstanding leases are bounded", async () => {
  const { publish, claim, ack } = await start({ maxLeases: 1 });
  await publish("job-300");
  await publish("job-301");
  const first = await claim();
  assert.equal(first.status, 200);
  const blocked = await claim();
  assert.equal(blocked.status, 429);
  assert.equal(blocked.body.error.code, "too_many_leases");
  assert.ok(blocked.headers.get("retry-after"));
  assert.equal((await ack(first.body.receipt)).status, 200);
  const next = await claim();
  assert.equal(next.status, 200, "a freed lease lets the next job through");
  assert.equal(next.body.job.jobId, "job-301");
});

test("after a broker restart an unfinished job is claimable again and the old receipt is dead", async () => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "interviewer-restart-"));
  cleanups.push(() => rm(dir, { recursive: true, force: true }));
  const before = await start({ dir });
  await before.publish("job-400");
  const held = await before.claim();
  assert.equal(held.status, 200);
  await before.stop(); // the lease, its connection and its receipt all end with the process

  const after = await start({ dir });
  const again = await after.claimUntilJob();
  assert.equal(again.body.job.jobId, "job-400");
  assert.equal(again.body.job.messageId, held.body.job.messageId);
  assert.equal((await after.ack(held.body.receipt)).status, 409, "a receipt from before the restart acknowledges nothing");
  assert.equal((await after.ack(again.body.receipt)).status, 200);
});

test("the integration is off unless both credentials are configured, and never echoes them", () => {
  const logs: string[] = [];
  assert.equal(readInterviewerConfig({}, (m) => logs.push(m)), undefined);
  assert.equal(readInterviewerConfig({ INTERVIEWER_PRODUCER_TOKEN: PRODUCER }, (m) => logs.push(m)), undefined);
  assert.equal(readInterviewerConfig({ INTERVIEWER_PRODUCER_TOKEN: "short", INTERVIEWER_WORKER_TOKEN: WORKER }, (m) => logs.push(m)), undefined);
  assert.equal(readInterviewerConfig({ INTERVIEWER_PRODUCER_TOKEN: PRODUCER, INTERVIEWER_WORKER_TOKEN: PRODUCER }, (m) => logs.push(m)), undefined);
  assert.ok(!logs.join("\n").includes(PRODUCER));
  const config = readInterviewerConfig({ INTERVIEWER_PRODUCER_TOKEN: PRODUCER, INTERVIEWER_WORKER_TOKEN: WORKER, INTERVIEWER_LEASE_SECONDS: "1800" }, () => {});
  assert.equal(config?.leaseSeconds, 1800);
  assert.throws(() => readInterviewerConfig({ INTERVIEWER_PRODUCER_TOKEN: PRODUCER, INTERVIEWER_WORKER_TOKEN: WORKER, INTERVIEWER_LEASE_SECONDS: "1" }, () => {}));
});

test("the public visitor plugin is untouched when the integration is off", async () => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "interviewer-off-"));
  const journal = await Journal.open(dir);
  const observer = new BrokerObserver({ mode: "durable", limits: { prefetch: 1, maxOutstandingCopies: 10_000, maxRetainedPayloadBytes: 1 << 26 } });
  const server = new BrokerServer({ port: 0, journal, observer, limits: { prefetch: 1 } });
  const tcp = await server.listen();
  observer.attach(server);
  const management = new ManagementServer({ observer, metrics: createMetrics(observer), port: 0, plugin: { tcp, create: async (context) => createVisitorPlugin(context, { lanes: 1 }) } });
  const web = await management.listen();
  observer.markReady();
  cleanups.push(async () => {
    observer.stop();
    await management.close();
    await server.close();
    await rm(dir, { recursive: true, force: true });
  });
  const response = await fetch(`http://127.0.0.1:${web.port}/api/v1/jobs/claim`, { method: "POST", headers: { Authorization: `Bearer ${WORKER}` } });
  assert.equal(response.status, 404, "no such route when disabled");
  assert.equal((await fetch(`http://127.0.0.1:${web.port}/visit/limits`)).status, 200);
});
