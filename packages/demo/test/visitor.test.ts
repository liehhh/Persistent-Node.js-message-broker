// The visitor walkthrough's guarantees, against a real durable broker and the real HTTP routes:
// one visitor cannot touch another's run, payloads stay out of shared surfaces, limits hold, and an
// abandoned run frees its lane. No timing thresholds: waits are for events (state changes), bounded.
import assert from "node:assert/strict";
import { copyFile, mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { after, test } from "node:test";
import { BrokerClient } from "@broker/sdk";
import { ManagementServer } from "@broker/broker/management";
import { createMetrics } from "@broker/broker/metrics";
import { Journal } from "@broker/broker/journal";
import { BrokerObserver } from "@broker/broker/observer";
import { BrokerServer } from "@broker/broker/server";
import type { TimelineResponse } from "@broker/broker/model";
import { createVisitorPlugin } from "../src/visitor/plugin.ts";

const cleanups: Array<() => Promise<void>> = [];
after(async () => {
  for (const cleanup of cleanups.reverse()) await cleanup();
});

async function start(options: { lanes?: number; idleMs?: number; dir?: string } = {}) {
  const dir = options.dir ?? (await mkdtemp(path.join(os.tmpdir(), "visitor-test-")));
  const journal = await Journal.open(dir);
  const observer = new BrokerObserver({ mode: "durable", limits: { prefetch: 1, maxOutstandingCopies: 10_000, maxRetainedPayloadBytes: 64 * 1024 * 1024 } });
  const server = new BrokerServer({ port: 0, journal, observer, limits: { prefetch: 1 } });
  const tcp = await server.listen();
  observer.attach(server);
  const management = new ManagementServer({
    observer,
    metrics: createMetrics(observer),
    port: 0,
    plugin: { tcp, create: async (context) => createVisitorPlugin(context, { lanes: options.lanes ?? 4, ...(options.idleMs === undefined ? {} : { idleMs: options.idleMs }) }) },
  });
  const web = await management.listen();
  observer.markReady();
  const base = `http://127.0.0.1:${web.port}`;
  cleanups.push(async () => {
    observer.stop();
    await management.close();
    await server.close();
    await rm(dir, { recursive: true, force: true });
  });

  const call = async (method: string, route: string, token?: string, body?: unknown, origin: string | null = base) => {
    const response = await fetch(`${base}${route}`, {
      method,
      headers: { ...(body !== undefined || method === "POST" ? { "Content-Type": "application/json" } : {}), ...(token ? { "X-Run-Token": token } : {}), ...(origin ? { Origin: origin } : {}) },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    return { status: response.status, body: (await response.json()) as any };
  };
  const startRun = async () => {
    const created = await call("POST", "/visit/runs");
    assert.equal(created.status, 201);
    return created.body.token as string;
  };
  return { base, call, startRun, observer, dir, tcp };
}

test("two visitors are isolated; a disconnect requeues the same message to the survivor, whose durable ack completes it", async () => {
  const { base, call, startRun } = await start();
  const alice = await startRun();
  const bob = await startRun();

  const secretA = JSON.stringify({ note: "alice-private-payload-1" });
  const secretB = JSON.stringify({ note: "bob-private-payload-2" });
  const a = await call("POST", "/visit/runs/current/send", alice, { payload: secretA });
  const b = await call("POST", "/visit/runs/current/send", bob, { payload: secretB });
  assert.equal(a.body.state, "held");
  assert.equal(b.body.state, "held");
  assert.notEqual(a.body.messageId, b.body.messageId);
  assert.notEqual(a.body.queue, b.body.queue, "each run has its own lane");

  // Alice's worker disappears.
  const after = await call("POST", "/visit/runs/current/disconnect", alice);
  assert.equal(after.body.state, "completed");
  assert.equal(after.body.acknowledged, true);
  assert.equal(after.body.messageId, a.body.messageId, "same message ID");
  assert.equal(after.body.deliveries.length, 2);
  assert.notEqual(after.body.deliveries[0].deliveryId, after.body.deliveries[1].deliveryId, "new delivery ID");
  assert.deepEqual(after.body.deliveries.map((d: any) => d.worker), ["A", "B"]);
  assert.deepEqual(after.body.result.echo, { note: "alice-private-payload-1" });
  assert.equal(after.body.result.handledBy, "worker B");

  // Bob's job was not touched: still held by his worker, which can still finish it with his own payload.
  assert.equal((await call("GET", "/visit/runs/current", bob)).body.state, "held");
  const done = await call("POST", "/visit/runs/current/finish", bob);
  assert.equal(done.body.state, "completed");
  assert.deepEqual(done.body.result.echo, { note: "bob-private-payload-2" });
  assert.equal(done.body.deliveries.length, 1, "no redelivery for bob");

  // Tokens are the only way in: a wrong token or another visitor's finish never reaches a run.
  assert.equal((await call("GET", "/visit/runs/current", "not-a-token")).status, 404);
  const carol = await startRun();
  assert.equal((await call("POST", "/visit/runs/current/finish", carol)).status, 409, "carol has nothing to finish");
  // Cross-site requests are refused outright.
  assert.equal((await call("POST", "/visit/runs/current/finish", bob, undefined, "https://evil.example")).status, 403);
  assert.equal((await call("POST", "/visit/runs", undefined, undefined, null)).status, 403);

  // The shared surfaces carry ids and event kinds, never payloads.
  const timeline = (await (await fetch(`${base}/api/timeline?messageId=${a.body.messageId}`)).json()) as TimelineResponse;
  assert.deepEqual(timeline.events.map((e) => e.kind), ["publish", "claim", "requeue", "claim", "complete"]);
  const shared = [JSON.stringify(timeline), await (await fetch(`${base}/metrics`)).text(), await (await fetch(`${base}/api/snapshot`)).text(), await (await fetch(`${base}/api/timeline`)).text()].join("\n");
  assert.ok(!shared.includes("alice-private") && !shared.includes("bob-private"), "no visitor payload in metrics, snapshots or the activity feed");
});

test("payload size, JSON validity and simultaneous runs are bounded, and a finished run frees its lane", async () => {
  const { call, startRun } = await start({ lanes: 2 });
  const one = await startRun();
  const two = await startRun();
  const busy = await call("POST", "/visit/runs");
  assert.equal(busy.status, 409);
  assert.ok(busy.body.retryAfterSeconds > 0);

  assert.equal((await call("POST", "/visit/runs/current/send", one, { payload: "{not json" })).status, 400);
  assert.equal((await call("POST", "/visit/runs/current/send", one, { payload: JSON.stringify({ big: "x".repeat(4000) }) })).status, 413);
  assert.equal((await call("POST", "/visit/runs/current/send", one, { payload: 5 })).status, 400);
  // A refused payload is a definite no: the run is still usable.
  assert.equal((await call("POST", "/visit/runs/current/send", one, { payload: '{"ok":true}' })).body.state, "held");
  assert.equal((await call("POST", "/visit/runs/current/send", one, { payload: '{"again":true}' })).status, 409, "one message per run");

  assert.equal((await call("POST", "/visit/runs/current/finish", one)).body.state, "completed");
  const reused = await call("POST", "/visit/runs");
  assert.equal(reused.status, 201, "the lane was freed");
  await call("DELETE", "/visit/runs/current", reused.body.token);
  await call("DELETE", "/visit/runs/current", two);
});

test("an idle run is ended, its held message is cleared, and its lane is clean for the next visitor", async () => {
  const { call, startRun, observer } = await start({ lanes: 1, idleMs: 400 });
  const token = await startRun();
  const sent = await call("POST", "/visit/runs/current/send", token, { payload: '{"abandoned":true}' });
  assert.equal(sent.body.state, "held");

  const deadline = Date.now() + 10_000;
  let view = (await call("GET", "/visit/runs/current", token)).body;
  while (view.state === "held" && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 50));
    view = (await call("GET", "/visit/runs/current", token)).body;
  }
  assert.equal(view.state, "expired");
  assert.match(view.error, /idle/);

  // The single lane is free again and holds nothing left over from the abandoned run.
  let next = await call("POST", "/visit/runs");
  for (let i = 0; next.status === 409 && i < 100; i++) {
    await new Promise((resolve) => setTimeout(resolve, 50));
    next = await call("POST", "/visit/runs");
  }
  assert.equal(next.status, 201);
  const snapshot = observer.snapshot();
  assert.equal(snapshot.gauges.outstandingCopies, 0, "the abandoned copy was acknowledged away, not left behind");
});

test("after a restart with a held job: a new visitor gets only their own job, and the dead run's copy gets an explicit unrun outcome", async () => {
  const before = await start({ lanes: 1 });
  const visitorA = await before.startRun();
  const sentA = await before.call("POST", "/visit/runs/current/send", visitorA, { payload: JSON.stringify({ marker: "MARKER-ALPHA-A" }) });
  assert.equal(sentA.body.state, "held", "worker A holds the delivery");

  // A crash leaves exactly the synced journal. Recover from a copy of it (not the live lock), as a restart would.
  const crashDir = await mkdtemp(path.join(os.tmpdir(), "visitor-crash-"));
  cleanups.push(() => rm(crashDir, { recursive: true, force: true }));
  await copyFile(path.join(before.dir, "journal.log"), path.join(crashDir, "journal.log"));

  const after = await start({ lanes: 1, dir: crashDir });
  assert.equal(after.observer.snapshot().gauges.readyCopies, 1, "A's copy was recovered as ready, not lost");
  assert.equal((await after.call("GET", "/visit/runs/current", visitorA)).status, 404, "A's old token means nothing after the restart");

  const visitorB = await after.startRun(); // the single lane is free: A's recovered copy does not block it
  const sentB = await after.call("POST", "/visit/runs/current/send", visitorB, { payload: JSON.stringify({ marker: "MARKER-BRAVO-B" }) });
  assert.equal(sentB.body.state, "held");
  assert.notEqual(sentB.body.messageId, sentA.body.messageId, "B was not handed A's message");
  assert.equal(sentB.body.deliveries.length, 1);
  assert.equal((await after.call("POST", "/visit/runs/current/finish", visitorA)).status, 404, "A's token cannot control B's run");

  const done = await after.call("POST", "/visit/runs/current/finish", visitorB);
  assert.deepEqual(done.body.result.echo, { marker: "MARKER-BRAVO-B" }, "B receives only B's result");
  assert.equal(done.body.deliveries.length, 1);

  // A's copy: found without an owner, acknowledged without running the handler, counted, and nothing else touched.
  const traceA = (await (await fetch(`${after.base}/api/timeline?messageId=${sentA.body.messageId}`)).json()) as TimelineResponse;
  assert.deepEqual(traceA.events.map((e) => e.kind), ["claim", "complete"], "one reaper claim and its acknowledgement; the handler never ran");
  assert.equal((await (await fetch(`${after.base}/visit/limits`)).json()).abandonedJobs, 1);
  assert.equal(after.observer.snapshot().gauges.outstandingCopies, 0);
  const shared = [await (await fetch(`${after.base}/api/snapshot`)).text(), await (await fetch(`${after.base}/api/timeline?limit=1000`)).text(), await (await fetch(`${after.base}/metrics`)).text(), JSON.stringify(done.body)].join(" ");
  assert.ok(!shared.includes("MARKER-ALPHA-A"), "A's payload is nowhere B or the public surfaces can see");
  assert.ok(!(await (await fetch(`${after.base}/api/timeline?limit=1000`)).text()).includes("MARKER-BRAVO-B"));
});

test("a lane holding something that is not demo work is quarantined, not purged and not handed to a visitor", async () => {
  const { call, tcp, observer, base } = await start({ lanes: 1 });
  const operator = await BrokerClient.connect(tcp);
  cleanups.push(() => operator.close());
  await operator.declareQueue("demo.echo.lane1");
  await operator.bind({ queue: "demo.echo.lane1", routingKey: "demo.echo.lane1" });
  assert.equal((await operator.publish({ routingKey: "demo.echo.lane1", payload: new TextEncoder().encode('{"not":"a demo job"}') })).kind, "confirmed");

  const refused = await call("POST", "/visit/runs");
  assert.equal(refused.status, 503);
  assert.match(refused.body.error, /not demo work/);
  const lane = () => observer.snapshot().queues.find((q) => q.name === "demo.echo.lane1");
  for (let i = 0; i < 100 && lane()?.ready !== 1; i++) await new Promise((resolve) => setTimeout(resolve, 20)); // the inspector's close returns the copy to ready
  assert.deepEqual([lane()?.ready, lane()?.outstanding], [1, 1], "the foreign message is still there, ready, untouched");
  assert.equal((await (await fetch(`${base}/visit/limits`)).json()).abandonedJobs, 0, "nothing was acknowledged away");
});
