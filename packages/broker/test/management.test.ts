// Management layer: the observation model must agree with the broker's authoritative state, a durable
// completion must be counted exactly once, and a stuck dashboard viewer must never hold the broker back.
// Nothing sleeps: a held sync stands in for a slow disk and the SSE broadcast is driven directly.
import assert from "node:assert/strict";
import { once } from "node:events";
import http from "node:http";
import net from "node:net";
import { test } from "node:test";
import { after } from "node:test";
import { BrokerCore } from "../src/core.ts";
import { ManagementServer } from "../src/management/http.ts";
import { createMetrics } from "../src/management/metrics.ts";
import type { Snapshot, TimelineResponse } from "../src/management/model.ts";
import { BrokerObserver } from "../src/management/observer.ts";
import { BrokerServer } from "../src/server.ts";
import { BrokerClient } from "@broker/sdk";
import { connectionsDownTo, controllableFile, openJournal } from "./support.ts";

const bytes = (value: string) => new TextEncoder().encode(value);
const cleanups: Array<() => Promise<void>> = [];
after(async () => {
  for (const cleanup of cleanups.reverse()) await cleanup();
});

async function setup(queues: string[]) {
  const gate = controllableFile();
  const { journal } = await openJournal({ wrapFile: gate.wrapFile });
  const observer = new BrokerObserver({
    mode: "durable",
    limits: { prefetch: 100, maxOutstandingCopies: 10_000, maxRetainedPayloadBytes: 64 * 1024 * 1024 },
  });
  const server = new BrokerServer({ port: 0, limits: { prefetch: 100 }, journal, observer });
  const address = await server.listen();
  observer.attach(server);
  const management = new ManagementServer({ observer, metrics: createMetrics(observer), port: 0 });
  const web = await management.listen();
  observer.markReady();
  cleanups.push(async () => {
    observer.stop();
    await management.close();
    await server.close();
  });
  const client = async () => {
    const c = await BrokerClient.connect({ port: address.port });
    cleanups.push(() => c.close());
    return c;
  };
  const admin = await client();
  for (const queue of queues) {
    await admin.declareQueue(queue);
    await admin.bind({ queue, routingKey: "k" });
  }
  const get = async <T>(path: string): Promise<T> => (await fetch(`http://127.0.0.1:${web.port}${path}`)).json() as Promise<T>;
  const metricsText = async () => (await fetch(`http://127.0.0.1:${web.port}/metrics`)).text();
  return { gate, server, observer, management, web, client, admin, get, metricsText };
}

const metric = (text: string, name: string) => Number(new RegExp(`^${name} (\\S+)$`, "m").exec(text)?.[1]);

test("a completion is Completing (not ready, not complete) while its sync is held, then counted exactly once everywhere", async () => {
  const { gate, observer, client, admin, get, metricsText } = await setup(["q"]);
  const worker = await client();
  assert.equal((await admin.publish({ routingKey: "k", payload: bytes("x") })).kind, "confirmed");
  const held = await worker.claim({ queue: "q" });
  assert.ok(held.kind === "delivery");

  const hold = gate.holdNextSync();
  const ack = worker.acknowledge({ queue: "q", deliveryId: held.deliveryId });
  await hold.reached;
  const duringSync = await get<{ queues: Snapshot["queues"] }>("/api/queues");
  assert.deepEqual(
    duringSync.queues.map((q) => [q.ready, q.inFlight, q.completing, q.outstanding, q.workersHoldingDeliveries]),
    [[0, 0, 1, 1, 1]],
    "outstanding, not ready, not yet complete",
  );
  assert.equal(observer.snapshot().totals.completedCopies, 0);
  assert.equal(metric(await metricsText(), "broker_copies_completed_total"), 0);

  hold.release();
  assert.deepEqual(await ack, { kind: "ack_confirmed" });
  assert.deepEqual(await worker.acknowledge({ queue: "q", deliveryId: held.deliveryId }), { kind: "stale" });

  const after = await get<Snapshot>("/api/snapshot");
  assert.equal(after.totals.completedCopies, 1, "one completion despite a repeated acknowledgement");
  assert.equal(after.totals.publishes, 1);
  assert.deepEqual(after.queues.map((q) => q.outstanding), [0]);
  const text = await metricsText();
  assert.equal(metric(text, "broker_copies_completed_total"), 1, "metrics agree with the API");
  assert.equal(metric(text, "broker_queue_copies_outstanding"), 0);
  assert.equal(metric(text, "broker_publish_confirm_duration_seconds_count"), 1);
});

test("one message followed across two workers: attempts in order, a fresh delivery ID, and an observed redelivery", async () => {
  const { server, client, admin, get, observer } = await setup(["q"]);
  const first = await client();
  const second = await client();
  const published = await admin.publish({ routingKey: "k", payload: bytes("job") });
  assert.ok(published.kind === "confirmed");
  const a = await first.claim({ queue: "q" });
  assert.ok(a.kind === "delivery");

  await first.close();
  await connectionsDownTo(server, 2);
  const b = await second.claim({ queue: "q" });
  assert.ok(b.kind === "delivery" && b.redelivered && b.messageId === a.messageId && b.deliveryId !== a.deliveryId);
  assert.deepEqual(await second.acknowledge({ queue: "q", deliveryId: b.deliveryId }), { kind: "ack_confirmed" });

  const trace = await get<TimelineResponse>(`/api/timeline?messageId=${published.messageId}`);
  assert.deepEqual(
    trace.events.map((e) => [e.kind, e.attempt, e.redelivered, e.deliveryId === null ? null : e.deliveryId === a.deliveryId ? "d1" : "d2"]),
    [["publish", null, null, null], ["claim", 1, false, "d1"], ["requeue", null, null, "d1"], ["claim", 2, true, "d2"], ["complete", null, null, "d2"]],
  );
  const claims = trace.events.filter((e) => e.kind === "claim");
  assert.notEqual(claims[0]!.connection, claims[1]!.connection, "two different connections");
  assert.ok(trace.events.every((e) => !("payload" in e)), "no payload in the timeline");
  assert.equal(trace.scope, "process");
  assert.equal(observer.snapshot().totals.redeliveries, 1);
  const other = await get<TimelineResponse>("/api/timeline?messageId=nope");
  assert.deepEqual(other.events, []);
});

test("the timeline is bounded by count and says where its history begins", () => {
  const observer = new BrokerObserver({ mode: "memory", limits: { prefetch: 1, maxOutstandingCopies: 1, maxRetainedPayloadBytes: 1 }, maxEvents: 3 });
  for (let i = 0; i < 5; i++) observer.published({ messageId: `m${i}`, queues: ["q"] });
  const { events, timeline } = observer.timeline();
  assert.deepEqual(events.map((e) => e.messageId), ["m2", "m3", "m4"]);
  assert.deepEqual([timeline.retainedEvents, timeline.discardedEvents, timeline.latestSeq, timeline.maxEvents], [3, 2, 5, 3]);
});

test("a stuck SSE viewer is dropped without affecting broker progress or other viewers", async () => {
  const { management, web, client, admin, observer } = await setup(Array.from({ length: 150 }, (_, i) => `queue-with-a-longish-name-${i}`));

  // A viewer that sends its request and then never reads.
  const stuck = net.connect({ host: "127.0.0.1", port: web.port });
  await once(stuck, "connect");
  stuck.write(`GET /api/events HTTP/1.1\r\nHost: 127.0.0.1:${web.port}\r\nAccept: text/event-stream\r\n\r\n`);
  stuck.pause();
  // A healthy viewer.
  let healthyFrames = 0;
  const healthy = http.get({ host: "127.0.0.1", port: web.port, path: "/api/events" });
  healthy.on("response", (res) => res.on("data", (chunk: Buffer) => (healthyFrames += chunk.toString().split("event: snapshot").length - 1)));
  while (management.sseClientCount < 2) await new Promise((resolve) => setImmediate(resolve));

  let rounds = 0;
  while (management.sseClientCount > 1) {
    assert.ok(++rounds < 20_000, "the stuck viewer was never dropped");
    observer.publishRejected("copy_budget"); // changes state so each broadcast really sends
    management.broadcast();
    await new Promise((resolve) => setImmediate(resolve)); // a real tick is a second apart: let a healthy viewer drain
  }
  assert.equal(management.sseClientCount, 1, "only the stuck viewer was dropped");

  // The broker kept working throughout.
  const worker = await client();
  assert.equal((await admin.publish({ routingKey: "k", payload: bytes("still works") })).kind, "confirmed");
  const got = await worker.claim({ queue: "queue-with-a-longish-name-0" });
  assert.ok(got.kind === "delivery");
  assert.deepEqual(await worker.acknowledge({ queue: "queue-with-a-longish-name-0", deliveryId: got.deliveryId }), { kind: "ack_confirmed" });
  assert.ok(healthyFrames > 0, "the healthy viewer kept receiving snapshots");
  stuck.destroy();
  healthy.destroy();
});

test("core.inspect reports unknown age for copies restored from the journal and a known age for live ones", async () => {
  const core = new BrokerCore();
  core.declareQueue("q");
  core.bind({ queue: "q", routingKey: "k" });
  assert.equal(core.inspect().queues[0]!.oldestReadyVisibleAt, null);
  core.publish({ routingKey: "k", payload: bytes("a") });
  assert.equal(typeof core.inspect().queues[0]!.oldestReadyVisibleAt, "number");

  const restored = new BrokerCore();
  restored.restore({ queues: ["q"], bindings: [{ queue: "q", routingKey: "k" }], messages: [{ id: "m1", payload: bytes("a"), owed: ["q"] }] } as never);
  assert.equal(restored.inspect().queues[0]!.oldestReadyVisibleAt, undefined, "no timestamps survive a restart");
  assert.equal(restored.inspect().queues[0]!.ready, 1);
});
