import assert from "node:assert/strict";
import { test } from "node:test";
import { BrokerCore, UnknownQueueError, type BrokerCoreOptions, type ClaimResult } from "../src/core.ts";
import { Fifo } from "../src/fifo.ts";

const bytes = (text: string) => new TextEncoder().encode(text);
const text = (data: Uint8Array) => new TextDecoder().decode(data);

/** A core where consumers may hold many deliveries, for tests that are not about credit. */
function newCore(...queues: string[]): BrokerCore {
  return coreWith({ prefetch: 1000 }, ...queues);
}

function coreWith(options: BrokerCoreOptions, ...queues: string[]): BrokerCore {
  const core = new BrokerCore(options);
  for (const queue of queues) core.declareQueue(queue);
  return core;
}

function claimDelivery(core: BrokerCore, queue: string, consumer: string) {
  const result = core.claim({ queue, consumer });
  assert.equal(result.kind, "delivery", `expected a delivery from ${queue}`);
  return result as Extract<ClaimResult, { kind: "delivery" }>;
}

test("one message to queues A and B: independent copies, owners and acknowledgements", () => {
  const core = newCore("A", "B");
  core.bind({ queue: "A", routingKey: "report.requested" });
  core.bind({ queue: "B", routingKey: "report.requested" });

  const published = core.publish({ routingKey: "report.requested", payload: bytes("job") });
  assert.equal(published.kind, "enqueued");
  assert.deepEqual(published.kind === "enqueued" && published.queues, ["A", "B"]);

  const onA = claimDelivery(core, "A", "worker-1");
  assert.deepEqual(core.claim({ queue: "A", consumer: "worker-2" }), { kind: "empty" });

  const onB = claimDelivery(core, "B", "worker-2");
  assert.equal(onB.messageId, onA.messageId);
  assert.equal(published.kind === "enqueued" && published.messageId, onA.messageId);
  assert.notEqual(onB.deliveryId, onA.deliveryId);

  // Worker 2 cannot acknowledge worker 1's delivery; it stays outstanding.
  const wrongOwner = { queue: "A", consumer: "worker-2", deliveryId: onA.deliveryId };
  assert.deepEqual(core.acknowledge(wrongOwner), { kind: "stale" });

  // Worker 1 acknowledges A. That works only because the earlier attempt left it outstanding.
  const ackA = { queue: "A", consumer: "worker-1", deliveryId: onA.deliveryId };
  assert.deepEqual(core.acknowledge(ackA), { kind: "accepted" });

  // A repeated acknowledgement for A has no effect, and B is still acknowledgeable.
  assert.deepEqual(core.acknowledge(ackA), { kind: "stale" });
  const ackB = { queue: "B", consumer: "worker-2", deliveryId: onB.deliveryId };
  assert.deepEqual(core.acknowledge(ackB), { kind: "accepted" });
  assert.deepEqual(core.acknowledge(ackB), { kind: "stale" });
});

test("unroutable publish enqueues nothing", () => {
  const core = newCore("A");
  core.bind({ queue: "A", routingKey: "known" });

  assert.deepEqual(core.publish({ routingKey: "unknown", payload: bytes("x") }), { kind: "unroutable" });
  assert.deepEqual(core.claim({ queue: "A", consumer: "w" }), { kind: "empty" });

  // Declared but unbound queues receive nothing either.
  const bare = newCore("Q");
  assert.deepEqual(bare.publish({ routingKey: "known", payload: bytes("x") }), { kind: "unroutable" });
});

test("repeating a declaration or binding is safe and yields one copy", () => {
  const core = newCore("A");
  core.declareQueue("A");
  core.bind({ queue: "A", routingKey: "k" });
  core.bind({ queue: "A", routingKey: "k" });

  const published = core.publish({ routingKey: "k", payload: bytes("once") });
  assert.deepEqual(published.kind === "enqueued" && published.queues, ["A"]);

  claimDelivery(core, "A", "w");
  assert.deepEqual(core.claim({ queue: "A", consumer: "w" }), { kind: "empty" });
});

test("redeclaring a queue keeps its ready messages", () => {
  const core = newCore("A");
  core.bind({ queue: "A", routingKey: "k" });
  core.publish({ routingKey: "k", payload: bytes("kept") });

  core.declareQueue("A");
  assert.equal(text(claimDelivery(core, "A", "w").payload), "kept");
});

test("a binding added after publication does not receive the earlier message", () => {
  const core = newCore("A", "B");
  core.bind({ queue: "A", routingKey: "k" });
  core.publish({ routingKey: "k", payload: bytes("early") });

  core.bind({ queue: "B", routingKey: "k" });
  assert.deepEqual(core.claim({ queue: "B", consumer: "w" }), { kind: "empty" });

  core.publish({ routingKey: "k", payload: bytes("late") });
  assert.equal(text(claimDelivery(core, "B", "w").payload), "late");
  assert.equal(text(claimDelivery(core, "A", "w").payload), "early");
  assert.equal(text(claimDelivery(core, "A", "w").payload), "late");
});

test("first deliveries within a queue are FIFO, and competing consumers never share a copy", () => {
  const core = newCore("A");
  core.bind({ queue: "A", routingKey: "k" });
  for (const body of ["one", "two", "three"]) core.publish({ routingKey: "k", payload: bytes(body) });

  const first = claimDelivery(core, "A", "w1");
  const second = claimDelivery(core, "A", "w2");
  const third = claimDelivery(core, "A", "w1");

  assert.deepEqual([first, second, third].map((d) => text(d.payload)), ["one", "two", "three"]);
  assert.equal(new Set([first, second, third].map((d) => d.messageId)).size, 3);
  assert.equal(new Set([first, second, third].map((d) => d.deliveryId)).size, 3);
  assert.deepEqual(core.claim({ queue: "A", consumer: "w2" }), { kind: "empty" });
});

test("identical publishes are separate messages with separate IDs", () => {
  const core = newCore("A");
  core.bind({ queue: "A", routingKey: "k" });

  const one = core.publish({ routingKey: "k", payload: bytes("same") });
  const two = core.publish({ routingKey: "k", payload: bytes("same") });
  assert.ok(one.kind === "enqueued" && two.kind === "enqueued");
  assert.notEqual(one.messageId, two.messageId);

  const d1 = claimDelivery(core, "A", "w");
  const d2 = claimDelivery(core, "A", "w");
  assert.deepEqual([d1.messageId, d2.messageId], [one.messageId, two.messageId]);
  assert.equal(text(d1.payload), text(d2.payload));
});

test("payloads are isolated from callers and between queues", () => {
  const core = newCore("A", "B");
  core.bind({ queue: "A", routingKey: "k" });
  core.bind({ queue: "B", routingKey: "k" });

  const input = bytes("original");
  core.publish({ routingKey: "k", payload: input });
  input.fill(0); // caller reuses its buffer after publishing

  const onA = claimDelivery(core, "A", "w1");
  assert.equal(text(onA.payload), "original");
  onA.payload.fill(0); // consumer scribbles over its copy

  assert.equal(text(claimDelivery(core, "B", "w2").payload), "original");
});

test("a view into a larger buffer is copied by its own bytes only", () => {
  const core = newCore("A");
  core.bind({ queue: "A", routingKey: "k" });
  const backing = bytes("xxhelloxx");

  core.publish({ routingKey: "k", payload: backing.subarray(2, 7) });
  backing.fill(0);

  assert.equal(text(claimDelivery(core, "A", "w").payload), "hello");
});

test("acknowledgements are checked against queue, owner and delivery ID", () => {
  const core = newCore("A", "B");
  core.bind({ queue: "A", routingKey: "k" });
  core.bind({ queue: "B", routingKey: "k" });
  core.publish({ routingKey: "k", payload: bytes("m") });
  const onA = claimDelivery(core, "A", "w1");
  const onB = claimDelivery(core, "B", "w1");

  const unknown = { queue: "A", consumer: "w1", deliveryId: "no-such-delivery" };
  const wrongQueue = { queue: "B", consumer: "w1", deliveryId: onA.deliveryId };
  assert.deepEqual(core.acknowledge(unknown), { kind: "stale" });
  assert.deepEqual(core.acknowledge(wrongQueue), { kind: "stale" });

  // None of those attempts completed anything: both real deliveries still acknowledge once.
  assert.deepEqual(core.acknowledge({ queue: "A", consumer: "w1", deliveryId: onA.deliveryId }), { kind: "accepted" });
  assert.deepEqual(core.acknowledge({ queue: "B", consumer: "w1", deliveryId: onB.deliveryId }), { kind: "accepted" });
});

test("an acknowledged copy is never delivered again", () => {
  const core = newCore("A");
  core.bind({ queue: "A", routingKey: "k" });
  core.publish({ routingKey: "k", payload: bytes("m") });

  const delivery = claimDelivery(core, "A", "w");
  core.acknowledge({ queue: "A", consumer: "w", deliveryId: delivery.deliveryId });

  assert.deepEqual(core.claim({ queue: "A", consumer: "w" }), { kind: "empty" });
});

test("undeclared queues and invalid input are rejected loudly", () => {
  const core = newCore("A");
  assert.throws(() => core.bind({ queue: "missing", routingKey: "k" }), UnknownQueueError);
  assert.throws(() => core.claim({ queue: "missing", consumer: "w" }), UnknownQueueError);
  assert.throws(() => core.declareQueue(""), TypeError);
  assert.throws(() => core.claim({ queue: "A", consumer: "" }), TypeError);
  assert.throws(() => core.publish({ routingKey: "k", payload: "text" as unknown as Uint8Array }), TypeError);
});

test("Fifo keeps order across compaction and interleaved use", () => {
  const fifo = new Fifo<{ n: number }>();
  let nextIn = 0;
  let nextOut = 0;

  for (let round = 0; round < 50; round++) {
    for (let i = 0; i < 300; i++) fifo.push({ n: nextIn++ });
    for (let i = 0; i < 200; i++) assert.equal(fifo.shift()?.n, nextOut++);
  }
  assert.equal(fifo.size, nextIn - nextOut);
  while (fifo.size > 0) assert.equal(fifo.shift()?.n, nextOut++);

  assert.equal(nextOut, nextIn);
  assert.equal(fifo.shift(), undefined);
});
