// Flow-control tests for BrokerCore: consumer credit, requeue on disconnect, admission budgets.
// They drive only the public API.
import assert from "node:assert/strict";
import { test } from "node:test";
import { BrokerCore, type BrokerCoreOptions, type ClaimResult } from "../src/core.ts";

const bytes = (text: string) => new TextEncoder().encode(text);
const text = (data: Uint8Array) => new TextDecoder().decode(data);

function coreWith(options: BrokerCoreOptions, ...queues: string[]): BrokerCore {
  const core = new BrokerCore(options);
  for (const queue of queues) core.declareQueue(queue);
  return core;
}

function claimDelivery(core: BrokerCore, queue: string, consumer: string) {
  const result = core.claim({ queue, consumer });
  assert.equal(result.kind, "delivery", `expected a delivery from ${queue} for ${consumer}`);
  return result as Extract<ClaimResult, { kind: "delivery" }>;
}

function publishMany(core: BrokerCore, key: string, count: number): void {
  for (let i = 0; i < count; i++) core.publish({ routingKey: key, payload: Uint8Array.of(i) });
}

// ---------------------------------------------------------------------------------------
// Consumer credit (prefetch)
// ---------------------------------------------------------------------------------------

test("default prefetch is 1 across all queues: a holder cannot claim again, even from an empty queue", () => {
  const core = coreWith({}, "q1", "q2");
  core.bind({ queue: "q1", routingKey: "k1" });
  publishMany(core, "k1", 3);

  const held = claimDelivery(core, "q1", "A");
  assert.deepEqual(core.claim({ queue: "q1", consumer: "A" }), { kind: "at_limit" });
  assert.deepEqual(core.claim({ queue: "q2", consumer: "A" }), { kind: "at_limit" }, "credit is per consumer, not per queue");

  // Another consumer is unaffected, and A's held job stays outstanding while B completes others.
  for (let i = 0; i < 2; i++) {
    const job = claimDelivery(core, "q1", "B");
    assert.deepEqual(core.acknowledge({ queue: "q1", consumer: "B", deliveryId: job.deliveryId }), { kind: "accepted" });
  }
  assert.deepEqual(core.claim({ queue: "q1", consumer: "B" }), { kind: "empty" }, "empty is distinct from at_limit");
  assert.deepEqual(core.claim({ queue: "q1", consumer: "A" }), { kind: "at_limit" });
  assert.deepEqual(core.acknowledge({ queue: "q1", consumer: "A", deliveryId: held.deliveryId }), { kind: "accepted" });
  assert.deepEqual(core.claim({ queue: "q1", consumer: "A" }), { kind: "empty" }, "credit came back");
});

test("prefetch is configurable and shared across queues", () => {
  const core = coreWith({ prefetch: 2 }, "q1", "q2");
  core.bind({ queue: "q1", routingKey: "k1" });
  core.bind({ queue: "q2", routingKey: "k2" });
  publishMany(core, "k1", 2);
  publishMany(core, "k2", 2);

  claimDelivery(core, "q1", "A");
  claimDelivery(core, "q2", "A");
  assert.deepEqual(core.claim({ queue: "q1", consumer: "A" }), { kind: "at_limit" });
  assert.deepEqual(core.claim({ queue: "q2", consumer: "A" }), { kind: "at_limit" });
});

test("a valid acknowledgement releases credit exactly once; repeating it creates none", () => {
  const core = coreWith({}, "q");
  core.bind({ queue: "q", routingKey: "k" });
  publishMany(core, "k", 3);

  const first = claimDelivery(core, "q", "A");
  const ack = { queue: "q", consumer: "A", deliveryId: first.deliveryId };
  assert.deepEqual(core.acknowledge(ack), { kind: "accepted" });

  claimDelivery(core, "q", "A"); // uses the credit that came back
  assert.deepEqual(core.acknowledge(ack), { kind: "stale" });
  assert.deepEqual(core.claim({ queue: "q", consumer: "A" }), { kind: "at_limit" }, "a repeat must not mint credit");
});

test("stale, unknown, wrong-owner and wrong-queue acknowledgements release no credit", () => {
  const core = coreWith({}, "q", "other");
  core.bind({ queue: "q", routingKey: "k" });
  publishMany(core, "k", 2);
  const held = claimDelivery(core, "q", "A");

  const attempts = [
    { queue: "q", consumer: "B", deliveryId: held.deliveryId }, // wrong owner
    { queue: "other", consumer: "A", deliveryId: held.deliveryId }, // wrong queue
    { queue: "q", consumer: "A", deliveryId: "never-issued" }, // unknown
  ];
  for (const attempt of attempts) {
    assert.deepEqual(core.acknowledge(attempt), { kind: "stale" });
    assert.deepEqual(core.claim({ queue: "q", consumer: "A" }), { kind: "at_limit" });
  }
  assert.equal(core.usage.deliveriesInFlight, 1);
});

// ---------------------------------------------------------------------------------------
// Requeue on observed disconnect
// ---------------------------------------------------------------------------------------

test("releasing a consumer requeues its deliveries with the same message ID, a fresh delivery ID and the redelivery hint", () => {
  const core = coreWith({}, "q");
  core.bind({ queue: "q", routingKey: "k" });
  core.publish({ routingKey: "k", payload: bytes("job") });

  const first = claimDelivery(core, "q", "A");
  assert.equal(first.redelivered, false);
  assert.equal(core.releaseConsumer("A"), 1);

  const second = claimDelivery(core, "q", "B");
  assert.equal(second.messageId, first.messageId);
  assert.notEqual(second.deliveryId, first.deliveryId);
  assert.equal(second.redelivered, true);
  assert.equal(text(second.payload), "job");

  // The dead attempt can no longer complete it, for anyone, and the live attempt is undisturbed.
  assert.deepEqual(core.acknowledge({ queue: "q", consumer: "A", deliveryId: first.deliveryId }), { kind: "stale" });
  assert.deepEqual(core.acknowledge({ queue: "q", consumer: "B", deliveryId: first.deliveryId }), { kind: "stale" });
  assert.deepEqual(core.acknowledge({ queue: "q", consumer: "B", deliveryId: second.deliveryId }), { kind: "accepted" });
  assert.deepEqual(core.claim({ queue: "q", consumer: "B" }), { kind: "empty" });
});

test("release is idempotent and harmless for unknown consumers", () => {
  const core = coreWith({}, "q");
  core.bind({ queue: "q", routingKey: "k" });
  core.publish({ routingKey: "k", payload: bytes("x") });
  claimDelivery(core, "q", "A");

  assert.equal(core.releaseConsumer("A"), 1);
  const usage = core.usage;
  assert.equal(core.releaseConsumer("A"), 0);
  assert.equal(core.releaseConsumer("nobody"), 0);
  assert.deepEqual(core.usage, usage);

  claimDelivery(core, "q", "B");
  assert.deepEqual(core.claim({ queue: "q", consumer: "C" }), { kind: "empty" }, "exactly one requeued copy exists");
});

test("release returns each queue's copy to its own queue and leaves completed copies alone", () => {
  const core = coreWith({ prefetch: 4 }, "A", "B");
  core.bind({ queue: "A", routingKey: "k" });
  core.bind({ queue: "B", routingKey: "k" });
  core.publish({ routingKey: "k", payload: bytes("m") });

  const onA = claimDelivery(core, "A", "w1");
  const onB = claimDelivery(core, "B", "w1");
  assert.deepEqual(core.acknowledge({ queue: "A", consumer: "w1", deliveryId: onA.deliveryId }), { kind: "accepted" });

  assert.equal(core.releaseConsumer("w1"), 1, "only the still-outstanding B copy returns");
  assert.deepEqual(core.claim({ queue: "A", consumer: "w2" }), { kind: "empty" }, "A stays complete");
  const again = claimDelivery(core, "B", "w2");
  assert.equal(again.messageId, onB.messageId);
  assert.equal(again.redelivered, true);
});

test("ready order after requeue: returned copies come first; together they keep enqueue order; earlier returns go first", () => {
  const core = coreWith({ prefetch: 3 }, "q");
  core.bind({ queue: "q", routingKey: "k" });
  for (const body of ["m1", "m2", "m3", "m4", "m5", "m6"]) core.publish({ routingKey: "k", payload: bytes(body) });

  claimDelivery(core, "q", "w1"); // m1
  claimDelivery(core, "q", "w1"); // m2
  claimDelivery(core, "q", "w2"); // m3
  core.releaseConsumer("w2"); // m3 returns first ...
  core.releaseConsumer("w1"); // ... then m1, m2 together in enqueue order

  const order = ["w3", "w3", "w3", "w4", "w4", "w4"].map((consumer) => text(claimDelivery(core, "q", consumer).payload));
  assert.deepEqual(order, ["m3", "m1", "m2", "m4", "m5", "m6"]);
});

test("a consumer holding deliveries in several queues has all of them returned", () => {
  const core = coreWith({ prefetch: 2 }, "q1", "q2");
  core.bind({ queue: "q1", routingKey: "k1" });
  core.bind({ queue: "q2", routingKey: "k2" });
  core.publish({ routingKey: "k1", payload: bytes("one") });
  core.publish({ routingKey: "k2", payload: bytes("two") });
  claimDelivery(core, "q1", "w1");
  claimDelivery(core, "q2", "w1");

  assert.equal(core.releaseConsumer("w1"), 2);
  assert.equal(text(claimDelivery(core, "q1", "w2").payload), "one");
  assert.equal(text(claimDelivery(core, "q2", "w2").payload), "two");
});

// ---------------------------------------------------------------------------------------
// Admission budgets
// ---------------------------------------------------------------------------------------

test("a fan-out publish that would fit in only some queues is rejected whole; nothing is partially enqueued", () => {
  const core = coreWith({ maxOutstandingCopies: 3, prefetch: 10 }, "A", "B", "C");
  core.bind({ queue: "A", routingKey: "solo" });
  for (const queue of ["A", "B", "C"]) core.bind({ queue, routingKey: "fanout" });

  assert.equal(core.publish({ routingKey: "solo", payload: bytes("1") }).kind, "enqueued"); // 1 of 3 copies used
  const before = core.usage;

  // Two of the three copies would fit; none may be enqueued.
  assert.deepEqual(core.publish({ routingKey: "fanout", payload: bytes("2") }), { kind: "rejected", reason: "copy_budget" });
  assert.deepEqual(core.usage, before);
  assert.equal(text(claimDelivery(core, "A", "w").payload), "1");
  assert.deepEqual(core.claim({ queue: "A", consumer: "w" }), { kind: "empty" });
  assert.deepEqual(core.claim({ queue: "B", consumer: "w" }), { kind: "empty" });
  assert.deepEqual(core.claim({ queue: "C", consumer: "w" }), { kind: "empty" });
});

test("unroutable publishes consume no capacity, even when the broker is full", () => {
  const core = coreWith({ maxOutstandingCopies: 1 }, "q");
  core.bind({ queue: "q", routingKey: "k" });
  core.publish({ routingKey: "k", payload: bytes("fills it") });
  const before = core.usage;

  assert.deepEqual(core.publish({ routingKey: "nobody", payload: new Uint8Array(1000) }), { kind: "unroutable" });
  assert.deepEqual(core.usage, before);
});

test("payload bytes are counted once per message, however many queues it reaches", () => {
  const core = coreWith({ maxRetainedPayloadBytes: 10, prefetch: 10 }, "A", "B");
  core.bind({ queue: "A", routingKey: "k" });
  core.bind({ queue: "B", routingKey: "k" });

  assert.equal(core.publish({ routingKey: "k", payload: new Uint8Array(6) }).kind, "enqueued");
  assert.deepEqual(core.usage, { outstandingCopies: 2, deliveriesInFlight: 0, retainedPayloadBytes: 6 });

  const a = claimDelivery(core, "A", "w");
  const b = claimDelivery(core, "B", "w");
  core.acknowledge({ queue: "A", consumer: "w", deliveryId: a.deliveryId });
  assert.equal(core.usage.retainedPayloadBytes, 6, "the payload is still needed by B");
  core.acknowledge({ queue: "B", consumer: "w", deliveryId: b.deliveryId });
  assert.deepEqual(core.usage, { outstandingCopies: 0, deliveriesInFlight: 0, retainedPayloadBytes: 0 });
});

test("claimed work still counts; requeue preserves usage; completing the last copy makes room", () => {
  const core = coreWith({ maxRetainedPayloadBytes: 10, prefetch: 10 }, "q");
  core.bind({ queue: "q", routingKey: "k" });
  core.publish({ routingKey: "k", payload: new Uint8Array(10) });
  const full = { outstandingCopies: 1, deliveriesInFlight: 0, retainedPayloadBytes: 10 };

  const claimed = claimDelivery(core, "q", "A");
  assert.deepEqual(core.usage, { ...full, deliveriesInFlight: 1 }, "moving to a worker frees nothing");
  assert.deepEqual(core.publish({ routingKey: "k", payload: new Uint8Array(1) }), { kind: "rejected", reason: "byte_budget" });

  core.releaseConsumer("A");
  core.releaseConsumer("A"); // a second observation of the same disconnect changes nothing
  assert.deepEqual(core.usage, full, "requeue neither consumed nor freed capacity");
  assert.deepEqual(core.publish({ routingKey: "k", payload: new Uint8Array(1) }), { kind: "rejected", reason: "byte_budget" });

  const again = claimDelivery(core, "q", "B");
  assert.deepEqual(core.acknowledge({ queue: "q", consumer: "A", deliveryId: claimed.deliveryId }), { kind: "stale" });
  assert.deepEqual(core.usage, { ...full, deliveriesInFlight: 1 }, "a stale ack frees nothing");
  assert.deepEqual(core.acknowledge({ queue: "q", consumer: "B", deliveryId: again.deliveryId }), { kind: "accepted" });

  assert.deepEqual(core.usage, { outstandingCopies: 0, deliveriesInFlight: 0, retainedPayloadBytes: 0 });
  assert.equal(core.publish({ routingKey: "k", payload: new Uint8Array(10) }).kind, "enqueued");
});

test("the copy budget counts ready and claimed copies together", () => {
  const core = coreWith({ maxOutstandingCopies: 2 }, "q");
  core.bind({ queue: "q", routingKey: "k" });
  core.publish({ routingKey: "k", payload: bytes("a") });
  core.publish({ routingKey: "k", payload: bytes("b") });
  const a = claimDelivery(core, "q", "A"); // one claimed, one ready

  assert.deepEqual(core.publish({ routingKey: "k", payload: bytes("c") }), { kind: "rejected", reason: "copy_budget" });
  core.acknowledge({ queue: "q", consumer: "A", deliveryId: a.deliveryId });
  assert.equal(core.publish({ routingKey: "k", payload: bytes("c") }).kind, "enqueued");
});

test("invalid limits are rejected", () => {
  for (const options of [{ prefetch: 0 }, { prefetch: 1.5 }, { maxOutstandingCopies: 0 }, { maxRetainedPayloadBytes: -1 }]) {
    assert.throws(() => new BrokerCore(options), RangeError, JSON.stringify(options));
  }
});
