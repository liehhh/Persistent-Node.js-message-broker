// Flow control over real loopback TCP: worker credit, requeue on disconnect, overload, slow readers.
// Waits are on responses and connection events only, never on time.
import assert from "node:assert/strict";
import { once } from "node:events";
import { test } from "node:test";
import { MAX_FRAME_BYTES, MAX_PAYLOAD_BYTES } from "@broker/protocol";
import { BrokerServer } from "../src/server.ts";
import { ackRequest, claimRequest, connectionsDownTo, frame, RawConnection, sdkClient, startBroker } from "./support.ts";

const text = (data: Uint8Array) => new TextDecoder().decode(data);
const bytes = (value: string) => new TextEncoder().encode(value);

async function topology(client: Awaited<ReturnType<typeof sdkClient>>, bindings: Record<string, string[]>) {
  for (const [key, queues] of Object.entries(bindings)) {
    for (const queue of queues) {
      await client.declareQueue(queue);
      await client.bind({ queue, routingKey: key });
    }
  }
}

test("with prefetch 1, A holds one job and cannot claim another (even from a second queue) while B completes others", async () => {
  const { port, core } = await startBroker(); // default prefetch is 1
  const producer = await sdkClient(port);
  await topology(producer, { first: ["q1"], others: ["q2"] });
  await producer.publish({ routingKey: "first", payload: bytes("held-by-A") });
  for (let i = 0; i < 4; i++) await producer.publish({ routingKey: "others", payload: bytes(`other-${i}`) });

  const a = await sdkClient(port);
  const b = await sdkClient(port);
  const held = await a.claim({ queue: "q1" });
  assert.ok(held.kind === "delivery");
  assert.equal(text(held.payload), "held-by-A");
  assert.deepEqual(await a.claim({ queue: "q2" }), { kind: "at_limit" }, "second queue, same connection");
  assert.deepEqual(await a.claim({ queue: "q1" }), { kind: "at_limit" });

  const completed: string[] = [];
  for (let i = 0; i < 4; i++) {
    const job = await b.claim({ queue: "q2" });
    assert.ok(job.kind === "delivery");
    assert.deepEqual(await b.acknowledge({ queue: "q2", deliveryId: job.deliveryId }), { kind: "accepted" });
    completed.push(text(job.payload));
  }
  assert.deepEqual(completed, ["other-0", "other-1", "other-2", "other-3"]);
  assert.deepEqual(await b.claim({ queue: "q2" }), { kind: "empty" }, "queue empty is distinct from consumer at limit");

  assert.equal(core.usage.deliveriesInFlight, 1, "A's job is still outstanding");
  assert.deepEqual(await a.claim({ queue: "q2" }), { kind: "at_limit" });
  assert.deepEqual(await a.acknowledge({ queue: "q1", deliveryId: held.deliveryId }), { kind: "accepted" });
  assert.deepEqual(await a.claim({ queue: "q2" }), { kind: "empty" }, "credit returned");
});

test("pipelined claims cannot oversubscribe credit, and a stale acknowledgement cannot create any", async () => {
  const { port, core } = await startBroker();
  const producer = await sdkClient(port);
  await topology(producer, { k: ["q"] });
  for (let i = 0; i < 6; i++) await producer.publish({ routingKey: "k", payload: bytes(`job-${i}`) });

  // A client that bypasses the SDK and pipelines six claims in a single write.
  const raw = await RawConnection.connect(port);
  await raw.write(Array.from({ length: 6 }, (_, i) => frame(claimRequest(`c${i}`, "q"))).join(""));
  const responses = [];
  for (let i = 0; i < 6; i++) responses.push(await raw.next());

  assert.deepEqual(responses.map((r) => r.id), ["c0", "c1", "c2", "c3", "c4", "c5"]);
  assert.deepEqual(responses.map((r) => r.result.kind), ["delivery", "at_limit", "at_limit", "at_limit", "at_limit", "at_limit"]);
  assert.equal(core.usage.deliveriesInFlight, 1);

  // Another connection acknowledging that delivery is stale and must not free the raw client's credit.
  const other = await sdkClient(port);
  assert.deepEqual(await other.acknowledge({ queue: "q", deliveryId: responses[0].result.deliveryId }), { kind: "stale" });
  assert.equal((await raw.request(claimRequest("again", "q"))).result.kind, "at_limit");

  // The real acknowledgement does, exactly once.
  const ack = await raw.request(ackRequest("ack", "q", responses[0].result.deliveryId));
  assert.equal(ack.result.kind, "accepted");
  const repeat = await raw.request(ackRequest("ack2", "q", responses[0].result.deliveryId));
  assert.equal(repeat.result.kind, "stale");
  assert.equal((await raw.request(claimRequest("next", "q"))).result.kind, "delivery");
  assert.equal((await raw.request(claimRequest("over", "q"))).result.kind, "at_limit", "one credit came back, not two");
});

test("when the owner disconnects, a survivor claims the same message with a fresh delivery ID, and the old one is dead", async () => {
  const { server, port, core } = await startBroker();
  const producer = await sdkClient(port);
  await topology(producer, { k: ["q"] });
  const published = await producer.publish({ routingKey: "k", payload: bytes("job") });
  assert.ok(published.kind === "enqueued");

  const owner = await sdkClient(port);
  const first = await owner.claim({ queue: "q" });
  assert.ok(first.kind === "delivery");
  assert.equal(first.redelivered, false);
  await owner.close();
  await connectionsDownTo(server, 1); // only the producer remains; the requeue happened before this resolved

  const survivor = await sdkClient(port);
  const second = await survivor.claim({ queue: "q" });
  assert.ok(second.kind === "delivery");
  assert.equal(second.messageId, first.messageId);
  assert.equal(second.messageId, published.messageId);
  assert.notEqual(second.deliveryId, first.deliveryId);
  assert.equal(second.redelivered, true);
  assert.equal(text(second.payload), "job");

  assert.deepEqual(await survivor.acknowledge({ queue: "q", deliveryId: first.deliveryId }), { kind: "stale" }, "the old delivery ID cannot complete it");
  assert.equal(core.usage.deliveriesInFlight, 1, "and did not disturb the live attempt");
  assert.deepEqual(await survivor.acknowledge({ queue: "q", deliveryId: second.deliveryId }), { kind: "accepted" });
  assert.deepEqual(await survivor.claim({ queue: "q" }), { kind: "empty" });
  assert.deepEqual(core.usage, { outstandingCopies: 0, deliveriesInFlight: 0, retainedPayloadBytes: 0 });
});

test("requeue preserves completed copies in other queues", async () => {
  const { server, port } = await startBroker();
  const producer = await sdkClient(port);
  await topology(producer, { k: ["A", "B"] });
  await producer.publish({ routingKey: "k", payload: bytes("fan-out") });

  const owner = await sdkClient(port);
  const onA = await owner.claim({ queue: "A" });
  assert.ok(onA.kind === "delivery");
  assert.deepEqual(await owner.acknowledge({ queue: "A", deliveryId: onA.deliveryId }), { kind: "accepted" });
  const onB = await owner.claim({ queue: "B" });
  assert.ok(onB.kind === "delivery");
  await owner.close();
  await connectionsDownTo(server, 1);

  const survivor = await sdkClient(port);
  assert.deepEqual(await survivor.claim({ queue: "A" }), { kind: "empty" }, "A stays complete");
  const again = await survivor.claim({ queue: "B" });
  assert.ok(again.kind === "delivery");
  assert.equal(again.messageId, onB.messageId);
  assert.equal(again.redelivered, true);
});

test("a claim the core granted just before the socket closed, whose response was never read, is requeued", async () => {
  const { server, port } = await startBroker();
  const survivor = await sdkClient(port);
  await topology(survivor, { k: ["q"] });
  const published = await survivor.publish({ routingKey: "k", payload: bytes("in-flight") });
  assert.ok(published.kind === "enqueued");

  // The client sends a claim and then closes without ever reading the answer. TCP delivers the
  // request before the close, so the core grants the claim to a connection that never sees it.
  const doomed = await RawConnection.connect(port);
  doomed.socket.pause();
  await doomed.write(frame(claimRequest("c", "q")));
  doomed.socket.end();
  await connectionsDownTo(server, 1);

  const claimed = await survivor.claim({ queue: "q" });
  assert.ok(claimed.kind === "delivery", "the copy that only the dead connection was granted is back");
  assert.equal(claimed.messageId, published.messageId);
  assert.equal(claimed.redelivered, true, "known requeue, so the hint is true");
});

test("an error and a close for the same connection release its state exactly once", async () => {
  const { server, port, core } = await startBroker();
  const survivor = await sdkClient(port);
  await topology(survivor, { k: ["q"] });
  await survivor.publish({ routingKey: "k", payload: bytes("once") });

  const doomed = await RawConnection.connect(port);
  const granted = await doomed.request(claimRequest("c", "q"));
  assert.equal(granted.result.kind, "delivery");
  doomed.socket.resetAndDestroy(); // the server sees ECONNRESET and then 'close'
  await connectionsDownTo(server, 1);

  assert.deepEqual(core.usage, { outstandingCopies: 1, deliveriesInFlight: 0, retainedPayloadBytes: 4 }, "returned, not freed and not duplicated");
  const again = await survivor.claim({ queue: "q" });
  assert.ok(again.kind === "delivery" && again.redelivered);
  assert.deepEqual(await survivor.acknowledge({ queue: "q", deliveryId: again.deliveryId }), { kind: "accepted" });
  assert.deepEqual(core.usage, { outstandingCopies: 0, deliveriesInFlight: 0, retainedPayloadBytes: 0 });
});

test("a publish that would exceed the copy budget is definitely rejected: zero copies, nothing used", async () => {
  const { port, core } = await startBroker({ prefetch: 10, maxOutstandingCopies: 2 });
  const client = await sdkClient(port);
  await topology(client, { fan: ["A", "B"] });

  assert.equal((await client.publish({ routingKey: "fan", payload: bytes("one") })).kind, "enqueued");
  const before = core.usage;
  assert.deepEqual(await client.publish({ routingKey: "fan", payload: bytes("two") }), { kind: "rejected", reason: "copy_budget" });
  assert.deepEqual(core.usage, before);

  // Zero copies were created: each queue holds only the first message.
  for (const queue of ["A", "B"]) {
    const job = await client.claim({ queue });
    assert.ok(job.kind === "delivery" && text(job.payload) === "one");
    assert.deepEqual(await client.claim({ queue }), { kind: "empty" });
    assert.deepEqual(await client.acknowledge({ queue, deliveryId: job.deliveryId }), { kind: "accepted" });
  }
  assert.equal((await client.publish({ routingKey: "fan", payload: bytes("two") })).kind, "enqueued", "room again after completion");
});

test("a publish that would exceed the byte budget is rejected, unroutable publishes are not charged, and completion frees room", async () => {
  const { port, core } = await startBroker({ maxRetainedPayloadBytes: 300 * 1024 });
  const client = await sdkClient(port);
  await topology(client, { k: ["q"] });
  const big = new Uint8Array(200 * 1024).fill(9);

  assert.equal((await client.publish({ routingKey: "k", payload: big })).kind, "enqueued");
  const full = core.usage;
  assert.deepEqual(await client.publish({ routingKey: "k", payload: big }), { kind: "rejected", reason: "byte_budget" });
  assert.deepEqual(await client.publish({ routingKey: "no-queue-bound", payload: big }), { kind: "unroutable" });
  assert.deepEqual(core.usage, full);

  const job = await client.claim({ queue: "q" });
  assert.ok(job.kind === "delivery");
  assert.deepEqual(await client.publish({ routingKey: "k", payload: big }), { kind: "rejected", reason: "byte_budget" }, "claimed work still counts");
  assert.deepEqual(await client.acknowledge({ queue: "q", deliveryId: job.deliveryId }), { kind: "accepted" });
  assert.equal((await client.publish({ routingKey: "k", payload: big })).kind, "enqueued");
});

test("a client that sends requests but never reads replies cannot grow an unbounded response buffer", async () => {
  const total = 100;
  const { server, port, core } = await startBroker({ prefetch: total, maxRetainedPayloadBytes: 32 * 1024 * 1024 });
  const producer = await sdkClient(port);
  await topology(producer, { big: ["bulk"], small: ["side"] });
  const payload = new Uint8Array(MAX_PAYLOAD_BYTES).fill(1);
  for (let i = 0; i < total; i++) assert.equal((await producer.publish({ routingKey: "big", payload })).kind, "enqueued");
  await producer.publish({ routingKey: "small", payload: bytes("side-job") });

  // Pipeline 100 claims whose replies would total about 35 MB, and read none of them.
  const stalled = await RawConnection.connect(port);
  stalled.socket.pause();
  const backpressure = once(server, "backpressure");
  await stalled.write(Array.from({ length: total }, (_, i) => frame(claimRequest(`c${i}`, "bulk"))).join(""));
  await backpressure;

  assert.ok(server.bufferedResponseBytes <= 2 * MAX_FRAME_BYTES, `buffered ${server.bufferedResponseBytes} bytes`);
  const grantedSoFar = core.usage.deliveriesInFlight;
  assert.ok(grantedSoFar >= 1 && grantedSoFar < total, `processing stopped part-way (${grantedSoFar} of ${total})`);

  // A healthy client keeps making progress while the other is stalled.
  const healthy = await sdkClient(port);
  const side = await healthy.claim({ queue: "side" });
  assert.ok(side.kind === "delivery" && text(side.payload) === "side-job");
  assert.deepEqual(await healthy.acknowledge({ queue: "side", deliveryId: side.deliveryId }), { kind: "accepted" });

  // Once the slow client reads, every reply arrives, in order, and the server resumes.
  stalled.socket.resume();
  for (let i = 0; i < total; i++) {
    const response = await stalled.next();
    assert.equal(response.id, `c${i}`);
    assert.equal(response.result.kind, "delivery");
  }
  assert.equal(core.usage.deliveriesInFlight, total);
});

test("limits given to a server-created core must leave room for a maximum-size payload", () => {
  assert.throws(() => new BrokerServer({ limits: { maxRetainedPayloadBytes: MAX_PAYLOAD_BYTES - 1 } }), RangeError);
  assert.doesNotThrow(() => new BrokerServer({ limits: { maxRetainedPayloadBytes: MAX_PAYLOAD_BYTES } }));
});
