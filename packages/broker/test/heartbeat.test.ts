// Connection liveness over real loopback TCP. Intervals are tiny so tests are quick; every wait is
// on a server event or a response, and no test asserts how long anything took.
import assert from "node:assert/strict";
import { once } from "node:events";
import { test } from "node:test";
import { claimRequest, connectionsDownTo, frame, RawConnection, sdkClient, startBroker } from "./support.ts";

const bytes = (value: string) => new TextEncoder().encode(value);

test("a silent peer holding a job is disconnected, and another worker can claim that job", async () => {
  const { server, port, core } = await startBroker({}, { intervalMs: 30, graceMs: 30 });
  const survivor = await sdkClient(port); // idle but responsive: its SDK answers pings on its own
  await survivor.declareQueue("q");
  await survivor.bind({ queue: "q", routingKey: "k" });
  const published = await survivor.publish({ routingKey: "k", payload: bytes("job") });
  assert.ok(published.kind === "enqueued");

  const timedOut = once(server, "heartbeat-timeout");
  const silent = await RawConnection.connect(port); // never answers anything
  const granted = await silent.request(claimRequest("c", "q"));
  assert.equal(granted.result.kind, "delivery");

  await timedOut;
  await connectionsDownTo(server, 1); // 'connection-closed' means the requeue already happened

  assert.deepEqual(await silent.next(), { v: 1, heartbeat: "ping" }, "it was probed before being closed");
  const again = await survivor.claim({ queue: "q" });
  assert.ok(again.kind === "delivery");
  assert.equal(again.messageId, published.messageId);
  assert.equal(again.redelivered, true);
  assert.notEqual(again.deliveryId, granted.result.deliveryId);
  assert.equal(core.usage.deliveriesInFlight, 1);
  assert.equal(server.connectionCount, 1, "the responsive survivor was never closed");
});

test("a responsive worker keeps its unacknowledged job across many heartbeat cycles", async () => {
  const { server, port, core } = await startBroker({}, { intervalMs: 20, graceMs: 5_000 });
  const producer = await sdkClient(port);
  await producer.declareQueue("q");
  await producer.bind({ queue: "q", routingKey: "k" });
  await producer.publish({ routingKey: "k", payload: bytes("long job") });

  const worker = await sdkClient(port);
  const held = await worker.claim({ queue: "q" });
  assert.ok(held.kind === "delivery");

  // Only one probe per connection can ever be outstanding. Reaching 8 probes across two
  // connections therefore means each was answered several times.
  let probes = 0;
  server.on("heartbeat-ping", () => probes++);
  while (probes < 8) await once(server, "heartbeat-ping");

  assert.equal(server.connectionCount, 2);
  assert.equal(core.usage.deliveriesInFlight, 1, "still held, never requeued");
  assert.deepEqual(await worker.acknowledge({ queue: "q", deliveryId: held.deliveryId }), { kind: "accepted" });
});

test("a pong gets no reply, reaches no request logic, and uses no credit", async () => {
  const { port } = await startBroker(); // default prefetch 1
  const producer = await sdkClient(port);
  await producer.declareQueue("q");
  await producer.bind({ queue: "q", routingKey: "k" });
  await producer.publish({ routingKey: "k", payload: bytes("a") });

  const raw = await RawConnection.connect(port);
  const pong = frame({ v: 1, heartbeat: "pong" });
  await raw.write(pong + pong + frame(claimRequest("c1", "q")) + pong + frame(claimRequest("c2", "q")));

  const first = await raw.next();
  const second = await raw.next();
  assert.deepEqual([first.id, first.result.kind], ["c1", "delivery"], "the first reply is the claim's: pongs produced none");
  assert.deepEqual([second.id, second.result.kind], ["c2", "at_limit"], "credit is exactly what the one claim used");
});
