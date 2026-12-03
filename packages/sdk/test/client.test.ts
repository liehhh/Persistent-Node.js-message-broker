import assert from "node:assert/strict";
import net from "node:net";
import { after, test } from "node:test";
import { encodeOk, FrameDecoder, MAX_FRAME_BYTES, MAX_PAYLOAD_BYTES, PING_FRAME, type WireResult } from "@broker/protocol";
import { BrokerClient, BrokerError, ClientOverloadedError, ConnectionClosedError } from "../src/index.ts";

/** One accepted connection of a scripted fake broker. */
class FakeConnection {
  readonly socket: net.Socket;
  /** Every request frame received, parsed, in arrival order. */
  readonly received: Record<string, any>[] = [];
  readonly #waiters: Array<() => void> = [];
  readonly closed: Promise<void>;

  constructor(socket: net.Socket) {
    this.socket = socket;
    const decoder = new FrameDecoder(MAX_FRAME_BYTES * 4);
    socket.on("error", () => {});
    socket.on("data", (chunk: Buffer) => {
      for (const frame of decoder.push(chunk).frames) this.received.push(JSON.parse(frame.toString("utf8")));
      for (const wake of this.#waiters.splice(0)) wake();
    });
    this.closed = new Promise((resolve) => socket.once("close", () => resolve()));
  }

  /** Resolves once at least `count` requests have arrived. */
  async requests(count: number): Promise<Record<string, any>[]> {
    while (this.received.length < count) await new Promise<void>((resolve) => this.#waiters.push(resolve));
    return this.received.slice(0, count);
  }

  reply(id: string, result: WireResult): void {
    this.socket.write(encodeOk(id, result));
  }
}

const servers: net.Server[] = [];
const sockets = new Set<net.Socket>();
after(() => {
  for (const socket of sockets) socket.destroy();
  for (const server of servers) server.close();
});

async function fakeBroker() {
  const connections: FakeConnection[] = [];
  const waiters: Array<() => void> = [];
  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
    connections.push(new FakeConnection(socket));
    for (const wake of waiters.splice(0)) wake();
  });
  servers.push(server);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const port = (server.address() as net.AddressInfo).port;

  return {
    port,
    connections,
    async accepted(): Promise<FakeConnection> {
      while (connections.length === 0) await new Promise<void>((resolve) => waiters.push(resolve));
      return connections[0]!;
    },
  };
}

async function connect(broker: Awaited<ReturnType<typeof fakeBroker>>, options: { maxInFlight?: number; maxQueued?: number } = {}) {
  const client = await BrokerClient.connect({ port: broker.port, ...options });
  return { client, conn: await broker.accepted() };
}

test("responses are matched to callers by request ID, whatever order they arrive in", async () => {
  const broker = await fakeBroker();
  const { client, conn } = await connect(broker);

  const queues = ["q0", "q1", "q2", "q3", "q4"];
  const calls = queues.map((queue) => client.claim({ queue }));
  const requests = await conn.requests(queues.length);

  for (const request of [...requests].reverse()) {
    conn.reply(request["id"], {
      kind: "delivery",
      queue: request["queue"],
      messageId: `message-for-${request["queue"]}`,
      deliveryId: `delivery-for-${request["id"]}`,
      payload: Buffer.from(request["queue"]).toString("base64"),
      redelivered: false,
    });
  }

  const results = await Promise.all(calls);
  results.forEach((result, i) => {
    assert.ok(result.kind === "delivery");
    assert.equal(result.queue, queues[i]);
    assert.equal(result.messageId, `message-for-${queues[i]}`);
    assert.equal(new TextDecoder().decode(result.payload), queues[i]);
  });
  await client.close();
});

test("in-flight and queued work is bounded; waiting requests go out as slots free up", async () => {
  const broker = await fakeBroker();
  const { client, conn } = await connect(broker, { maxInFlight: 2, maxQueued: 2 });

  const calls = ["a", "b", "c", "d"].map((queue) => client.claim({ queue }));
  const overflow = client.claim({ queue: "e" });
  await assert.rejects(overflow, ClientOverloadedError);

  const [first, second] = await conn.requests(2);
  assert.equal(conn.received.length, 2, "only maxInFlight requests were written");

  conn.reply(first!["id"], { kind: "empty" });
  const third = (await conn.requests(3))[2]!;
  assert.equal(third["queue"], "c");
  conn.reply(second!["id"], { kind: "empty" });
  const fourth = (await conn.requests(4))[3]!;
  conn.reply(third["id"], { kind: "empty" });
  conn.reply(fourth["id"], { kind: "empty" });

  assert.deepEqual((await Promise.all(calls)).map((r) => r.kind), ["empty", "empty", "empty", "empty"]);
  await client.close();
});

test("closure with calls pending: written requests are 'unknown', unwritten ones 'not-sent', nothing is replayed", async () => {
  const broker = await fakeBroker();
  const { client, conn } = await connect(broker, { maxInFlight: 2, maxQueued: 2 });

  const settled = ["a", "b", "c", "d"].map((deliveryId) =>
    client.acknowledge({ queue: "q", deliveryId }).then(
      () => assert.fail("must not resolve"),
      (error: unknown) => error,
    ),
  );
  await conn.requests(2);
  conn.socket.destroy(); // the broker vanishes before answering

  const errors = await Promise.all(settled);
  assert.deepEqual(
    errors.map((e) => e instanceof ConnectionClosedError && e.outcome),
    ["unknown", "unknown", "not-sent", "not-sent"],
  );
  await client.closed;

  // Later calls fail immediately and are known not to have been sent.
  await assert.rejects(client.publish({ routingKey: "k", payload: new Uint8Array(1) }), (e: unknown) => {
    return e instanceof ConnectionClosedError && e.outcome === "not-sent";
  });
  await client.close(); // idempotent

  // The SDK never reconnected or resent: the broker saw each of the first two requests once, and nothing else.
  assert.equal(broker.connections.length, 1);
  assert.deepEqual(conn.received.map((r) => r["deliveryId"]), ["a", "b"]);
});

test("a socket error settles pending callers once and carries the cause", async () => {
  const broker = await fakeBroker();
  const { client, conn } = await connect(broker);

  const call = client.publish({ routingKey: "k", payload: new Uint8Array(3) });
  await conn.requests(1);
  conn.socket.resetAndDestroy();

  await assert.rejects(call, (e: unknown) => e instanceof ConnectionClosedError && e.outcome === "unknown");
  await client.closed;
});

test("close() settles pending callers and resolves", async () => {
  const broker = await fakeBroker();
  const { client, conn } = await connect(broker);

  const call = client.claim({ queue: "q" });
  const settled = assert.rejects(call, (e: unknown) => e instanceof ConnectionClosedError && e.outcome === "unknown");
  await conn.requests(1);
  await client.close();

  await settled;
  await conn.closed;
});

test("a response for an unknown request ID is a protocol violation that closes the connection", async () => {
  const broker = await fakeBroker();
  const { client, conn } = await connect(broker);

  const call = client.claim({ queue: "q" });
  await conn.requests(1);
  conn.reply("999", { kind: "empty" });

  await assert.rejects(call, ConnectionClosedError);
  await client.closed;
});

test("a mismatched result kind is a protocol violation, not a wrong answer", async () => {
  const broker = await fakeBroker();
  const { client, conn } = await connect(broker);

  const call = client.publish({ routingKey: "k", payload: new Uint8Array(1) });
  const [request] = await conn.requests(1);
  conn.reply(request!["id"], { kind: "accepted" });

  await assert.rejects(call, /protocol violation/);
  await client.closed;
});

test("error responses become BrokerError with the stable code, and the connection stays usable", async () => {
  const broker = await fakeBroker();
  const { client, conn } = await connect(broker);

  const failing = client.claim({ queue: "nope" });
  const [request] = await conn.requests(1);
  conn.socket.write(
    Buffer.from(JSON.stringify({ v: 1, id: request!["id"], ok: false, error: { code: "unknown_queue", message: "no" } }) + "\n"),
  );
  await assert.rejects(failing, (e: unknown) => e instanceof BrokerError && e.code === "unknown_queue");

  const next = client.claim({ queue: "q" });
  conn.reply((await conn.requests(2))[1]!["id"], { kind: "empty" });
  assert.deepEqual(await next, { kind: "empty" });
  await client.close();
});

test("a broker that stops reading cannot make the client lose or reorder requests", async () => {
  const broker = await fakeBroker();
  const { client, conn } = await connect(broker, { maxInFlight: 64, maxQueued: 0 });

  conn.socket.pause(); // the broker stops reading, so socket writes back up
  const count = 40;
  const payload = new Uint8Array(200 * 1024).fill(7); // ~8 MB in total, far beyond socket buffers
  const calls = Array.from({ length: count }, (_, i) => client.publish({ routingKey: `k${i}`, payload }));

  conn.socket.resume();
  const requests = await conn.requests(count);
  assert.deepEqual(requests.map((r) => r["routingKey"]), Array.from({ length: count }, (_, i) => `k${i}`));

  requests.forEach((r, i) => conn.reply(r["id"], { kind: "enqueued", messageId: `m${i}`, queues: ["q"] }));
  const results = await Promise.all(calls);
  results.forEach((r, i) => assert.ok(r.kind === "enqueued" && r.messageId === `m${i}`));
  await client.close();
});

test("invalid arguments are rejected locally and nothing is sent", async () => {
  const broker = await fakeBroker();
  const { client, conn } = await connect(broker);

  await assert.rejects(client.publish({ routingKey: "k", payload: new Uint8Array(MAX_PAYLOAD_BYTES + 1) }), RangeError);
  await assert.rejects(client.claim({ queue: "" }), TypeError);
  await assert.rejects(client.bind({ queue: "q", routingKey: "é".repeat(200) }), RangeError);
  await assert.rejects(client.publish({ routingKey: "k", payload: "text" as unknown as Uint8Array }), TypeError);

  const probe = client.claim({ queue: "probe" });
  const [first] = await conn.requests(1);
  assert.equal(first!["queue"], "probe", "none of the rejected calls reached the wire");
  conn.reply(first!["id"], { kind: "empty" });
  await probe;
  await client.close();
});

test("connecting to a closed port rejects", async () => {
  const broker = await fakeBroker();
  const probe = net.createServer();
  await new Promise<void>((resolve) => probe.listen(0, "127.0.0.1", resolve));
  const { port } = probe.address() as net.AddressInfo;
  await new Promise<void>((resolve) => probe.close(() => resolve()));

  await assert.rejects(BrokerClient.connect({ port }));
  void broker;
});

test("the new outcomes reach the caller as results, not errors: rejected, at_limit, redelivered", async () => {
  const broker = await fakeBroker();
  const { client, conn } = await connect(broker);

  const publish = client.publish({ routingKey: "k", payload: new Uint8Array(1) });
  conn.reply((await conn.requests(1))[0]!["id"], { kind: "rejected", reason: "byte_budget" });
  assert.deepEqual(await publish, { kind: "rejected", reason: "byte_budget" });

  const atLimit = client.claim({ queue: "q" });
  conn.reply((await conn.requests(2))[1]!["id"], { kind: "at_limit" });
  assert.deepEqual(await atLimit, { kind: "at_limit" });

  const delivery = client.claim({ queue: "q" });
  conn.reply((await conn.requests(3))[2]!["id"], {
    kind: "delivery",
    queue: "q",
    messageId: "m",
    deliveryId: "d",
    payload: "AQI=",
    redelivered: true,
  });
  const result = await delivery;
  assert.ok(result.kind === "delivery" && result.redelivered === true);
  assert.deepEqual([...result.payload], [1, 2]);
  await client.close();
});

test("a definite rejection is distinct from an unknown outcome", async () => {
  const broker = await fakeBroker();
  const { client, conn } = await connect(broker);

  const rejected = client.publish({ routingKey: "k", payload: new Uint8Array(1) });
  conn.reply((await conn.requests(1))[0]!["id"], { kind: "rejected", reason: "copy_budget" });
  assert.equal((await rejected).kind, "rejected", "resolved with a result, nothing thrown");

  const unknown = client.publish({ routingKey: "k", payload: new Uint8Array(1) });
  const settled = assert.rejects(unknown, (e: unknown) => e instanceof ConnectionClosedError && e.outcome === "unknown");
  await conn.requests(2);
  conn.socket.destroy();
  await settled;
  await client.closed;
});

test("a heartbeat ping is answered automatically and cannot settle or disturb a pending request", async () => {
  const broker = await fakeBroker();
  const { client, conn } = await connect(broker);

  const pending = client.claim({ queue: "q" });
  const [request] = await conn.requests(1);

  // The caller is "busy": the claim is unanswered, yet each ping gets its own pong.
  const pongs = () => conn.received.filter((f) => f["heartbeat"] !== undefined);
  for (let n = 1; n <= 3; n++) {
    conn.socket.write(PING_FRAME);
    while (pongs().length < n) await new Promise((resolve) => setTimeout(resolve, 2));
  }
  assert.ok(pongs().every((f) => f["v"] === 1 && f["heartbeat"] === "pong" && Object.keys(f).length === 2));

  // The request is still pending and resolves from its own response, not from a ping.
  conn.reply(request!["id"], { kind: "empty" });
  assert.deepEqual(await pending, { kind: "empty" });
  await client.close();
});

test("a malformed heartbeat frame from the broker is a protocol violation", async () => {
  const broker = await fakeBroker();
  const { client, conn } = await connect(broker);

  const pending = client.claim({ queue: "q" });
  const settled = assert.rejects(pending, ConnectionClosedError);
  await conn.requests(1);
  conn.socket.write(Buffer.from('{"v":1,"heartbeat":"pang"}\n'));
  await settled;
  await client.closed;
});
