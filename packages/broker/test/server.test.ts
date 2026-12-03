import assert from "node:assert/strict";
import { once } from "node:events";
import net from "node:net";
import { after, test } from "node:test";
import { FrameDecoder, MAX_FRAME_BYTES, MAX_PAYLOAD_BYTES } from "@broker/protocol";
import { BrokerClient, BrokerError, ConnectionClosedError } from "@broker/sdk";
import { BrokerCore, type BrokerCoreOptions } from "../src/core.ts";
import { BrokerServer } from "../src/server.ts";

const cleanups: Array<() => Promise<void>> = [];
after(async () => {
  for (const cleanup of cleanups.reverse()) await cleanup();
});

/** Tests here are about transport, so by default a connection may hold many deliveries. */
async function startBroker(limits: BrokerCoreOptions = { prefetch: 100 }) {
  const core = new BrokerCore(limits);
  const server = new BrokerServer({ port: 0, core });
  const address = await server.listen();
  cleanups.push(() => server.close());
  return { server, port: address.port, core };
}

async function sdkClient(port: number) {
  const client = await BrokerClient.connect({ port });
  cleanups.push(() => client.close());
  return client;
}

/** Waits until the server has released every connection (event-driven, no sleeping). */
async function connectionsDrained(server: BrokerServer) {
  while (server.connectionCount > 0) await once(server, "connection-closed");
}

/** A bare socket for sending hand-built bytes and reading response frames. */
class RawConnection {
  readonly socket: net.Socket;
  readonly closed: Promise<void>;
  readonly #frames: any[] = [];
  readonly #waiters: Array<() => void> = [];

  private constructor(socket: net.Socket) {
    this.socket = socket;
    const decoder = new FrameDecoder(MAX_FRAME_BYTES * 2);
    socket.on("error", () => {});
    socket.on("data", (chunk: Buffer) => {
      for (const frame of decoder.push(chunk).frames) this.#frames.push(JSON.parse(frame.toString("utf8")));
      for (const wake of this.#waiters.splice(0)) wake();
    });
    this.closed = new Promise((resolve) => socket.once("close", () => resolve()));
  }

  static async connect(port: number): Promise<RawConnection> {
    const socket = net.connect({ host: "127.0.0.1", port });
    await once(socket, "connect");
    socket.setNoDelay(true);
    const raw = new RawConnection(socket);
    cleanups.push(async () => {
      socket.destroy();
      await raw.closed;
    });
    return raw;
  }

  write(data: Uint8Array | string): Promise<void> {
    return new Promise((resolve, reject) => this.socket.write(data, (err) => (err ? reject(err) : resolve())));
  }

  async next(): Promise<any> {
    while (this.#frames.length === 0) await new Promise<void>((resolve) => this.#waiters.push(resolve));
    return this.#frames.shift();
  }

  async request(message: unknown): Promise<any> {
    await this.write(JSON.stringify(message) + "\n");
    return this.next();
  }
}

const req = (id: string, op: string, fields: Record<string, unknown> = {}) => ({ v: 1, id, op, ...fields });

function assertFailure(response: any, id: string | null, code: string) {
  assert.equal(response.ok, false, JSON.stringify(response));
  assert.equal(response.id, id);
  assert.equal(response.error.code, code);
}

test("listens on loopback, supports port 0, and refuses a second listen on a taken port", async () => {
  const { server, port } = await startBroker();
  assert.ok(port > 0);

  const clash = new BrokerServer({ port });
  await assert.rejects(clash.listen(), (e: NodeJS.ErrnoException) => e.code === "EADDRINUSE");

  const probe = net.connect({ host: "127.0.0.1", port });
  await once(probe, "connect");
  assert.equal(probe.remoteAddress, "127.0.0.1");
  probe.destroy();
  await connectionsDrained(server);
});

test("SDK round trip preserves binary payloads byte for byte", async () => {
  const { port } = await startBroker();
  const client = await sdkClient(port);

  await client.declareQueue("reports");
  await client.declareQueue("reports"); // repeating is safe
  await client.bind({ queue: "reports", routingKey: "report.requested" });
  await client.bind({ queue: "reports", routingKey: "report.requested" });

  for (const payload of [
    Uint8Array.from({ length: 256 }, (_, i) => i), // every byte value
    new Uint8Array(0),
    new Uint8Array(MAX_PAYLOAD_BYTES).map((_, i) => (i * 31) & 0xff), // the largest allowed payload
  ]) {
    const published = await client.publish({ routingKey: "report.requested", payload });
    assert.ok(published.kind === "enqueued");
    assert.deepEqual(published.queues, ["reports"]);

    const claimed = await client.claim({ queue: "reports" });
    assert.ok(claimed.kind === "delivery");
    assert.equal(claimed.messageId, published.messageId);
    assert.equal(claimed.queue, "reports");
    assert.ok(Buffer.from(claimed.payload).equals(Buffer.from(payload)), "payload bytes differ");

    assert.deepEqual(await client.acknowledge({ queue: "reports", deliveryId: claimed.deliveryId }), { kind: "accepted" });
    assert.deepEqual(await client.acknowledge({ queue: "reports", deliveryId: claimed.deliveryId }), { kind: "stale" });
  }

  assert.deepEqual(await client.claim({ queue: "reports" }), { kind: "empty" });
});

test("unroutable publishes and unknown queues give their distinct outcomes", async () => {
  const { port } = await startBroker();
  const client = await sdkClient(port);
  await client.declareQueue("q");

  assert.deepEqual(await client.publish({ routingKey: "nobody.listens", payload: new Uint8Array(1) }), { kind: "unroutable" });
  assert.deepEqual(await client.claim({ queue: "q" }), { kind: "empty" });

  await assert.rejects(client.claim({ queue: "undeclared" }), (e: unknown) => e instanceof BrokerError && e.code === "unknown_queue");
  await assert.rejects(client.bind({ queue: "undeclared", routingKey: "k" }), (e: unknown) => e instanceof BrokerError && e.code === "unknown_queue");
  assert.deepEqual(await client.claim({ queue: "q" }), { kind: "empty" }, "the connection is still usable after an error");
});

test("many outstanding SDK requests resolve to their own responses", async () => {
  const { port } = await startBroker();
  const client = await sdkClient(port);
  await client.declareQueue("q");
  await client.bind({ queue: "q", routingKey: "k" });

  const encoder = new TextEncoder();
  const published = await Promise.all(
    Array.from({ length: 50 }, (_, i) => client.publish({ routingKey: "k", payload: encoder.encode(`message ${i}`) })),
  );
  const claimed = await Promise.all(Array.from({ length: 50 }, () => client.claim({ queue: "q" })));

  claimed.forEach((result, i) => {
    assert.ok(result.kind === "delivery");
    assert.equal(new TextDecoder().decode(result.payload), `message ${i}`);
    assert.equal(result.messageId, (published[i] as { messageId: string }).messageId);
  });
  assert.equal(new Set(claimed.map((c) => (c.kind === "delivery" ? c.deliveryId : ""))).size, 50);
});

test("a delivery can only be acknowledged by the connection that claimed it", async () => {
  const { port } = await startBroker();
  const owner = await sdkClient(port);
  const other = await sdkClient(port);
  await owner.declareQueue("q");
  await owner.bind({ queue: "q", routingKey: "k" });
  await owner.publish({ routingKey: "k", payload: new Uint8Array([1]) });

  const claimed = await owner.claim({ queue: "q" });
  assert.ok(claimed.kind === "delivery");
  const ack = { queue: "q", deliveryId: claimed.deliveryId };

  assert.deepEqual(await other.claim({ queue: "q" }), { kind: "empty" });
  assert.deepEqual(await other.acknowledge(ack), { kind: "stale" });
  assert.deepEqual(await owner.acknowledge(ack), { kind: "accepted" }, "the wrong-owner attempt did not disturb it");
  assert.deepEqual(await owner.acknowledge(ack), { kind: "stale" });
});

test("a client cannot choose its own consumer identity", async () => {
  const { port } = await startBroker();
  const owner = await sdkClient(port);
  await owner.declareQueue("q");
  await owner.bind({ queue: "q", routingKey: "k" });
  await owner.publish({ routingKey: "k", payload: new Uint8Array([1]) });
  const claimed = await owner.claim({ queue: "q" });
  assert.ok(claimed.kind === "delivery");

  const raw = await RawConnection.connect(port);
  const forged = await raw.request(req("1", "acknowledge", { queue: "q", deliveryId: claimed.deliveryId, consumer: "conn-whatever" }));
  assertFailure(forged, "1", "invalid_request");
  const plain = await raw.request(req("2", "acknowledge", { queue: "q", deliveryId: claimed.deliveryId }));
  assert.deepEqual(plain.result, { kind: "stale" });

  assert.deepEqual(await owner.acknowledge({ queue: "q", deliveryId: claimed.deliveryId }), { kind: "accepted" });
});

test("a frame split across many writes, including mid-character, is reassembled", async () => {
  const { port } = await startBroker();
  const raw = await RawConnection.connect(port);
  const client = await sdkClient(port);
  const routingKey = "ключ-🔑-é";

  assert.equal((await raw.request(req("q", "declareQueue", { queue: "split" }))).ok, true);
  const bind = Buffer.from(JSON.stringify(req("b", "bind", { queue: "split", routingKey })) + "\n", "utf8");
  for (const byte of bind) {
    await raw.write(Buffer.from([byte]));
    await new Promise((resolve) => setImmediate(resolve)); // let the broker read what has been written so far
  }
  assert.deepEqual((await raw.next()).result, { kind: "bound" });

  const published = await client.publish({ routingKey, payload: new Uint8Array([9]) });
  assert.ok(published.kind === "enqueued", "the bound key arrived intact");
});

test("several frames in one write are answered in order, and a trailing partial frame waits", async () => {
  const { port } = await startBroker();
  const raw = await RawConnection.connect(port);

  const lines = [req("a", "declareQueue", { queue: "q" }), req("b", "bind", { queue: "q", routingKey: "k" }), req("c", "claim", { queue: "q" })]
    .map((m) => JSON.stringify(m) + "\n")
    .join("");
  const partial = JSON.stringify(req("d", "claim", { queue: "q" }));
  await raw.write(lines + partial.slice(0, 10));

  const responses = [await raw.next(), await raw.next(), await raw.next()];
  assert.deepEqual(responses.map((r) => r.id), ["a", "b", "c"]);
  assert.deepEqual(responses.map((r) => r.result.kind), ["declared", "bound", "empty"]);

  await raw.write(partial.slice(10) + "\n");
  const last = await raw.next();
  assert.deepEqual([last.id, last.result.kind], ["d", "empty"]);
});

test("malformed input gets stable errors, keeps its connection open, and never disturbs other clients", async () => {
  const { server, port } = await startBroker();
  const healthy = await sdkClient(port);
  await healthy.declareQueue("q");
  await healthy.bind({ queue: "q", routingKey: "k" });

  const raw = await RawConnection.connect(port);
  const tooBig = Buffer.alloc(MAX_PAYLOAD_BYTES + 1, 1).toString("base64");
  const cases: Array<[Uint8Array | string, string | null, string]> = [
    ["this is not json\n", null, "malformed_frame"],
    [Buffer.from([0x7b, 0xff, 0xfe, 0x7d, 0x0a]), null, "malformed_frame"], // invalid UTF-8
    ["[1,2,3]\n", null, "malformed_frame"],
    ["\n", null, "malformed_frame"], // empty frame
    [JSON.stringify({ v: 1, op: "claim", queue: "q" }) + "\n", null, "invalid_request"], // no id
    [JSON.stringify(req("v", "claim", { queue: "q" })).replace('"v":1', '"v":2') + "\n", "v", "unsupported_version"],
    [JSON.stringify(req("o", "drop-everything")) + "\n", "o", "unknown_operation"],
    [JSON.stringify(req("f", "bind", { queue: "q" })) + "\n", "f", "invalid_request"],
    [JSON.stringify(req("p", "publish", { routingKey: "k", payload: "not base64!" })) + "\n", "p", "invalid_request"],
    [JSON.stringify(req("t", "publish", { routingKey: "k", payload: tooBig })) + "\n", "t", "payload_too_large"],
    [JSON.stringify(req("u", "claim", { queue: "undeclared" })) + "\n", "u", "unknown_queue"],
  ];
  for (const [bytes, id, code] of cases) {
    await raw.write(bytes);
    assertFailure(await raw.next(), id, code);

    // Another client is served normally throughout.
    const published = await healthy.publish({ routingKey: "k", payload: new Uint8Array([1]) });
    assert.equal(published.kind, "enqueued");
    assert.equal((await healthy.claim({ queue: "q" })).kind, "delivery");
  }

  // The abused connection itself still works.
  assert.equal((await raw.request(req("ok", "declareQueue", { queue: "q" }))).ok, true);
  assert.equal(server.connectionCount, 2);
});

test("an oversized frame ends only that connection, whether or not it was ever terminated", async () => {
  const { server, port } = await startBroker();
  const healthy = await sdkClient(port);
  await healthy.declareQueue("q");

  // Unterminated: more than the limit with no newline, delivered in pieces.
  const unterminated = await RawConnection.connect(port);
  const chunk = Buffer.alloc(64 * 1024, 0x78);
  for (let sent = 0; sent <= MAX_FRAME_BYTES; sent += chunk.length) await unterminated.write(chunk);
  assertFailure(await unterminated.next(), null, "frame_too_large");
  await unterminated.closed;

  // Terminated: a complete line that is simply too long.
  const terminated = await RawConnection.connect(port);
  await terminated.write(Buffer.concat([Buffer.alloc(MAX_FRAME_BYTES + 1, 0x78), Buffer.from("\n")]));
  assertFailure(await terminated.next(), null, "frame_too_large");
  await terminated.closed;

  assert.deepEqual(await healthy.claim({ queue: "q" }), { kind: "empty" });
  while (server.connectionCount > 1) await once(server, "connection-closed");
  assert.equal(server.connectionCount, 1, "only the healthy client remains");
});

test("server.close() drops every connection, settles waiting clients and releases all state", async () => {
  const { server, port } = await startBroker();
  const one = await sdkClient(port);
  const two = await sdkClient(port);
  await one.declareQueue("q");
  assert.equal(server.connectionCount, 2);

  await server.close();
  await Promise.all([one.closed, two.closed]);
  assert.equal(server.connectionCount, 0);

  await assert.rejects(one.claim({ queue: "q" }), (e: unknown) => e instanceof ConnectionClosedError && e.outcome === "not-sent");
  await assert.rejects(BrokerClient.connect({ port }));
});

test("a client that disconnects is cleaned up by the server", async () => {
  const { server, port } = await startBroker();
  const client = await BrokerClient.connect({ port });
  await client.declareQueue("q");
  assert.equal(server.connectionCount, 1);

  await client.close();
  await connectionsDrained(server);
  assert.equal(server.connectionCount, 0);
});
