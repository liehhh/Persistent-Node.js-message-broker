// Durable mode. A controllable file stands in for the disk so each test can hold a flush open and
// look at the broker while it is waiting; nothing here sleeps. One test uses a real broker process
// and the real file.
import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import fs from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { BrokerClient, ConnectionClosedError } from "@broker/sdk";
import { decodeRecord, encodeRecord, JOURNAL_FILE_NAME, JOURNAL_HEADER, MAX_RECORD_BYTES, publishRecordBytes, type JournalRecord } from "../src/journal-format.ts";
import { Journal, JournalError, JournalLockedError } from "../src/journal.ts";
import { connectionsDownTo, controllableFile, openJournal, sdkClient, startBroker, tempDir } from "./support.ts";

const bytes = (value: string) => new TextEncoder().encode(value);
const text = (value: Uint8Array) => new TextDecoder().decode(value);

/** A durable broker with queues already declared and bound to routing key "k" (those writes are done and synced). */
async function durableBroker(queues: string[], limits: { maxOutstandingCopies?: number } = {}) {
  const gate = controllableFile();
  const { journal, dir } = await openJournal({ wrapFile: gate.wrapFile });
  const { server, core, port } = await startBroker({ prefetch: 100, ...limits }, undefined, journal);
  const admin = await sdkClient(port);
  for (const queue of queues) {
    assert.deepEqual(await admin.declareQueue(queue), { durable: true });
    assert.deepEqual(await admin.bind({ queue, routingKey: "k" }), { durable: true });
  }
  return { gate, journal, dir, server, core, port, admin };
}

function trackSettled<T>(promise: Promise<T>) {
  const state = { settled: false };
  promise.then(
    () => (state.settled = true),
    () => (state.settled = true),
  );
  return state;
}

test("a held flush gives no early confirmation or delivery, concurrent publishes respect the budget, and the sync releases results", async () => {
  const { gate, core, port, admin } = await durableBroker(["q"], { maxOutstandingCopies: 2 });
  const producerA = admin;
  const producerB = await sdkClient(port);
  const worker = await sdkClient(port);

  const hold = gate.holdNextSync();
  const first = producerA.publish({ routingKey: "k", payload: bytes("one") });
  const firstState = trackSettled(first);
  await hold.reached; // the first record is written; its sync is blocked

  // Same connection, so the broker sees them in this order: the second takes the last copy of
  // budget and waits behind the held flush; the third is refused at once, with nothing recorded.
  const second = producerB.publish({ routingKey: "k", payload: bytes("two") });
  const secondState = trackSettled(second);
  const third = await producerB.publish({ routingKey: "k", payload: bytes("three") });
  assert.deepEqual(third, { kind: "rejected", reason: "copy_budget" });

  assert.deepEqual(await worker.claim({ queue: "q" }), { kind: "empty" }, "nothing is delivered before it is durable");
  assert.equal(firstState.settled || secondState.settled, false, "nothing is confirmed before the sync");
  assert.equal(core.usage.outstandingCopies, 2, "pending publishes already hold budget");

  hold.release();
  const [a, b] = await Promise.all([first, second]);
  assert.ok(a.kind === "confirmed" && b.kind === "confirmed");
  assert.equal(core.usage.outstandingCopies, 2);

  const one = await worker.claim({ queue: "q" });
  const two = await worker.claim({ queue: "q" });
  assert.ok(one.kind === "delivery" && two.kind === "delivery");
  assert.deepEqual([one.messageId, text(one.payload)], [a.messageId, "one"]);
  assert.deepEqual([two.messageId, text(two.payload)], [b.messageId, "two"]);
});

test("a worker that disconnects while its acknowledgement flushes completes exactly that queue copy", async () => {
  const { gate, server, core, port, admin } = await durableBroker(["qa", "qb"]);
  const workerA = await sdkClient(port);
  const workerB = await sdkClient(port);
  const survivor = await sdkClient(port);

  const published = await admin.publish({ routingKey: "k", payload: bytes("shared") });
  assert.ok(published.kind === "confirmed");
  assert.deepEqual(published.queues, ["qa", "qb"]);
  const onA = await workerA.claim({ queue: "qa" });
  const onB = await workerB.claim({ queue: "qb" });
  assert.ok(onA.kind === "delivery" && onB.kind === "delivery");

  const hold = gate.holdNextSync();
  const ack = workerA.acknowledge({ queue: "qa", deliveryId: onA.deliveryId });
  const ackOutcome = assert.rejects(ack, (err: unknown) => err instanceof ConnectionClosedError && err.outcome === "unknown");
  await hold.reached;
  await workerA.close();
  await connectionsDownTo(server, 3); // admin, workerB, survivor remain: the close path has run

  // While the flush is pending the copy is neither complete nor requeued.
  assert.deepEqual(await survivor.claim({ queue: "qa" }), { kind: "empty" }, "not requeued by the disconnect");
  assert.equal(core.usage.outstandingCopies, 2);
  assert.equal(core.usage.deliveriesInFlight, 2);

  hold.release();
  await ackOutcome;
  // Anything the broker flushes afterwards lands after the acknowledgement was applied.
  const next = await admin.publish({ routingKey: "k", payload: bytes("later") });
  assert.ok(next.kind === "confirmed");

  assert.equal(core.usage.outstandingCopies, 3, "qa's copy released once: qb's old copy plus the two new ones");
  assert.equal(core.usage.retainedPayloadBytes, bytes("shared").length + bytes("later").length, "the payload stays for qb's copy");
  const again = await survivor.claim({ queue: "qa" });
  assert.ok(again.kind === "delivery");
  assert.equal(again.messageId, next.messageId, "the completed qa copy of the first message is never redelivered");
  assert.deepEqual(await survivor.claim({ queue: "qa" }), { kind: "empty" });

  // qb's copy is independent and still held by its own worker, which can complete it.
  assert.deepEqual(await workerB.acknowledge({ queue: "qb", deliveryId: onB.deliveryId }), { kind: "ack_confirmed" });
  assert.equal(core.usage.retainedPayloadBytes, bytes("later").length);
  assert.equal(core.usage.outstandingCopies, 2);
});

test("a second acknowledgement while the first is flushing is answered once, from the same completion", async () => {
  const { gate, core, port, admin } = await durableBroker(["q"]);
  const worker = await sdkClient(port);
  assert.ok((await admin.publish({ routingKey: "k", payload: bytes("x") })).kind === "confirmed");
  const held = await worker.claim({ queue: "q" });
  assert.ok(held.kind === "delivery");

  const hold = gate.holdNextSync();
  const first = worker.acknowledge({ queue: "q", deliveryId: held.deliveryId });
  await hold.reached;
  const second = worker.acknowledge({ queue: "q", deliveryId: held.deliveryId });
  hold.release();

  assert.deepEqual(await Promise.all([first, second]), [{ kind: "ack_confirmed" }, { kind: "ack_confirmed" }]);
  assert.equal(core.usage.outstandingCopies, 0, "capacity released once");
  assert.deepEqual(await worker.acknowledge({ queue: "q", deliveryId: held.deliveryId }), { kind: "stale" });
});

test("a failed sync confirms nothing, closes connections without claiming the outcome, and stops serving", async () => {
  const { gate, journal, server, core, port, admin } = await durableBroker(["q"]);
  const other = await sdkClient(port);

  const hold = gate.holdNextSync();
  const publish = admin.publish({ routingKey: "k", payload: bytes("maybe") });
  const publishOutcome = assert.rejects(publish, (err: unknown) => err instanceof ConnectionClosedError && err.outcome === "unknown");
  await hold.reached; // the bytes are written; whether they survive is now unknowable
  const queued = other.publish({ routingKey: "k", payload: bytes("behind") });
  const queuedOutcome = assert.rejects(queued, ConnectionClosedError);

  const failure = once(server, "storage-failure");
  hold.fail(new Error("disk on fire"));
  const [error] = (await failure) as [JournalError];
  await Promise.all([publishOutcome, queuedOutcome, other.closed]);

  assert.equal(error.outcome, "unknown", "the broker does not claim the record is absent");
  assert.equal(journal.failure, error);
  await assert.rejects(BrokerClient.connect({ port }), { code: "ECONNREFUSED" });
  assert.deepEqual(core.claim({ queue: "q", consumer: "probe" }), { kind: "empty" }, "the unconfirmed message was never exposed");
  await assert.rejects(journal.append(Buffer.alloc(1)), (err: unknown) => err instanceof JournalError && err.outcome === "not-written");
});

test("short writes are continued, and a write that fails is a failure rather than a silent loss", async () => {
  const gate = controllableFile();
  gate.maxWriteBytes = 3;
  const { journal, dir } = await openJournal({ wrapFile: gate.wrapFile });
  const records: JournalRecord[] = [
    { type: "declareQueue", queue: "q" },
    { type: "publish", messageId: "m1", queues: ["q"], payload: bytes("a payload longer than three bytes") },
  ];
  for (const record of records) await journal.append(encodeRecord(record));

  gate.failNextWrite(new Error("EIO"));
  await assert.rejects(journal.append(encodeRecord({ type: "complete", messageId: "m1", queue: "q" })), (err: unknown) => err instanceof JournalError && err.outcome === "unknown");
  await journal.close();

  const file = await fs.readFile(path.join(dir, JOURNAL_FILE_NAME));
  assert.ok(file.subarray(0, JOURNAL_HEADER.length).equals(JOURNAL_HEADER));
  let at = JOURNAL_HEADER.length;
  for (const expected of records) {
    const decoded = decodeRecord(file, at);
    assert.ok(decoded.status === "ok");
    assert.deepEqual(decoded.record, expected);
    at = decoded.next;
  }
  assert.equal(at, file.length, "nothing but the two complete records is on disk");
});

test("record format: torn and damaged records are told apart, and the size check matches the encoder", async () => {
  const record = encodeRecord({ type: "publish", messageId: "0".repeat(36), queues: ["a", "bb"], payload: bytes("data") });
  assert.equal(record.length, publishRecordBytes("0".repeat(36), ["a", "bb"], 4));

  for (const cut of [0, 3, 8, record.length - 1]) assert.deepEqual(decodeRecord(record.subarray(0, cut)), { status: "incomplete" });
  const flipped = Buffer.from(record);
  flipped[flipped.length - 1]! ^= 1;
  assert.equal(decodeRecord(flipped).status, "corrupt");

  const many = Array.from({ length: Math.ceil(MAX_RECORD_BYTES / 200) }, (_, i) => `q${i}`.padEnd(200, "x"));
  assert.ok(publishRecordBytes("0".repeat(36), many, 1) > MAX_RECORD_BYTES);
  assert.throws(() => encodeRecord({ type: "publish", messageId: "m", queues: many, payload: bytes("") }), RangeError);
});

test("two journals cannot share a data directory", async () => {
  const dir = await tempDir();
  const first = await Journal.open(dir);
  await assert.rejects(Journal.open(dir), JournalLockedError);
  await first.close();
  await (await Journal.open(dir)).close(); // released on close; a journal holding only its header may be reopened
});

test("real broker process: confirmed work survives a kill and a TCP restart on the same directory", async () => {
  const dir = await tempDir();
  const main = fileURLToPath(new URL("../src/main.ts", import.meta.url));
  const running: ChildProcess[] = [];
  const start = async (): Promise<{ child: ChildProcess; port: number; output: () => string }> => {
    const child = spawn(process.execPath, [main, "--port", "0", "--data-dir", dir], { stdio: ["ignore", "pipe", "pipe"] });
    running.push(child);
    let out = "";
    const port = await new Promise<number>((resolve, reject) => {
      child.stdout!.on("data", (chunk: Buffer) => {
        out += chunk.toString();
        const match = /broker listening host=\S+ port=(\d+)/.exec(out);
        if (match) resolve(Number(match[1]));
      });
      child.stderr!.on("data", (chunk: Buffer) => (out += chunk.toString()));
      child.once("exit", (code) => reject(new Error(`broker exited with ${code} before it was ready: ${out}`)));
    });
    return { child, port, output: () => out };
  };

  try {
    const first = await start();
    const producer = await BrokerClient.connect({ port: first.port });
    for (const queue of ["qa", "qb"]) {
      assert.deepEqual(await producer.declareQueue(queue), { durable: true });
      assert.deepEqual(await producer.bind({ queue, routingKey: "orders.new" }), { durable: true });
    }
    const confirmed = await producer.publish({ routingKey: "orders.new", payload: bytes("payload \u00e9") });
    assert.ok(confirmed.kind === "confirmed");

    // A is delivered and acknowledged durably. B is delivered to a worker that never acknowledges.
    const workerA = await BrokerClient.connect({ port: first.port });
    const onA = await workerA.claim({ queue: "qa" });
    assert.ok(onA.kind === "delivery");
    assert.deepEqual(await workerA.acknowledge({ queue: "qa", deliveryId: onA.deliveryId }), { kind: "ack_confirmed" });
    const workerB = await BrokerClient.connect({ port: first.port });
    const onB = await workerB.claim({ queue: "qb" });
    assert.ok(onB.kind === "delivery");

    first.child.kill("SIGKILL"); // abrupt: no shutdown path runs, and the lock is left behind
    await once(first.child, "exit");
    for (const client of [producer, workerA, workerB]) client.close().catch(() => {});

    // The file holds the complete confirmed publish with both destinations, and A's completion.
    const file = await fs.readFile(path.join(dir, JOURNAL_FILE_NAME));
    assert.ok(file.subarray(0, JOURNAL_HEADER.length).equals(JOURNAL_HEADER));
    const found: JournalRecord[] = [];
    for (let at = JOURNAL_HEADER.length; at < file.length; ) {
      const decoded = decodeRecord(file, at);
      assert.ok(decoded.status === "ok", `record at ${at} is ${decoded.status}`);
      found.push(decoded.record);
      at = decoded.next;
    }
    assert.deepEqual(found.map((r) => r.type), ["declareQueue", "bind", "declareQueue", "bind", "publish", "complete"]);
    const published = found[4]!;
    assert.ok(published.type === "publish");
    assert.deepEqual([published.messageId, published.queues, text(published.payload)], [confirmed.messageId, ["qa", "qb"], "payload \u00e9"]);

    // Restart on the same directory (taking over the dead broker's lock).
    const second = await start();
    assert.match(second.output(), /recovered generation 0: 6 records, 1 messages with 1 queue copies/);
    const client = await BrokerClient.connect({ port: second.port });
    assert.deepEqual(await client.claim({ queue: "qa" }), { kind: "empty" }, "A's completed copy is not redelivered");
    const again = await client.claim({ queue: "qb" });
    assert.ok(again.kind === "delivery");
    assert.equal(again.messageId, confirmed.messageId, "same stable message ID");
    assert.notEqual(again.deliveryId, onB.deliveryId, "fresh delivery ID");
    assert.equal(text(again.payload), "payload \u00e9");
    assert.deepEqual(await client.acknowledge({ queue: "qb", deliveryId: onB.deliveryId }), { kind: "stale" }, "the old attempt is dead");

    // Durable writes keep working after recovery.
    const next = await client.publish({ routingKey: "orders.new", payload: bytes("after restart") });
    assert.ok(next.kind === "confirmed" && next.messageId !== confirmed.messageId);
    assert.deepEqual(await client.acknowledge({ queue: "qb", deliveryId: again.deliveryId }), { kind: "ack_confirmed" });
    await client.close();
  } finally {
    for (const child of running) child.kill("SIGKILL");
  }
});
