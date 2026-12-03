// Recovery, damage handling, compaction, lock contention and disk headroom. Real files in temporary
// directories; the controllable file is used only to hold a sync open.
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import path from "node:path";
import { test } from "node:test";
import type { BrokerClient } from "@broker/sdk";
import type { BrokerCoreOptions } from "../src/core.ts";
import { encodeRecord, JOURNAL_FILE_NAME, JOURNAL_HEADER, type JournalRecord } from "../src/journal-format.ts";
import { Journal, JournalCorruptError, JournalLockedError, type CompactionResult, type JournalOptions } from "../src/journal.ts";
import { controllableFile, sdkClient, startBroker, tempDir } from "./support.ts";

const bytes = (value: string) => new TextEncoder().encode(value);
const text = (value: Uint8Array) => new TextDecoder().decode(value);

/** Writes a journal.log made of valid records, optionally followed by raw bytes. Returns each record's file offset. */
async function writeJournal(dir: string, records: JournalRecord[], tail: Buffer = Buffer.alloc(0)): Promise<number[]> {
  const parts: Buffer[] = [JOURNAL_HEADER];
  const offsets: number[] = [];
  let at = JOURNAL_HEADER.length;
  for (const record of records) {
    const encoded = encodeRecord(record);
    offsets.push(at);
    at += encoded.length;
    parts.push(encoded);
  }
  await fs.writeFile(path.join(dir, JOURNAL_FILE_NAME), Buffer.concat([...parts, tail]));
  return offsets;
}

const history: JournalRecord[] = [
  { type: "declareQueue", queue: "q" },
  { type: "bind", queue: "q", routingKey: "k" },
  { type: "publish", messageId: "m1", queues: ["q"], payload: bytes("one") },
  { type: "publish", messageId: "m2", queues: ["q"], payload: bytes("two") },
  { type: "complete", messageId: "m1", queue: "q" },
];

async function reopen(dir: string, limits: BrokerCoreOptions = { prefetch: 100 }, options: JournalOptions = {}) {
  const journal = await Journal.open(dir, options);
  const broker = await startBroker(limits, undefined, journal);
  return { journal, ...broker };
}

test("a torn final record is repaired and reported; any other damage refuses to start and leaves the file untouched", async () => {
  // Torn tail: the last record was cut short by a crash (so it was never confirmed).
  const torn = await tempDir();
  const partial = encodeRecord({ type: "publish", messageId: "m3", queues: ["q"], payload: bytes("never confirmed") }).subarray(0, 20);
  await writeJournal(torn, history, Buffer.from(partial));
  const validBytes = (await fs.stat(path.join(torn, JOURNAL_FILE_NAME))).size - partial.length;

  const first = await reopen(torn);
  assert.deepEqual(first.journal.recovery.tornTail, { offset: validBytes, discardedBytes: partial.length });
  assert.equal((await fs.stat(path.join(torn, JOURNAL_FILE_NAME))).size, validBytes, "truncated to the last valid boundary");
  assert.deepEqual([first.core.usage.outstandingCopies, first.core.usage.retainedPayloadBytes], [1, 3], "only m2 is owed");

  const client = await sdkClient(first.port);
  const published = await client.publish({ routingKey: "k", payload: bytes("appended after repair") });
  assert.ok(published.kind === "confirmed");
  await first.server.close();

  const second = await reopen(torn);
  assert.equal(second.journal.recovery.tornTail, undefined, "the repair left a clean file");
  assert.equal(second.core.usage.outstandingCopies, 2, "m2 and the message appended after the repair");
  await second.server.close();

  // Corruption in the middle: never skipped past.
  const middle = await tempDir();
  const offsets = await writeJournal(middle, history);
  const damaged = await fs.readFile(path.join(middle, JOURNAL_FILE_NAME));
  damaged[offsets[3]! + 12]! ^= 0xff; // inside the second publish record
  await fs.writeFile(path.join(middle, JOURNAL_FILE_NAME), damaged);
  const refused = await Journal.open(middle).then(
    () => undefined,
    (err: unknown) => err,
  );
  assert.ok(refused instanceof JournalCorruptError);
  assert.equal(refused.offset, offsets[3], "names where the damage is");
  assert.ok((await fs.readFile(path.join(middle, JOURNAL_FILE_NAME))).equals(damaged), "file untouched");
  // The lock was given back: asking again gets the same answer, not "locked".
  await assert.rejects(Journal.open(middle), JournalCorruptError);

  // A complete final record with a bad checksum is corruption, not a torn tail.
  const last = await tempDir();
  await writeJournal(last, history);
  const finalDamage = await fs.readFile(path.join(last, JOURNAL_FILE_NAME));
  finalDamage[finalDamage.length - 1]! ^= 1;
  await fs.writeFile(path.join(last, JOURNAL_FILE_NAME), finalDamage);
  await assert.rejects(Journal.open(last), JournalCorruptError);
  assert.ok((await fs.readFile(path.join(last, JOURNAL_FILE_NAME))).equals(finalDamage), "file untouched");

  // A record that decodes but contradicts history is damage too.
  const contradictory = await tempDir();
  await writeJournal(contradictory, [...history, { type: "complete", messageId: "m1", queue: "q" }]);
  await assert.rejects(Journal.open(contradictory), JournalCorruptError);
});

async function publishAll(client: BrokerClient, count: number, payload: Uint8Array): Promise<string[]> {
  const ids: string[] = [];
  for (let i = 0; i < count; i++) {
    const result = await client.publish({ routingKey: "k", payload });
    assert.ok(result.kind === "confirmed");
    ids.push(result.messageId);
  }
  return ids;
}

/** Claims and acknowledges `count` messages from a queue, returning their IDs. */
async function finish(client: BrokerClient, queue: string, count: number): Promise<string[]> {
  const ids: string[] = [];
  for (let i = 0; i < count; i++) {
    const claimed = await client.claim({ queue });
    assert.ok(claimed.kind === "delivery");
    assert.deepEqual(await client.acknowledge({ queue, deliveryId: claimed.deliveryId }), { kind: "ack_confirmed" });
    ids.push(claimed.messageId);
  }
  return ids;
}

test("compaction keeps exactly the owed copies across its cutover, frees completed history, and recovery picks the authoritative file", async () => {
  const dir = await tempDir();
  const gate = controllableFile();
  const journal = await Journal.open(dir, { wrapFile: gate.wrapFile, compactMinBytes: 0 }); // compact only when told to
  const { server, core, port } = await startBroker({ prefetch: 1000 }, undefined, journal);
  const admin = await sdkClient(port);
  const worker = await sdkClient(port);
  for (const queue of ["qa", "qb"]) {
    await admin.declareQueue(queue);
    await admin.bind({ queue, routingKey: "k" });
  }

  const big = new Uint8Array(8 * 1024).fill(7);
  const ids = await publishAll(admin, 30, big); // m1..m30 to both queues
  await finish(worker, "qa", 30); // qa completes everything
  await finish(worker, "qb", 28); // qb completes m1..m28
  const heldB = await worker.claim({ queue: "qb" }); // m29: claimed and left unacknowledged
  assert.ok(heldB.kind === "delivery" && heldB.messageId === ids[28]);
  const [m31] = await publishAll(admin, 1, bytes("m31")); // to both queues...
  await finish(admin, "qb", 1); // ...but qb finishes m30 first (FIFO), so take m31's qb copy too
  await finish(admin, "qb", 1);
  assert.equal(core.usage.outstandingCopies, 2, "m29 in qb (claimed) and m31 in qa");

  const sizeBefore = journal.fileBytes;
  assert.ok(sizeBefore > 30 * big.length, "history is on disk");
  const first = await journal.compactNow();
  assert.equal(first.generation, 1);
  assert.ok(first.bytesAfter < sizeBefore / 10, `history was released (${sizeBefore} -> ${first.bytesAfter})`);
  assert.deepEqual((await fs.readdir(dir)).filter((n) => n.startsWith("journal.") && !n.startsWith("journal.lock")), ["journal.1.log"]);
  assert.equal((await fs.stat(path.join(dir, "journal.1.log"))).size, first.bytesAfter);
  assert.deepEqual([core.usage.outstandingCopies, core.usage.retainedPayloadBytes], [2, big.length + 3], "accounting unchanged by compaction");
  const generationOne = await fs.readFile(path.join(dir, "journal.1.log"));

  // An acknowledgement whose flush is pending, and a publish arriving during the pause, are both honored.
  const hold = gate.holdNextSync();
  const ack = worker.acknowledge({ queue: "qb", deliveryId: heldB.deliveryId });
  await hold.reached;
  const compacting = journal.compactNow(); // pauses appends at once, then waits for the held flush
  const during = admin.publish({ routingKey: "k", payload: bytes("during") });
  hold.release();
  const [acked, second, duringResult] = await Promise.all([ack, compacting, during]);
  assert.deepEqual(acked, { kind: "ack_confirmed" });
  assert.equal(second.generation, 2);
  assert.ok(duringResult.kind === "confirmed");
  assert.deepEqual([core.usage.outstandingCopies, core.usage.retainedPayloadBytes], [3, 3 + 6], "m31 in qa, plus 'during' in both queues");
  await server.close();

  // Simulate a crash after the second cutover's rename but before the old file was removed, plus
  // abandoned compaction output. Recovery must use the highest generation and delete the rest.
  await fs.writeFile(path.join(dir, "journal.1.log"), generationOne);
  await fs.writeFile(path.join(dir, "journal.3.tmp"), Buffer.from("half-written replacement"));

  const restarted = await reopen(dir, { prefetch: 100, maxOutstandingCopies: 2 }); // backlog (3) exceeds the lowered budget
  assert.equal(restarted.journal.recovery.generation, 2);
  assert.deepEqual([...restarted.journal.recovery.removedFiles].sort(), ["journal.1.log", "journal.3.tmp"]);
  assert.deepEqual((await fs.readdir(dir)).filter((n) => /^journal\.(\d+\.)?(log|tmp)$/.test(n)), ["journal.2.log"]);
  assert.deepEqual([restarted.core.usage.outstandingCopies, restarted.core.usage.retainedPayloadBytes], [3, 3 + 6]);

  const client = await sdkClient(restarted.port);
  assert.deepEqual(await client.publish({ routingKey: "k", payload: bytes("x") }), { kind: "rejected", reason: "copy_budget" }, "new work is refused over the lowered budget");
  const qa = [await client.claim({ queue: "qa" }), await client.claim({ queue: "qa" })];
  const qb = await client.claim({ queue: "qb" });
  assert.ok(qa[0]!.kind === "delivery" && qa[1]!.kind === "delivery" && qb.kind === "delivery");
  assert.equal(qa[0]!.messageId, m31, "qa still owes m31, first in order");
  assert.equal(text(qa[1]!.payload), "during");
  assert.equal(qb.messageId, qa[1]!.messageId, "the same message, owed by both queues");
  assert.equal(text(qb.payload), "during");
  assert.deepEqual(await client.claim({ queue: "qb" }), { kind: "empty" }, "qb's m29 stayed complete, m30 and m31 were completed earlier");

  // Draining under the budget makes room again.
  for (const [queue, d] of [["qa", qa[0]!], ["qa", qa[1]!], ["qb", qb]] as const) {
    assert.ok(d.kind === "delivery");
    assert.deepEqual(await client.acknowledge({ queue, deliveryId: d.deliveryId }), { kind: "ack_confirmed" });
  }
  assert.equal(restarted.core.usage.outstandingCopies, 0);
  assert.ok((await client.publish({ routingKey: "k", payload: bytes("room again") })).kind === "confirmed");
});

test("automatic compaction fires on reclaimable history, and a journal that is mostly live backlog is left alone", async () => {
  const dir = await tempDir();
  const journal = await Journal.open(dir, { compactMinBytes: 16 * 1024 });
  const compactions: CompactionResult[] = [];
  journal.on("compaction", (c: CompactionResult) => compactions.push(c));
  const { port } = await startBroker({ prefetch: 1000 }, undefined, journal);
  const client = await sdkClient(port);
  await client.declareQueue("q");
  await client.bind({ queue: "q", routingKey: "k" });

  const big = new Uint8Array(8 * 1024).fill(1);
  await publishAll(client, 40, big); // 320 KiB of journal, all of it live backlog
  await finish(client, "q", 10); // ... and still mostly live
  await journal.drain();
  assert.equal(compactions.length, 0, "a journal whose size is mostly live backlog is not rewritten");

  const fired = once(journal, "compaction");
  await finish(client, "q", 30); // completed history now outweighs what is live
  await fired;
  await journal.drain();
  assert.equal(compactions.length, 1);
  assert.ok(compactions[0]!.bytesAfter < compactions[0]!.bytesBefore, "completed history was released");
});

test("simultaneous restarts after a crash cannot both take ownership", async () => {
  const dir = await tempDir();
  const dead = spawnSync(process.execPath, ["-e", ""]).pid!; // a process that is gone, so its lock is stale
  await fs.writeFile(path.join(dir, "journal.lock.1"), `${dead}:${randomUUID()}`);

  const results = await Promise.allSettled(Array.from({ length: 8 }, () => Journal.open(dir)));
  const winners = results.filter((r): r is PromiseFulfilledResult<Journal> => r.status === "fulfilled");
  assert.equal(winners.length, 1, "exactly one contender took the stale lock");
  for (const loser of results.filter((r) => r.status === "rejected")) assert.ok((loser as PromiseRejectedResult).reason instanceof JournalLockedError);
  await winners[0]!.value.close();
  await (await Journal.open(dir)).close(); // a released lock can be taken again

  // A lock naming our own pid that this process does not hold is a dead predecessor (a container's pid 1).
  const sameDir = await tempDir();
  await fs.writeFile(path.join(sameDir, "journal.lock.1"), `${process.pid}:${randomUUID()}`);
  await (await Journal.open(sameDir)).close();

  // A lock owned by a live process is respected.
  const liveDir = await tempDir();
  const other = spawn(process.execPath, ["-e", "setInterval(() => {}, 1e6)"], { stdio: "ignore" });
  try {
    await once(other, "spawn");
    await fs.writeFile(path.join(liveDir, "journal.lock.1"), `${other.pid}:${randomUUID()}`);
    await assert.rejects(Journal.open(liveDir), JournalLockedError);
  } finally {
    other.kill("SIGKILL");
  }
});

test("below the disk reserve publishes are refused while acknowledgements still drain work", async () => {
  let free = 10 * 1024 * 1024;
  const opened = await Journal.open(await tempDir(), { minFreeBytes: 1024 * 1024, freeBytes: async () => free });
  const events: string[] = [];
  opened.on("disk-low", () => events.push("low"));
  opened.on("disk-ok", () => events.push("ok"));
  const { port } = await startBroker({ prefetch: 100 }, undefined, opened);
  const client = await sdkClient(port);
  await client.declareQueue("q");
  await client.bind({ queue: "q", routingKey: "k" });
  assert.ok((await client.publish({ routingKey: "k", payload: bytes("a") })).kind === "confirmed");
  const held = await client.claim({ queue: "q" });
  assert.ok(held.kind === "delivery");

  free = 100 * 1024;
  await opened.refreshDiskSpace();
  assert.deepEqual(await client.publish({ routingKey: "k", payload: bytes("b") }), { kind: "rejected", reason: "disk_space" });
  assert.deepEqual(await client.acknowledge({ queue: "q", deliveryId: held.deliveryId }), { kind: "ack_confirmed" }, "acknowledgements still drain");

  free = 10 * 1024 * 1024;
  await opened.refreshDiskSpace();
  assert.ok((await client.publish({ routingKey: "k", payload: bytes("c") })).kind === "confirmed");
  assert.deepEqual(events, ["low", "ok"]);
});
