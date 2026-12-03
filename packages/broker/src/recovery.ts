// Streams a journal file and rebuilds the durable state it describes.
//
// Reads are bounded: one buffer of READ_BYTES + MAX_RECORD_BYTES, refilled as records are consumed,
// so memory does not grow with the length of history. What is retained is only the state that
// replay must produce: queues, bindings, and the messages that still have at least one queue copy
// owed (payload and the queues still owed). A message whose every copy is complete is forgotten.
//
// Damage policy (decodeRecord's distinction, applied strictly):
//   * "incomplete" at the very end of the file is a torn tail, the shape of a write cut short by a
//     crash. The scan reports where it starts; the caller truncates there.
//   * "corrupt" anywhere, including a complete final record whose checksum fails, is never skipped.
//     The scan throws JournalCorruptError naming the file offset and does not touch the file.
//   * Records that decode but contradict earlier ones (a bind to a queue never declared, a
//     completion of a copy that was never owed) are also corruption: replay would be guessing.
//
// Historical records are applied to this plain structure, not to the live broker, so they are not
// subject to today's admission limits.

import fs from "node:fs/promises";
import {
  decodeRecord,
  JOURNAL_HEADER,
  MAX_RECORD_BYTES,
  type JournalRecord,
} from "./journal-format.ts";

const READ_BYTES = 1024 * 1024;

export interface RecoveredMessage {
  readonly id: string;
  readonly payload: Uint8Array;
  /** Queues that still owe this message, in the original destination order. Never empty. */
  readonly owed: readonly string[];
}

/** Durable state, as of the last valid record. */
export interface RecoveredState {
  readonly queues: readonly string[];
  readonly bindings: ReadonlyArray<{ readonly queue: string; readonly routingKey: string }>;
  /** In publish order. */
  readonly messages: readonly RecoveredMessage[];
}

export interface TornTail {
  /** File offset where the incomplete record starts, which is the last valid boundary. */
  readonly offset: number;
  readonly discardedBytes: number;
}

/** Totals of the recovered state. Always computed; with summaryOnly it is all that is kept. */
export interface ScanSummary {
  readonly queues: number;
  readonly bindings: number;
  readonly messages: number;
  /** Queue copies still owed. */
  readonly copies: number;
  readonly payloadBytes: number;
}

export interface ScanResult {
  /** Empty `messages` when scanned with summaryOnly. */
  readonly state: RecoveredState;
  readonly summary: ScanSummary;
  readonly records: number;
  readonly fileBytes: number;
  /** Bytes up to and including the last valid record. Equals fileBytes unless there is a torn tail. */
  readonly validBytes: number;
  readonly tornTail?: TornTail;
}

export class JournalCorruptError extends Error {
  readonly file: string;
  readonly offset: number;
  readonly reason: string;
  constructor(file: string, offset: number, reason: string) {
    super(
      `${file} is damaged at byte offset ${offset}: ${reason}. ` +
        `The file was not modified and the broker will not start from it, because skipping damage could drop or resurrect messages. ` +
        `Restore the file from a backup, or move it aside to start empty.`,
    );
    this.name = "JournalCorruptError";
    this.file = file;
    this.offset = offset;
    this.reason = reason;
  }
}

/**
 * Scans `file` front to back. Throws JournalCorruptError on damage. Never modifies the file.
 * With `summaryOnly` payloads are not retained (to validate a large file without holding its backlog twice).
 */
export async function scanJournal(file: string, options: { readonly summaryOnly?: boolean } = {}): Promise<ScanResult> {
  const keepPayloads = options.summaryOnly !== true;
  const handle = await fs.open(file, "r");
  try {
    const fileBytes = (await handle.stat()).size;
    const queues = new Set<string>();
    const bindings = new Map<string, { queue: string; routingKey: string }>();
    const live = new Map<string, { payload: Uint8Array; payloadBytes: number; owed: Set<string> }>();
    let records = 0;

    // The header. A file shorter than it that is a prefix of it is a header write cut short.
    const head = Buffer.alloc(JOURNAL_HEADER.length);
    const headRead = (await handle.read(head, 0, head.length, 0)).bytesRead;
    if (headRead < JOURNAL_HEADER.length) {
      if (!head.subarray(0, headRead).equals(JOURNAL_HEADER.subarray(0, headRead))) {
        throw new JournalCorruptError(file, 0, "not a journal file (bad header)");
      }
      return finish(0, headRead === 0 ? undefined : { offset: 0, discardedBytes: headRead });
    }
    if (!head.equals(JOURNAL_HEADER)) throw new JournalCorruptError(file, 0, "not a journal file, or an unsupported format version (bad header)");

    const buffer = Buffer.allocUnsafe(READ_BYTES + MAX_RECORD_BYTES);
    let bufferStart = JOURNAL_HEADER.length; // file offset of buffer[0]
    let have = 0;
    let at = 0;
    let eof = false;

    for (;;) {
      const decoded = decodeRecord(buffer.subarray(0, have), at);
      if (decoded.status === "ok") {
        apply(decoded.record, bufferStart + at);
        records++;
        at = decoded.next;
        continue;
      }
      if (decoded.status === "corrupt") throw new JournalCorruptError(file, bufferStart + at, decoded.reason);

      // Incomplete: the file may simply continue past what has been read so far.
      if (eof) {
        const offset = bufferStart + at;
        return finish(offset, offset === fileBytes ? undefined : { offset, discardedBytes: fileBytes - offset });
      }
      buffer.copy(buffer, 0, at, have);
      bufferStart += at;
      have -= at;
      at = 0;
      const { bytesRead } = await handle.read(buffer, have, buffer.length - have, bufferStart + have);
      if (bytesRead === 0) eof = true;
      have += bytesRead;
    }

    function apply(record: JournalRecord, offset: number): void {
      const bad = (reason: string): never => {
        throw new JournalCorruptError(file, offset, reason);
      };
      switch (record.type) {
        case "declareQueue":
          queues.add(record.queue);
          return;
        case "bind":
          if (!queues.has(record.queue)) return bad(`binds queue ${JSON.stringify(record.queue)}, which was never declared`);
          bindings.set(JSON.stringify([record.routingKey, record.queue]), { queue: record.queue, routingKey: record.routingKey });
          return;
        case "publish": {
          if (live.has(record.messageId)) return bad(`message ${record.messageId} is published twice`);
          if (record.queues.length === 0 || new Set(record.queues).size !== record.queues.length) return bad("publish record has no destinations or repeats one");
          for (const queue of record.queues) if (!queues.has(queue)) return bad(`message ${record.messageId} goes to queue ${JSON.stringify(queue)}, which was never declared`);
          live.set(record.messageId, {
            payload: keepPayloads ? record.payload : new Uint8Array(0),
            payloadBytes: record.payload.byteLength,
            owed: new Set(record.queues),
          });
          return;
        }
        case "complete": {
          const message = live.get(record.messageId);
          if (message === undefined || !message.owed.delete(record.queue)) {
            return bad(`completes ${JSON.stringify(record.queue)} for message ${record.messageId}, which that queue did not owe`);
          }
          if (message.owed.size === 0) live.delete(record.messageId);
          return;
        }
      }
    }

    function finish(validBytes: number, tornTail: TornTail | undefined): ScanResult {
      let copies = 0;
      let payloadBytes = 0;
      for (const m of live.values()) {
        copies += m.owed.size;
        payloadBytes += m.payloadBytes;
      }
      const state: RecoveredState = {
        queues: [...queues],
        bindings: [...bindings.values()],
        messages: keepPayloads ? [...live].map(([id, m]) => ({ id, payload: m.payload, owed: [...m.owed] })) : [],
      };
      const summary: ScanSummary = { queues: queues.size, bindings: bindings.size, messages: live.size, copies, payloadBytes };
      return { state, summary, records, fileBytes, validBytes, ...(tornTail === undefined ? {} : { tornTail }) };
    }
  } finally {
    await handle.close();
  }
}
