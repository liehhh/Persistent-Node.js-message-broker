// On-disk record format of the append-only journal (version 1).
//
// File:    HEADER, then zero or more RECORDs, back to back.
// HEADER:  8 bytes, ASCII "BRKJRNL" followed by the format version byte (0x01).
// RECORD:  [length u32 LE][crc u32 LE][type u8][fields ...]
//            length = number of bytes after the crc field (the type byte plus the fields), 1..MAX_RECORD_BODY_BYTES
//            crc    = CRC-32 (zlib) over the 4 length bytes followed by those `length` bytes
//          Strings are [u16 LE byte length][UTF-8 bytes]. Counts and payload lengths are u32 LE.
//
// Types and fields:
//   1 declareQueue  queue
//   2 bind          queue, routingKey
//   3 publish       messageId, queue count (u32), queues..., payload length (u32), payload bytes
//   4 complete      messageId, queue
//
// Only durable state lives here. Claims, delivery IDs, prefetch credit, connections and heartbeats
// are deliberately absent: after a restart they are all unknown and every copy that is not
// complete is simply ready (contract A6).
//
// Torn tails: a record is complete only if all `8 + length` bytes are present and the crc matches.
// decodeRecord() distinguishes "incomplete" (the file ends inside a record, which is what a torn
// final write looks like) from "corrupt" (enough bytes are present but they do not verify, or the
// length is impossible). Deciding what to do with either is replay's job.

import { crc32 } from "node:zlib";

export const JOURNAL_FILE_NAME = "journal.log";
export const JOURNAL_LOCK_NAME = "journal.lock";
export const JOURNAL_HEADER: Buffer = Buffer.from("BRKJRNL\u0001", "latin1");

/** length + crc */
export const RECORD_PREFIX_BYTES = 8;
/** Largest `length` field: the type byte plus fields. Bounds memory used to read one record back. */
export const MAX_RECORD_BODY_BYTES = 1024 * 1024;
/** Largest whole record on disk. */
export const MAX_RECORD_BYTES = RECORD_PREFIX_BYTES + MAX_RECORD_BODY_BYTES;

const TYPE_DECLARE = 1;
const TYPE_BIND = 2;
const TYPE_PUBLISH = 3;
const TYPE_COMPLETE = 4;

export type JournalRecord =
  | { readonly type: "declareQueue"; readonly queue: string }
  | { readonly type: "bind"; readonly queue: string; readonly routingKey: string }
  | { readonly type: "publish"; readonly messageId: string; readonly queues: readonly string[]; readonly payload: Uint8Array }
  | { readonly type: "complete"; readonly messageId: string; readonly queue: string };

export class RecordTooLargeError extends RangeError {
  readonly bytes: number;
  constructor(bytes: number) {
    super(`journal record would be ${bytes} bytes; the limit is ${MAX_RECORD_BYTES}`);
    this.name = "RecordTooLargeError";
    this.bytes = bytes;
  }
}

const str = (value: string) => 2 + Buffer.byteLength(value, "utf8");

/** Encoded size of a publish record, including every destination name. Use it to refuse before reserving anything. */
export function publishRecordBytes(messageId: string, queues: readonly string[], payloadBytes: number): number {
  let fields = str(messageId) + 4 + 4 + payloadBytes;
  for (const queue of queues) fields += str(queue);
  return RECORD_PREFIX_BYTES + 1 + fields;
}

/** Encoded size in bytes of a record, without encoding it. */
export function encodedRecordBytes(record: JournalRecord): number {
  return sizeOf(record);
}

function sizeOf(record: JournalRecord): number {
  switch (record.type) {
    case "declareQueue":
      return RECORD_PREFIX_BYTES + 1 + str(record.queue);
    case "bind":
      return RECORD_PREFIX_BYTES + 1 + str(record.queue) + str(record.routingKey);
    case "complete":
      return RECORD_PREFIX_BYTES + 1 + str(record.messageId) + str(record.queue);
    case "publish":
      return publishRecordBytes(record.messageId, record.queues, record.payload.byteLength);
  }
}

/** Encodes one record into a single buffer. Throws RecordTooLargeError before allocating if it would exceed the limit. */
export function encodeRecord(record: JournalRecord): Buffer {
  const total = sizeOf(record);
  if (total > MAX_RECORD_BYTES) throw new RecordTooLargeError(total);
  const out = Buffer.allocUnsafe(total);
  out.writeUInt32LE(total - RECORD_PREFIX_BYTES, 0);
  let at = RECORD_PREFIX_BYTES;
  const putString = (value: string) => {
    const bytes = Buffer.byteLength(value, "utf8");
    if (bytes > 0xffff) throw new RangeError("string too long for a journal record");
    out.writeUInt16LE(bytes, at);
    at += 2;
    at += out.write(value, at, "utf8");
  };

  switch (record.type) {
    case "declareQueue":
      out[at++] = TYPE_DECLARE;
      putString(record.queue);
      break;
    case "bind":
      out[at++] = TYPE_BIND;
      putString(record.queue);
      putString(record.routingKey);
      break;
    case "complete":
      out[at++] = TYPE_COMPLETE;
      putString(record.messageId);
      putString(record.queue);
      break;
    case "publish":
      out[at++] = TYPE_PUBLISH;
      putString(record.messageId);
      out.writeUInt32LE(record.queues.length, at);
      at += 4;
      for (const queue of record.queues) putString(queue);
      out.writeUInt32LE(record.payload.byteLength, at);
      at += 4;
      out.set(record.payload, at);
      at += record.payload.byteLength;
      break;
  }
  out.writeUInt32LE(checksum(out), 4);
  return out;
}

function checksum(record: Uint8Array): number {
  return crc32(record.subarray(RECORD_PREFIX_BYTES), crc32(record.subarray(0, 4)));
}

export type DecodeResult =
  | { readonly status: "ok"; readonly record: JournalRecord; /** Offset just past this record. */ readonly next: number }
  /** The buffer ends inside a record: how a torn final write looks. */
  | { readonly status: "incomplete" }
  | { readonly status: "corrupt"; readonly reason: string };

/** Decodes the record starting at `offset` of `data` (which starts after the file header). Never throws. */
export function decodeRecord(data: Uint8Array, offset = 0): DecodeResult {
  const view = Buffer.from(data.buffer, data.byteOffset, data.byteLength);
  if (view.length - offset < RECORD_PREFIX_BYTES) return { status: "incomplete" };
  const length = view.readUInt32LE(offset);
  if (length < 1 || length > MAX_RECORD_BODY_BYTES) return { status: "corrupt", reason: `impossible record length ${length}` };
  const end = offset + RECORD_PREFIX_BYTES + length;
  if (view.length < end) return { status: "incomplete" };

  const bytes = view.subarray(offset, end);
  if (bytes.readUInt32LE(4) !== checksum(bytes)) return { status: "corrupt", reason: "checksum mismatch" };

  try {
    return { status: "ok", record: parseBody(bytes), next: end };
  } catch (err) {
    return { status: "corrupt", reason: err instanceof Error ? err.message : String(err) };
  }
}

function parseBody(bytes: Buffer): JournalRecord {
  let at = RECORD_PREFIX_BYTES;
  const need = (n: number) => {
    if (at + n > bytes.length) throw new RangeError("field runs past the end of the record");
  };
  const getString = (): string => {
    need(2);
    const n = bytes.readUInt16LE(at);
    at += 2;
    need(n);
    const value = bytes.toString("utf8", at, at + n);
    at += n;
    return value;
  };
  const getU32 = (): number => {
    need(4);
    const n = bytes.readUInt32LE(at);
    at += 4;
    return n;
  };

  const type = bytes[at++];
  let record: JournalRecord;
  switch (type) {
    case TYPE_DECLARE:
      record = { type: "declareQueue", queue: getString() };
      break;
    case TYPE_BIND: {
      const queue = getString();
      record = { type: "bind", queue, routingKey: getString() };
      break;
    }
    case TYPE_COMPLETE: {
      const messageId = getString();
      record = { type: "complete", messageId, queue: getString() };
      break;
    }
    case TYPE_PUBLISH: {
      const messageId = getString();
      const count = getU32();
      if (count > bytes.length) throw new RangeError("destination count exceeds the record size");
      const queues: string[] = [];
      for (let i = 0; i < count; i++) queues.push(getString());
      const payloadLength = getU32();
      need(payloadLength);
      const payload = new Uint8Array(bytes.subarray(at, at + payloadLength));
      at += payloadLength;
      record = { type: "publish", messageId, queues, payload };
      break;
    }
    default:
      throw new RangeError(`unknown record type ${type}`);
  }
  if (at !== bytes.length) throw new RangeError("trailing bytes inside a record");
  return record;
}
