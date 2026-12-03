// Single-writer append-only journal: group commit, recovery on open, compaction, disk headroom.
//
// One Journal owns one data directory: it holds the directory lock (journal-files.ts), appends to the
// authoritative journal file, and is the only thing that writes there. append() resolves only after
// the record's bytes were written AND the file was synced, so "resolved" is what the broker means by
// durable.
//
// OPEN = RECOVER. open() takes the lock, picks the authoritative file (highest generation), streams
// and validates it (recovery.ts), repairs a torn tail by truncating and syncing, and only then
// removes leftovers (abandoned .tmp files, older generations). The rebuilt state is handed to the
// caller via takeRecovered(); the file is not written during replay. A damaged file makes open()
// reject and is left untouched.
//
// GROUP COMMIT, without timers: the first append on an idle journal starts a flush on the next
// event-loop turn (so appends made in the same turn share it); appends that arrive while a flush is
// running are written together by the next one. A lone append never waits for company. Batches and
// the queue of unwritten bytes are bounded; callers wait (append() stays pending) when it is full.
//
// FAILURE: if a write or sync throws, the journal is dead. Records of the failed batch might be
// fully, partly or not at all on disk, so they reject with outcome "unknown". Records never written
// reject with "not-written". Every later append rejects. The file is left as it is.
//
// COMPACTION: rewrites the live state into a new generation so completed history stops using disk.
//   1. Pause: new appends wait (they are not lost, just held; the pause is the cost of compaction).
//   2. Quiesce: flush everything already queued. After this the durable state cannot change, so the
//      owner's snapshot can be streamed lazily while paused.
//   3. Write `journal.<n+1>.tmp`, sync it, re-scan it and check it describes exactly the state that
//      was written.
//   4. Cutover: rename tmp -> `journal.<n+1>.log` (a name that did not exist; atomic everywhere),
//      sync the directory. From this instant the new file is authoritative (highest generation).
//   5. Switch writes to the new file, then delete the old one (best effort; recovery deletes it
//      otherwise).
// A crash before step 4's rename leaves the old journal authoritative and a .tmp that recovery
// deletes. A crash after it leaves two complete journals, and recovery uses the higher generation.
// Any failure before the rename deletes the tmp file, keeps the old journal, and is reported.
//
// DISK HEADROOM: free space is sampled (statfs) at open, periodically, and after flushes. While
// free space minus unsynced bytes is below `minFreeBytes`, acceptingPublishes is false and the
// broker refuses new publishes (definite `rejected`, nothing recorded). Acknowledgements are not
// refused, since they are what lets work drain and compaction reclaim space.

import { EventEmitter } from "node:events";
import fs from "node:fs/promises";
import path from "node:path";
import { acquireDirectoryLock, isTempFileName, journalFileName, parseJournalFileName, syncDirectory, tempFileName, type DirectoryLock } from "./journal-files.ts";
import { encodeRecord, JOURNAL_HEADER, MAX_RECORD_BYTES, type JournalRecord } from "./journal-format.ts";
import { scanJournal, type RecoveredState, type TornTail } from "./recovery.ts";

export { JournalLockedError } from "./journal-files.ts";
export { JournalCorruptError } from "./recovery.ts";

export const DEFAULT_MAX_PENDING_BYTES = 16 * 1024 * 1024;
export const DEFAULT_MAX_BATCH_BYTES = 4 * 1024 * 1024;
export const DEFAULT_MAX_BATCH_RECORDS = 512;
/** Journals smaller than this are never compacted automatically. */
export const DEFAULT_COMPACT_MIN_BYTES = 16 * 1024 * 1024;
/** Publishes are refused while free disk space minus unsynced bytes is below this. */
export const DEFAULT_MIN_FREE_BYTES = 64 * 1024 * 1024;
/** Automatic compaction needs at least this share of the journal to be reclaimable history. */
export const COMPACT_RECLAIMABLE_RATIO = 0.5;
const DEFAULT_DISK_CHECK_INTERVAL_MS = 1000;
const MIN_DISK_RECHECK_MS = 250;
const COMPACTION_CHUNK_BYTES = 1024 * 1024;

/** Minimal file surface the journal needs. Tests wrap it to hold, fail or shorten operations. */
export interface JournalFile {
  /** Writes some prefix of data[offset..] and returns how many bytes it took. May be fewer than requested. */
  write(data: Uint8Array, offset: number): Promise<number>;
  sync(): Promise<void>;
  close(): Promise<void>;
}

export interface JournalOptions {
  readonly maxPendingBytes?: number;
  readonly maxBatchBytes?: number;
  readonly maxBatchRecords?: number;
  /** Automatic compaction threshold in bytes (see COMPACT_RECLAIMABLE_RATIO). 0 disables it. Default 16 MiB. */
  readonly compactMinBytes?: number;
  /** Disk reserve in bytes below which publishes are refused. 0 disables the check. Default 64 MiB. */
  readonly minFreeBytes?: number;
  /** Free bytes available to this process on the data directory's filesystem. Default: fs.statfs. */
  readonly freeBytes?: () => Promise<number>;
  readonly diskCheckIntervalMs?: number;
  /** Wraps every file the journal appends to, after its header is in place. For tests: barriers, failures, short writes. */
  readonly wrapFile?: (file: JournalFile) => JournalFile;
}

export class JournalError extends Error {
  /**
   * "unknown": the record's bytes may already be on disk, so the operation may or may not survive
   * a restart. "not-written": the journal never wrote it.
   */
  readonly outcome: "unknown" | "not-written";
  constructor(outcome: "unknown" | "not-written", message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "JournalError";
    this.outcome = outcome;
  }
}

/** What open() found and did. */
export interface RecoveryReport {
  readonly generation: number;
  readonly records: number;
  readonly fileBytes: number;
  /** Queue copies and payload bytes the recovered backlog holds. */
  readonly messages: number;
  readonly copies: number;
  readonly payloadBytes: number;
  /** A torn final record was cut off: where it began and how much was discarded. */
  readonly tornTail?: TornTail;
  /** Leftover files deleted after the authoritative journal validated (abandoned compactions, older generations). */
  readonly removedFiles: readonly string[];
}

/** How the journal reaches the owner's durable state for compaction. */
export interface JournalState {
  /** Records reproducing the durable state. Called while appends are paused; may be lazy. */
  snapshot(): Iterable<JournalRecord>;
  /** Size a freshly compacted journal would have. Used by the automatic trigger. */
  liveBytes(): number;
}

export interface CompactionResult {
  readonly generation: number;
  readonly bytesBefore: number;
  readonly bytesAfter: number;
  /** How long appends were held. */
  readonly pausedMs: number;
}

interface Entry {
  readonly record: Buffer;
  readonly resolve: () => void;
  readonly reject: (error: Error) => void;
}

class RealFile implements JournalFile {
  readonly #handle: fs.FileHandle;
  constructor(handle: fs.FileHandle) {
    this.#handle = handle;
  }
  async write(data: Uint8Array, offset: number): Promise<number> {
    return (await this.#handle.write(data, offset, data.byteLength - offset, null)).bytesWritten;
  }
  sync(): Promise<void> {
    return this.#handle.sync();
  }
  close(): Promise<void> {
    return this.#handle.close();
  }
}

/** Writes all of data, continuing after short writes. A write that makes no progress is an error. */
async function writeAll(file: JournalFile, data: Uint8Array): Promise<void> {
  let offset = 0;
  while (offset < data.byteLength) {
    const written = await file.write(data, offset);
    if (!Number.isInteger(written) || written <= 0) throw new Error("journal write made no progress");
    offset += written;
  }
}

const idle = () => new Promise<void>((resolve) => setImmediate(resolve));

/**
 * Events: "failure" (once, JournalError): a write or sync failed, the journal is dead.
 * "compaction" (CompactionResult), "compaction-failure" (Error): the old journal is intact.
 * "disk-low" / "disk-ok" (free bytes): publishing is being refused / allowed again.
 * "disk-check-failure" (Error): free space cannot be read, so the headroom protection is off.
 */
export class Journal extends EventEmitter {
  readonly #dir: string;
  readonly #lock: DirectoryLock;
  readonly #options: JournalOptions;
  readonly #maxPendingBytes: number;
  readonly #maxBatchBytes: number;
  readonly #maxBatchRecords: number;
  readonly #compactMinBytes: number;
  readonly #minFreeBytes: number;
  readonly #readFree: () => Promise<number>;

  #file: JournalFile;
  #generation: number;
  #fileBytes: number;
  #recovered: RecoveredState | undefined;
  readonly recovery: RecoveryReport;

  #queue: Entry[] = [];
  #pendingBytes = 0;
  #flushing = false;
  #failure: JournalError | undefined;
  #closing: Promise<void> | undefined;
  #spaceWaiters: Array<() => void> = [];
  #idleWaiters: Array<() => void> = [];

  #state: JournalState | undefined;
  #paused = false;
  #resumeWaiters: Array<() => void> = [];
  #compaction: Promise<CompactionResult> | undefined;
  #nextAutoCompactionBytes = 0;
  #sizeAfterCompaction = 0;

  #freeBytes: number | undefined;
  #diskLow = false;
  #diskChecking = false;
  #lastDiskCheck = 0;
  #diskTimer: NodeJS.Timeout | undefined;
  #diskCheckFailed = false;

  private constructor(init: {
    dir: string;
    lock: DirectoryLock;
    file: JournalFile;
    generation: number;
    fileBytes: number;
    recovered: RecoveredState;
    recovery: RecoveryReport;
    options: JournalOptions;
  }) {
    super();
    const { options } = init;
    this.#dir = init.dir;
    this.#lock = init.lock;
    this.#file = init.file;
    this.#generation = init.generation;
    this.#fileBytes = init.fileBytes;
    this.#sizeAfterCompaction = init.fileBytes;
    this.#recovered = init.recovered;
    this.recovery = init.recovery;
    this.#options = options;
    this.#maxPendingBytes = Math.max(options.maxPendingBytes ?? DEFAULT_MAX_PENDING_BYTES, MAX_RECORD_BYTES);
    this.#maxBatchBytes = Math.max(options.maxBatchBytes ?? DEFAULT_MAX_BATCH_BYTES, MAX_RECORD_BYTES);
    this.#maxBatchRecords = Math.max(options.maxBatchRecords ?? DEFAULT_MAX_BATCH_RECORDS, 1);
    this.#compactMinBytes = options.compactMinBytes ?? DEFAULT_COMPACT_MIN_BYTES;
    this.#minFreeBytes = options.minFreeBytes ?? DEFAULT_MIN_FREE_BYTES;
    this.#readFree =
      options.freeBytes ??
      (async () => {
        const stats = await fs.statfs(init.dir);
        return Number(stats.bavail) * Number(stats.bsize);
      });
  }

  /**
   * Takes the directory's lock, recovers, and opens the authoritative journal for appending.
   * Rejects with JournalLockedError (another broker, or ownership cannot be established) or
   * JournalCorruptError (the journal is damaged; it was not modified).
   */
  static async open(dataDir: string, options: JournalOptions = {}): Promise<Journal> {
    await fs.mkdir(dataDir, { recursive: true });
    const lock = await acquireDirectoryLock(dataDir);
    let file: RealFile | undefined;
    try {
      const names = await fs.readdir(dataDir);
      const generations = names.map(parseJournalFileName).filter((g): g is number => g !== undefined).sort((a, b) => a - b);
      const generation = generations.at(-1) ?? 0;
      const filePath = path.join(dataDir, journalFileName(generation));

      // The highest generation is authoritative. Validate it before changing anything on disk.
      const scan =
        generations.length === 0
          ? {
              state: { queues: [], bindings: [], messages: [] } as RecoveredState,
              summary: { queues: 0, bindings: 0, messages: 0, copies: 0, payloadBytes: 0 },
              records: 0,
              fileBytes: 0,
              validBytes: 0,
              tornTail: undefined,
            }
          : await scanJournal(filePath);

      if (scan.tornTail !== undefined) {
        const handle = await fs.open(filePath, "r+");
        try {
          await handle.truncate(scan.validBytes);
          await handle.sync();
        } finally {
          await handle.close();
        }
      }

      const removedFiles: string[] = [];
      for (const name of names) {
        const gen = parseJournalFileName(name);
        if (isTempFileName(name) || (gen !== undefined && gen < generation)) {
          await fs.rm(path.join(dataDir, name), { force: true });
          removedFiles.push(name);
        }
      }

      file = new RealFile(await fs.open(filePath, "a"));
      if (scan.validBytes === 0) {
        await writeAll(file, JOURNAL_HEADER);
        await file.sync();
      }
      await syncDirectory(dataDir);

      const recovery: RecoveryReport = {
        generation,
        records: scan.records,
        fileBytes: scan.fileBytes,
        messages: scan.summary.messages,
        copies: scan.summary.copies,
        payloadBytes: scan.summary.payloadBytes,
        ...(scan.tornTail === undefined ? {} : { tornTail: scan.tornTail }),
        removedFiles,
      };
      const journal = new Journal({
        dir: dataDir,
        lock,
        file: options.wrapFile ? options.wrapFile(file) : file,
        generation,
        fileBytes: Math.max(scan.validBytes, JOURNAL_HEADER.length),
        recovered: scan.state,
        recovery,
        options,
      });
      journal.#startDiskMonitor();
      await journal.refreshDiskSpace();
      return journal;
    } catch (err) {
      await file?.close().catch(() => {});
      await lock.release().catch(() => {});
      throw err;
    }
  }

  /** The state recovered from disk, once. The owner must load it before serving anything. */
  takeRecovered(): RecoveredState | undefined {
    const state = this.#recovered;
    this.#recovered = undefined;
    return state;
  }

  /** Lets the journal read the owner's durable state, which compaction needs. */
  attachState(state: JournalState): void {
    this.#state = state;
  }

  /** Bytes appended but not yet confirmed durable. */
  get pendingBytes(): number {
    return this.#pendingBytes;
  }

  /** Current size of the authoritative journal file. */
  get fileBytes(): number {
    return this.#fileBytes;
  }

  /** Generation of the authoritative journal file (0 is journal.log). */
  get generation(): number {
    return this.#generation;
  }

  /** Set once a write or sync failed. The journal accepts nothing after that. */
  get failure(): JournalError | undefined {
    return this.#failure;
  }

  /**
   * False while free disk space minus unsynced bytes is below the reserve. New publishes should
   * then be refused; acknowledgements should not.
   */
  get acceptingPublishes(): boolean {
    return this.#minFreeBytes === 0 || this.#freeBytes === undefined || this.#freeBytes - this.#pendingBytes >= this.#minFreeBytes;
  }

  /** Samples free disk space now. Failures turn the protection off (and are reported once) rather than blocking work. */
  async refreshDiskSpace(): Promise<void> {
    if (this.#minFreeBytes === 0 || this.#diskChecking) return;
    this.#diskChecking = true;
    this.#lastDiskCheck = performance.now();
    try {
      this.#freeBytes = await this.#readFree();
      const low = this.#freeBytes < this.#minFreeBytes;
      if (low !== this.#diskLow) {
        this.#diskLow = low;
        this.emit(low ? "disk-low" : "disk-ok", this.#freeBytes);
      }
    } catch (cause) {
      this.#freeBytes = undefined;
      if (!this.#diskCheckFailed) {
        this.#diskCheckFailed = true;
        this.emit("disk-check-failure", cause instanceof Error ? cause : new Error(String(cause)));
      }
    } finally {
      this.#diskChecking = false;
    }
  }

  #startDiskMonitor(): void {
    if (this.#minFreeBytes === 0) return;
    this.#diskTimer = setInterval(() => void this.refreshDiskSpace(), this.#options.diskCheckIntervalMs ?? DEFAULT_DISK_CHECK_INTERVAL_MS);
    this.#diskTimer.unref();
  }

  /**
   * Resolves once `record` (one complete encoded record) is written and synced. Waits while too
   * many bytes are pending or a compaction holds appends. Rejects with JournalError if the
   * journal failed or was closed first.
   */
  async append(record: Buffer): Promise<void> {
    if (record.byteLength > MAX_RECORD_BYTES) throw new RangeError("record exceeds the journal record limit");
    for (;;) {
      this.#assertWritable();
      if (this.#paused) {
        await new Promise<void>((resolve) => this.#resumeWaiters.push(resolve));
        continue;
      }
      if (this.#pendingBytes === 0 || this.#pendingBytes + record.byteLength <= this.#maxPendingBytes) break;
      await new Promise<void>((resolve) => this.#spaceWaiters.push(resolve));
    }
    return new Promise<void>((resolve, reject) => {
      this.#queue.push({ record, resolve, reject });
      this.#pendingBytes += record.byteLength;
      if (!this.#flushing) {
        this.#flushing = true;
        setImmediate(() => void this.#flushLoop());
      }
    });
  }

  /** Resolves once everything appended so far, including appends held by a compaction, has been settled. */
  async drain(): Promise<void> {
    for (;;) {
      if (this.#compaction !== undefined) {
        await this.#compaction.catch(() => {});
        await idle(); // appends it was holding enqueue now
        continue;
      }
      if (!this.#flushing && this.#queue.length === 0) return;
      await new Promise<void>((resolve) => this.#idleWaiters.push(resolve));
    }
  }

  /** Flushes what was admitted, refuses new appends, closes the file and releases the lock. Idempotent. */
  close(): Promise<void> {
    this.#closing ??= (async () => {
      if (this.#diskTimer !== undefined) clearInterval(this.#diskTimer);
      await this.drain();
      await this.#file.close().catch(() => {});
      await this.#lock.release().catch(() => {});
    })();
    return this.#closing;
  }

  /**
   * Compacts now, regardless of thresholds. Resolves with the result; rejects if it failed, in
   * which case the old journal is still authoritative. Joins a compaction already running.
   */
  compactNow(): Promise<CompactionResult> {
    return this.#startCompaction();
  }

  #assertWritable(): void {
    if (this.#failure !== undefined) throw new JournalError("not-written", "the journal failed earlier and accepts no more records", { cause: this.#failure });
    if (this.#closing !== undefined) throw new JournalError("not-written", "the journal is closed");
  }

  async #flushLoop(): Promise<void> {
    while (this.#queue.length > 0) {
      const batch = this.#takeBatch();
      const bytes = batch.length === 1 ? batch[0]!.record : Buffer.concat(batch.map((entry) => entry.record));
      try {
        await writeAll(this.#file, bytes);
        await this.#file.sync();
      } catch (cause) {
        this.#fail(batch, cause);
        return;
      }
      this.#pendingBytes -= bytes.byteLength;
      this.#fileBytes += bytes.byteLength;
      for (const entry of batch) entry.resolve();
      this.#wake(this.#spaceWaiters);
    }
    this.#flushing = false;
    this.#wake(this.#idleWaiters);
    if (this.#minFreeBytes > 0 && performance.now() - this.#lastDiskCheck >= MIN_DISK_RECHECK_MS) void this.refreshDiskSpace();
    this.#maybeCompact();
  }

  #takeBatch(): Entry[] {
    let count = 0;
    let bytes = 0;
    while (count < this.#queue.length && count < this.#maxBatchRecords) {
      const next = this.#queue[count]!.record.byteLength;
      if (count > 0 && bytes + next > this.#maxBatchBytes) break;
      bytes += next;
      count++;
    }
    return this.#queue.splice(0, count);
  }

  #fail(inFlight: Entry[], cause: unknown): void {
    const reason = cause instanceof Error ? cause.message : String(cause);
    this.#failure = new JournalError("unknown", `journal write failed: ${reason}`, { cause });
    const unwritten = this.#queue.splice(0);
    this.#pendingBytes = 0;
    this.#flushing = false;
    for (const entry of inFlight) entry.reject(this.#failure);
    for (const entry of unwritten) {
      entry.reject(new JournalError("not-written", "the journal failed before this record was written", { cause: this.#failure }));
    }
    this.#wake(this.#spaceWaiters);
    this.#wake(this.#idleWaiters);
    this.#wake(this.#resumeWaiters);
    this.emit("failure", this.#failure);
  }

  #wake(waiters: Array<() => void>): void {
    for (const wake of waiters.splice(0)) wake();
  }

  // ---------------------------------------------------------------------------------------
  // Compaction
  // ---------------------------------------------------------------------------------------

  /**
   * Automatic trigger. Compact only when the file is big enough to matter, has grown enough since
   * the last compaction (so a journal that is mostly live backlog is not rewritten over and over),
   * and at least COMPACT_RECLAIMABLE_RATIO of it is completed history.
   */
  #maybeCompact(): void {
    if (this.#compactMinBytes === 0 || this.#state === undefined || this.#compaction !== undefined) return;
    if (this.#failure !== undefined || this.#closing !== undefined) return;
    const size = this.#fileBytes;
    if (size < Math.max(this.#compactMinBytes, 2 * this.#sizeAfterCompaction, this.#nextAutoCompactionBytes)) return;
    if (size - this.#state.liveBytes() < size * COMPACT_RECLAIMABLE_RATIO) return;
    this.#startCompaction().catch(() => {}); // reported through the "compaction-failure" event
  }

  #startCompaction(): Promise<CompactionResult> {
    if (this.#compaction !== undefined) return this.#compaction;
    const state = this.#state;
    if (state === undefined) return Promise.reject(new Error("no state attached to compact"));
    if (this.#failure !== undefined || this.#closing !== undefined) return Promise.reject(new Error("the journal is not writable"));

    this.#paused = true; // synchronously, so no append slips in between the decision and the pause
    const startedAt = performance.now();
    const run = (async (): Promise<CompactionResult> => {
      try {
        // Quiesce: flush what was queued, then let the continuations of those flushes (which apply
        // commits and completions to the owner's state) run. Appends are held, so nothing new arrives.
        while (this.#flushing || this.#queue.length > 0) await new Promise<void>((resolve) => this.#idleWaiters.push(resolve));
        await idle();
        if (this.#failure !== undefined) throw new Error("the journal failed before compaction could start");
        return await this.#rewrite(state, startedAt);
      } catch (err) {
        this.#nextAutoCompactionBytes = this.#fileBytes + Math.max(this.#compactMinBytes, 1024 * 1024);
        this.emit("compaction-failure", err instanceof Error ? err : new Error(String(err)));
        throw err;
      } finally {
        this.#paused = false;
        this.#compaction = undefined;
        this.#wake(this.#resumeWaiters);
      }
    })();
    this.#compaction = run;
    return run;
  }

  async #rewrite(state: JournalState, startedAt: number): Promise<CompactionResult> {
    const next = this.#generation + 1;
    const tmpPath = path.join(this.#dir, tempFileName(next));
    const finalPath = path.join(this.#dir, journalFileName(next));
    const oldPath = path.join(this.#dir, journalFileName(this.#generation));
    const bytesBefore = this.#fileBytes;

    // Never start a replacement that could fill the disk and starve acknowledgements.
    const need = state.liveBytes();
    try {
      const free = await this.#readFree();
      if (free < need * 1.1 + 1024 * 1024) throw new Error(`not enough free disk space to compact (${free} bytes free, about ${need} needed)`);
    } catch (err) {
      if (err instanceof Error && err.message.startsWith("not enough free disk space")) throw err;
      // free space unreadable: proceed; a real ENOSPC is handled below
    }

    // Write and sync the replacement. Nothing authoritative changes until the rename.
    await fs.rm(tmpPath, { force: true });
    const expected = { queues: 0, bindings: 0, messages: 0, copies: 0, payloadBytes: 0 };
    let total = 0;
    try {
      const handle = await fs.open(tmpPath, "wx");
      const out = new RealFile(handle);
      try {
        await writeAll(out, JOURNAL_HEADER);
        total += JOURNAL_HEADER.length;
        let chunk: Buffer[] = [];
        let chunkBytes = 0;
        for (const record of state.snapshot()) {
          const encoded = encodeRecord(record);
          if (record.type === "declareQueue") expected.queues++;
          else if (record.type === "bind") expected.bindings++;
          else if (record.type === "publish") {
            expected.messages++;
            expected.copies += record.queues.length;
            expected.payloadBytes += record.payload.byteLength;
          }
          chunk.push(encoded);
          chunkBytes += encoded.byteLength;
          total += encoded.byteLength;
          if (chunkBytes >= COMPACTION_CHUNK_BYTES) {
            await writeAll(out, Buffer.concat(chunk));
            chunk = [];
            chunkBytes = 0;
          }
        }
        if (chunkBytes > 0) await writeAll(out, Buffer.concat(chunk));
        await out.sync();
      } finally {
        await out.close();
      }

      // Validate the replacement from disk, not from what we think we wrote.
      const scan = await scanJournal(tmpPath, { summaryOnly: true });
      const found = scan.summary;
      if (
        scan.tornTail !== undefined ||
        scan.validBytes !== total ||
        found.queues !== expected.queues ||
        found.bindings !== expected.bindings ||
        found.messages !== expected.messages ||
        found.copies !== expected.copies ||
        found.payloadBytes !== expected.payloadBytes
      ) {
        throw new Error("the replacement journal did not validate against the state it was written from");
      }

      // Cutover. The new name did not exist, so the rename cannot replace anything; afterwards the
      // highest generation (this one) is the authoritative journal.
      await fs.rename(tmpPath, finalPath);
    } catch (err) {
      await fs.rm(tmpPath, { force: true }).catch(() => {});
      throw err;
    }
    await syncDirectory(this.#dir);

    // From here the new file is authoritative. Failing to switch means this process cannot append
    // to it, which is a journal failure (the old file is still on disk, and recovery uses the new one).
    const oldFile = this.#file;
    try {
      const handle = await fs.open(finalPath, "a");
      const raw = new RealFile(handle);
      this.#file = this.#options.wrapFile ? this.#options.wrapFile(raw) : raw;
    } catch (cause) {
      this.#fail([], cause);
      throw this.#failure;
    }
    this.#generation = next;
    this.#fileBytes = total;
    this.#sizeAfterCompaction = total;
    this.#nextAutoCompactionBytes = 0;
    await oldFile.close().catch(() => {});
    await fs.rm(oldPath, { force: true }).catch(() => {}); // recovery deletes it if this did not happen
    await syncDirectory(this.#dir);

    const result: CompactionResult = { generation: next, bytesBefore, bytesAfter: total, pausedMs: performance.now() - startedAt };
    this.emit("compaction", result);
    void this.refreshDiskSpace();
    return result;
  }
}
