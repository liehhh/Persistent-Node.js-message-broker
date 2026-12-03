// Files of a data directory, and the lock that gives one broker exclusive ownership of them.
//
// Layout (all in one directory, hence one filesystem):
//   journal.log            generation 0: the journal Step 7 wrote. Same format as every other generation.
//   journal.<n>.log        generation n >= 1: a compacted journal. Its name appears (atomic rename from
//                          a .tmp file) only after it was written, synced and validated, so a ".log"
//                          file is complete by construction.
//   journal.<n>.tmp        a compaction in progress. Never authoritative, whatever its age.
//   journal.lock.<n>       the ownership lock (see below)
//
// Which journal is authoritative: the highest generation among the ".log" files. No timestamps
// and no guessing. Older generations are leftovers of a compaction that crashed after its rename.
//
// LOCK. Requirements: two brokers must never both write, including two that restart at the same
// moment after a crash, and a crashed broker's lock must not need manual cleanup. Node has no
// flock, so ownership is claimed with an operation that is atomic and exclusive per name:
//
//   * A lock is a file `journal.lock.<n>` whose content names its owner (`<pid>:<uuid>`).
//   * To acquire, list the lock files. If the highest one belongs to a live owner, refuse.
//     Otherwise it is stale (owner dead) or released; try to claim generation n+1 by hard-linking
//     a private file (already holding our token) to `journal.lock.<n+1>`. link() fails with EEXIST
//     if that name exists, so for any generation exactly one contender wins; every loser rescans,
//     finds the winner as the highest lock, and (the winner being alive) refuses.
//   * Nothing is ever unlinked before a higher generation exists, so no contender can delete
//     another's fresh lock. (A PID check followed by an unconditional unlink can; that was the
//     Step 7 race.)
//   * Release does not unlink either: it atomically replaces the file's content with a "released"
//     marker. Generations therefore only ever go up, which is what stops a contender with an old
//     view from claiming a generation number that was freed and reused.
//
// "Live" means: the token is held by this process, or its pid is a different running process.
// A token with our own pid that this process does not hold is a previous incarnation (a container
// whose broker is always pid 1), so it is stale. Unreadable content is treated as live: fail closed.
//
// Assumptions: a local filesystem that supports hard links (NTFS, ext4, xfs, APFS, ...), and
// all brokers for the directory on the same host (a pid means nothing across hosts). A reused
// pid can make a stale lock look live; the broker then refuses to start and says how to recover.

import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";

export const LOCK_PREFIX = "journal.lock.";
const RELEASED = "released";

export function journalFileName(generation: number): string {
  return generation === 0 ? "journal.log" : `journal.${generation}.log`;
}

export function tempFileName(generation: number): string {
  return `journal.${generation}.tmp`;
}

/** Generation of a journal file name, or undefined if it is not one. */
export function parseJournalFileName(name: string): number | undefined {
  if (name === "journal.log") return 0;
  const match = /^journal\.([1-9]\d*)\.log$/.exec(name);
  return match === null ? undefined : Number(match[1]);
}

export function isTempFileName(name: string): boolean {
  return /^journal\.\d+\.tmp$/.test(name);
}

/** Best effort: makes created, renamed or removed directory entries durable where the platform allows it. */
export async function syncDirectory(dir: string): Promise<void> {
  try {
    const handle = await fs.open(dir, "r");
    try {
      await handle.sync();
    } finally {
      await handle.close();
    }
  } catch {
    // Windows cannot open directories this way; the files themselves were synced.
  }
}

/** The directory is in use by a live process, or ownership cannot be established safely. */
export class JournalLockedError extends Error {
  readonly dataDir: string;
  constructor(dataDir: string, detail: string) {
    super(
      `cannot take ownership of data directory ${dataDir}: ${detail}. ` +
        `If you are certain no broker is using it (for example the process id above now belongs to an unrelated program), ` +
        `stop everything that might, delete the ${LOCK_PREFIX}* files in that directory, and start again.`,
    );
    this.name = "JournalLockedError";
    this.dataDir = dataDir;
  }
}

/** Tokens of locks this process currently holds. Distinguishes "another Journal in this process" from "a dead predecessor with the same pid". */
const heldTokens = new Set<string>();

export interface DirectoryLock {
  release(): Promise<void>;
}

function pidAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return (err as NodeJS.ErrnoException).code === "EPERM";
  }
}

/** Describes why a holder is live, or undefined when the lock is stale or released. */
function liveHolder(content: string): string | undefined {
  if (content === RELEASED) return undefined;
  if (heldTokens.has(content)) return "held by another journal in this process";
  const pid = Number.parseInt(content.split(":")[0] ?? "", 10);
  if (!/^\d+:[0-9a-f-]{36}$/.test(content) || !Number.isInteger(pid) || pid <= 0) return `lock content is unreadable (${JSON.stringify(content.slice(0, 40))})`;
  if (pid === process.pid) return undefined; // our pid, not held by us: a previous incarnation
  return pidAlive(pid) ? `process ${pid} is running` : undefined;
}

async function listLocks(dir: string): Promise<Array<{ generation: number; file: string }>> {
  const names = await fs.readdir(dir);
  const locks: Array<{ generation: number; file: string }> = [];
  for (const name of names) {
    const match = /^journal\.lock\.([1-9]\d*)$/.exec(name);
    if (match !== null) locks.push({ generation: Number(match[1]), file: path.join(dir, name) });
  }
  return locks.sort((a, b) => a.generation - b.generation);
}

export async function acquireDirectoryLock(dir: string): Promise<DirectoryLock> {
  const token = `${process.pid}:${randomUUID()}`;
  const mine = path.join(dir, `${LOCK_PREFIX}tmp-${token.replace(":", "-")}`);
  await fs.writeFile(mine, token, { flag: "wx" });
  heldTokens.add(token);
  const abandon = async () => {
    heldTokens.delete(token);
    await fs.rm(mine, { force: true });
  };

  try {
    for (let attempt = 0; attempt < 16; attempt++) {
      const locks = await listLocks(dir);
      const top = locks.at(-1);
      if (top !== undefined) {
        const content = await fs.readFile(top.file, "utf8").catch(() => undefined);
        if (content === undefined) continue; // replaced or removed while we looked: rescan
        const live = liveHolder(content);
        if (live !== undefined) throw new JournalLockedError(dir, `${live} (${path.basename(top.file)})`);
      }

      const target = path.join(dir, `${LOCK_PREFIX}${(top?.generation ?? 0) + 1}`);
      try {
        await fs.link(mine, target);
      } catch (err) {
        const code = (err as NodeJS.ErrnoException).code;
        if (code === "EEXIST") continue; // someone else won this generation: rescan and see who
        throw new JournalLockedError(dir, `cannot create the lock (${code ?? String(err)}); the data directory must be on a local filesystem that supports hard links`);
      }

      // We own the highest generation. Everything below it was stale or released.
      await fs.rm(mine, { force: true });
      for (const old of locks) await fs.rm(old.file, { force: true });
      let released = false;
      return {
        async release() {
          if (released) return;
          released = true;
          heldTokens.delete(token);
          const marker = `${target}.releasing-${randomUUID()}`;
          await fs.writeFile(marker, RELEASED);
          // Only replace the file if it is still ours; a higher generation can only exist if we were declared dead.
          if ((await fs.readFile(target, "utf8").catch(() => undefined)) === token) await fs.rename(marker, target);
          else await fs.rm(marker, { force: true });
        },
      };
    }
    throw new JournalLockedError(dir, "ownership could not be settled after repeated contention");
  } catch (err) {
    await abandon();
    throw err;
  }
}
