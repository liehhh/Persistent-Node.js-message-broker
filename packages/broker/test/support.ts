// Shared helpers for loopback integration tests. Registers its own cleanup with node:test.
import { once } from "node:events";
import fs from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { after } from "node:test";
import { FrameDecoder, MAX_FRAME_BYTES } from "@broker/protocol";
import { BrokerClient } from "@broker/sdk";
import { BrokerCore, type BrokerCoreOptions } from "../src/core.ts";
import { Journal, type JournalFile, type JournalOptions } from "../src/journal.ts";
import { BrokerServer, type HeartbeatOptions } from "../src/server.ts";

const cleanups: Array<() => Promise<void>> = [];
after(async () => {
  for (const cleanup of cleanups.reverse()) await cleanup();
});

/** A fresh temporary data directory, removed after the tests (after servers started later have closed). */
export async function tempDir(): Promise<string> {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "broker-test-"));
  cleanups.push(() => fs.rm(dir, { recursive: true, force: true }));
  return dir;
}

/**
 * Wraps the journal's file so a test can hold the next sync open, make it fail, fail the next
 * write, or cap how many bytes a write accepts. Nothing here sleeps: a held sync resolves when released.
 */
export function controllableFile() {
  let armedSync: { reached: () => void; gate: Promise<void> } | undefined;
  let failWrite: Error | undefined;
  const control = {
    /** Chunk size cap for every write, to exercise short writes. */
    maxWriteBytes: Infinity,
    /** The next sync blocks after the bytes were written. `reached` resolves when it is blocked. */
    holdNextSync() {
      let reached!: () => void;
      let release!: () => void;
      let fail!: (error: Error) => void;
      const reachedPromise = new Promise<void>((resolve) => (reached = resolve));
      const gate = new Promise<void>((resolve, reject) => {
        release = resolve;
        fail = reject;
      });
      gate.catch(() => {}); // handled where it is awaited; avoids a spurious unhandled rejection if never reached
      armedSync = { reached, gate };
      return { reached: reachedPromise, release, fail };
    },
    failNextWrite(error: Error) {
      failWrite = error;
    },
    wrapFile(file: JournalFile): JournalFile {
      return {
        async write(data, offset) {
          if (failWrite !== undefined) {
            const error = failWrite;
            failWrite = undefined;
            throw error;
          }
          return file.write(data.subarray(0, Math.min(data.byteLength, offset + control.maxWriteBytes)), offset);
        },
        async sync() {
          const armed = armedSync;
          armedSync = undefined;
          if (armed !== undefined) {
            armed.reached();
            await armed.gate; // rejects when the test calls fail()
          }
          await file.sync();
        },
        close: () => file.close(),
      };
    },
  };
  return control;
}

/** Opens a journal in a fresh temporary directory. Pass it to startBroker, which then owns closing it. */
export async function openJournal(options: JournalOptions = {}): Promise<{ journal: Journal; dir: string }> {
  const dir = await tempDir();
  return { journal: await Journal.open(dir, options), dir };
}

export async function startBroker(limits: BrokerCoreOptions = {}, heartbeat?: HeartbeatOptions, journal?: Journal) {
  const core = new BrokerCore(limits);
  const server = new BrokerServer({
    port: 0,
    core,
    ...(heartbeat === undefined ? {} : { heartbeat }),
    ...(journal === undefined ? {} : { journal }),
  });
  const address = await server.listen();
  cleanups.push(() => server.close());
  return { server, core, port: address.port };
}

export async function sdkClient(port: number): Promise<BrokerClient> {
  const client = await BrokerClient.connect({ port });
  cleanups.push(() => client.close());
  return client;
}

/** Waits until the server has at most `remaining` connections open (event-driven, no sleeping). */
export async function connectionsDownTo(server: BrokerServer, remaining: number): Promise<void> {
  while (server.connectionCount > remaining) await once(server, "connection-closed");
}

/** A bare socket for sending hand-built frames and reading response frames. */
export class RawConnection {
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

export const frame = (message: unknown) => JSON.stringify(message) + "\n";
export const claimRequest = (id: string, queue: string) => ({ v: 1, id, op: "claim", queue });
export const ackRequest = (id: string, queue: string, deliveryId: string) => ({ v: 1, id, op: "acknowledge", queue, deliveryId });
