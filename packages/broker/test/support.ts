// Shared helpers for loopback integration tests. Registers its own cleanup with node:test.
import { once } from "node:events";
import net from "node:net";
import { after } from "node:test";
import { FrameDecoder, MAX_FRAME_BYTES } from "@broker/protocol";
import { BrokerClient } from "@broker/sdk";
import { BrokerCore, type BrokerCoreOptions } from "../src/core.ts";
import { BrokerServer, type HeartbeatOptions } from "../src/server.ts";

const cleanups: Array<() => Promise<void>> = [];
after(async () => {
  for (const cleanup of cleanups.reverse()) await cleanup();
});

export async function startBroker(limits: BrokerCoreOptions = {}, heartbeat?: HeartbeatOptions) {
  const core = new BrokerCore(limits);
  const server = new BrokerServer({ port: 0, core, ...(heartbeat === undefined ? {} : { heartbeat }) });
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
