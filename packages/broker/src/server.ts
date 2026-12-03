// TCP front end for BrokerCore. Speaks the newline-delimited JSON protocol defined in
// @broker/protocol. All routing, credit, admission and acknowledgement rules stay in the core.
//
// Everything served here is in memory. A response of `enqueued` or `accepted` means the
// core changed its volatile state; it does not mean anything is durable.

import { randomUUID } from "node:crypto";
import { EventEmitter, once } from "node:events";
import net from "node:net";
import {
  encodeError,
  encodeOk,
  FrameDecoder,
  MAX_FRAME_BYTES,
  MAX_PAYLOAD_BYTES,
  parseRequestFrame,
  payloadToBase64,
  type Request,
  type WireResult,
} from "@broker/protocol";
import { BrokerCore, UnknownQueueError, type BrokerCoreOptions } from "./core.ts";

/** How long a connection that sent an oversized frame may keep sending before it is cut off. */
const FAILED_CONNECTION_GRACE_MS = 2000;

export interface BrokerServerOptions {
  /** Interface to bind. Defaults to loopback; the protocol has no authentication. */
  readonly host?: string;
  /** TCP port. 0 asks the OS for a free port; read the real one from listen(). */
  readonly port?: number;
  /** Core to serve. Defaults to a new one; one core is shared by every connection. */
  readonly core?: BrokerCore;
  /** Prefetch and admission budgets for the core the server creates. Ignored if `core` is given. */
  readonly limits?: BrokerCoreOptions;
}

export interface ListenAddress {
  readonly host: string;
  readonly port: number;
}

/**
 * Events:
 * - "connection-closed": a client connection finished closing. Its outstanding deliveries
 *   were already returned to ready, and its state was released, before this is emitted.
 * - "backpressure": a client is not reading its responses, so the server stopped reading
 *   that connection's requests until it catches up.
 */
export class BrokerServer extends EventEmitter {
  readonly #core: BrokerCore;
  readonly #host: string;
  readonly #port: number;
  readonly #server: net.Server;
  readonly #sockets = new Set<net.Socket>();
  #listening = false;

  constructor(options: BrokerServerOptions = {}) {
    super();
    if (options.core === undefined) {
      const budget = options.limits?.maxRetainedPayloadBytes;
      if (budget !== undefined && budget < MAX_PAYLOAD_BYTES) {
        // A smaller budget would make a maximum-size payload permanently unpublishable.
        throw new RangeError(`maxRetainedPayloadBytes must be at least the protocol payload limit (${MAX_PAYLOAD_BYTES})`);
      }
    }
    this.#core = options.core ?? new BrokerCore(options.limits);
    this.#host = options.host ?? "127.0.0.1";
    this.#port = options.port ?? 0;
    this.#server = net.createServer((socket) => this.#accept(socket));
  }

  /** Number of currently open client connections. */
  get connectionCount(): number {
    return this.#sockets.size;
  }

  /** Response bytes written but not yet accepted by clients' sockets, summed over connections. */
  get bufferedResponseBytes(): number {
    let total = 0;
    for (const socket of this.#sockets) total += socket.writableLength;
    return total;
  }

  /** Starts listening. Resolves with the bound address once the server is accepting connections. */
  listen(): Promise<ListenAddress> {
    if (this.#listening) return Promise.reject(new Error("server is already listening"));
    this.#listening = true;
    return new Promise((resolve, reject) => {
      const onError = (err: Error) => {
        this.#listening = false;
        reject(err);
      };
      this.#server.once("error", onError);
      this.#server.listen({ host: this.#host, port: this.#port }, () => {
        this.#server.off("error", onError);
        const address = this.#server.address() as net.AddressInfo;
        resolve({ host: address.address, port: address.port });
      });
    });
  }

  /** Stops accepting, drops every connection, and resolves once all of them are closed and released. */
  async close(): Promise<void> {
    if (!this.#server.listening) return;
    const stopped = new Promise<void>((resolve, reject) => this.#server.close((err) => (err ? reject(err) : resolve())));
    for (const socket of this.#sockets) socket.destroy();
    await stopped;
    // net.Server may report closed before each socket's own 'close' handler has run.
    while (this.#sockets.size > 0) await once(this, "connection-closed");
  }

  #accept(socket: net.Socket): void {
    // Server-generated and opaque. Clients cannot choose or see it, so they cannot
    // claim ownership of another connection's deliveries.
    const consumer = `conn-${randomUUID()}`;
    const decoder = new FrameDecoder(MAX_FRAME_BYTES);

    /**
     * Decoded request frames not yet answered. Frames are answered one at a time, and
     * processing stops while the socket is backed up, so this never holds more than one
     * read's worth of frames, and unsent responses never pile up beyond the socket's own
     * buffer plus a single response.
     */
    const backlog: Buffer[] = [];
    let backlogHead = 0;
    let blocked = false;
    let overflowed = false;
    let failed = false;
    let released = false;

    this.#sockets.add(socket);
    socket.setNoDelay(true);
    // A socket error is always followed by 'close', which is where this connection's state is
    // released. Errors alone must neither crash the process nor release anything twice.
    socket.on("error", () => {});
    socket.on("close", () => {
      this.#sockets.delete(socket);
      if (!released) {
        released = true;
        // Observed disconnect: everything this connection held goes back to ready. Includes a
        // claim granted just before the socket died, whose response the client never saw.
        this.#core.releaseConsumer(consumer);
      }
      this.emit("connection-closed");
    });

    const pump = (): void => {
      while (!blocked && !failed && backlogHead < backlog.length) {
        const frame = backlog[backlogHead++]!;
        if (backlogHead === backlog.length) {
          backlog.length = 0;
          backlogHead = 0;
        }
        if (!socket.write(this.#respond(consumer, frame))) {
          blocked = true;
          socket.pause();
          this.emit("backpressure");
          socket.once("drain", () => {
            blocked = false;
            pump();
            if (!blocked && !failed) socket.resume();
          });
        }
      }

      if (overflowed && !failed && !blocked && backlogHead >= backlog.length) {
        // Frame boundaries can no longer be trusted, so this connection ends. Others are unaffected.
        failed = true;
        socket.end(encodeError(null, "frame_too_large", `frame exceeds ${MAX_FRAME_BYTES} bytes`));
        // Keep draining (and ignoring) input so closing does not reset the connection and
        // discard the error frame. A sender that never stops is cut off after a grace period.
        const cutoff = setTimeout(() => socket.destroy(), FAILED_CONNECTION_GRACE_MS);
        cutoff.unref();
        socket.once("close", () => clearTimeout(cutoff));
      }
    };

    socket.on("data", (chunk: Buffer) => {
      if (failed) return;
      const batch = decoder.push(chunk);
      backlog.push(...batch.frames);
      if (batch.overflow) overflowed = true;
      pump();
    });
  }

  #respond(consumer: string, frame: Buffer): Buffer {
    const parsed = parseRequestFrame(frame);
    if (!parsed.ok) return encodeError(parsed.id, parsed.code, parsed.message);

    try {
      return encodeOk(parsed.id, this.#execute(consumer, parsed.request));
    } catch (err) {
      if (err instanceof UnknownQueueError) return encodeError(parsed.id, "unknown_queue", err.message);
      console.error("broker: internal error", err);
      return encodeError(parsed.id, "internal_error", "internal error");
    }
  }

  #execute(consumer: string, request: Request): WireResult {
    switch (request.op) {
      case "declareQueue":
        this.#core.declareQueue(request.queue);
        return { kind: "declared" };
      case "bind":
        this.#core.bind({ queue: request.queue, routingKey: request.routingKey });
        return { kind: "bound" };
      case "publish": {
        const result = this.#core.publish({ routingKey: request.routingKey, payload: request.payload });
        switch (result.kind) {
          case "enqueued":
            return { kind: "enqueued", messageId: result.messageId, queues: result.queues };
          case "unroutable":
            return { kind: "unroutable" };
          case "rejected":
            return { kind: "rejected", reason: result.reason };
        }
        break;
      }
      case "claim": {
        const result = this.#core.claim({ queue: request.queue, consumer });
        switch (result.kind) {
          case "delivery":
            return {
              kind: "delivery",
              queue: result.queue,
              messageId: result.messageId,
              deliveryId: result.deliveryId,
              payload: payloadToBase64(result.payload),
              redelivered: result.redelivered,
            };
          case "empty":
            return { kind: "empty" };
          case "at_limit":
            return { kind: "at_limit" };
        }
        break;
      }
      case "acknowledge":
        return this.#core.acknowledge({ queue: request.queue, consumer, deliveryId: request.deliveryId });
    }
  }
}
