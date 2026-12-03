// TCP front end for BrokerCore. Speaks the newline-delimited JSON protocol defined in
// @broker/protocol. All routing, credit, admission and acknowledgement rules stay in the core.
//
// Everything served here is in memory. A response of `enqueued` or `accepted` means the
// core changed its volatile state; it does not mean anything is durable.

import { randomUUID } from "node:crypto";
import { EventEmitter, once } from "node:events";
import net from "node:net";
import { performance } from "node:perf_hooks";
import {
  encodeError,
  encodeOk,
  FrameDecoder,
  MAX_FRAME_BYTES,
  MAX_PAYLOAD_BYTES,
  parseClientFrame,
  payloadToBase64,
  PING_FRAME,
  type Request,
  type WireResult,
} from "@broker/protocol";
import { BrokerCore, UnknownQueueError, type BrokerCoreOptions } from "./core.ts";

/** How long a connection that sent an oversized frame may keep sending before it is cut off. */
const FAILED_CONNECTION_GRACE_MS = 2000;

/** How long a connection may be idle (no bytes received) before the broker probes it. 0 disables heartbeats. */
export const DEFAULT_HEARTBEAT_INTERVAL_MS = 15_000;
/** How long after a probe the peer may stay completely silent before it is declared dead. */
export const DEFAULT_HEARTBEAT_GRACE_MS = 10_000;

export interface HeartbeatOptions {
  readonly intervalMs?: number;
  readonly graceMs?: number;
}

/** Per-connection liveness state. Times come from a monotonic clock (performance.now()). */
interface Connection {
  readonly socket: net.Socket;
  /** Last time any bytes arrived. */
  lastInbound: number;
  /** When an unanswered probe was sent; cleared by any inbound bytes. */
  pingSentAt: number | undefined;
  /** When the socket last stopped accepting writes and has not drained since. */
  blockedSince: number | undefined;
  /** True once the connection is being shut down on purpose. */
  closing: boolean;
}

export interface BrokerServerOptions {
  /** Interface to bind. Defaults to loopback; the protocol has no authentication. */
  readonly host?: string;
  /** TCP port. 0 asks the OS for a free port; read the real one from listen(). */
  readonly port?: number;
  /** Core to serve. Defaults to a new one; one core is shared by every connection. */
  readonly core?: BrokerCore;
  /** Prefetch and admission budgets for the core the server creates. Ignored if `core` is given. */
  readonly limits?: BrokerCoreOptions;
  /** Liveness probing of idle connections. Defaults: probe after 15 s idle, close after 10 s more of silence. */
  readonly heartbeat?: HeartbeatOptions;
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
 * - "heartbeat-ping": an idle connection was probed.
 * - "heartbeat-timeout": a peer was declared dead and its socket is being closed. The usual
 *   close path follows: deliveries are requeued, then "connection-closed" is emitted.
 */
export class BrokerServer extends EventEmitter {
  readonly #core: BrokerCore;
  readonly #host: string;
  readonly #port: number;
  readonly #server: net.Server;
  readonly #connections = new Set<Connection>();
  readonly #heartbeatIntervalMs: number;
  readonly #heartbeatGraceMs: number;
  #sweeper: NodeJS.Timeout | undefined;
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
    this.#heartbeatIntervalMs = options.heartbeat?.intervalMs ?? DEFAULT_HEARTBEAT_INTERVAL_MS;
    this.#heartbeatGraceMs = options.heartbeat?.graceMs ?? DEFAULT_HEARTBEAT_GRACE_MS;
    if (!Number.isSafeInteger(this.#heartbeatIntervalMs) || this.#heartbeatIntervalMs < 0) {
      throw new RangeError("heartbeat intervalMs must be a non-negative integer (0 disables heartbeats)");
    }
    if (!Number.isSafeInteger(this.#heartbeatGraceMs) || this.#heartbeatGraceMs < 1) {
      throw new RangeError("heartbeat graceMs must be a positive integer");
    }
    this.#core = options.core ?? new BrokerCore(options.limits);
    this.#host = options.host ?? "127.0.0.1";
    this.#port = options.port ?? 0;
    this.#server = net.createServer((socket) => this.#accept(socket));
  }

  /** Number of currently open client connections. */
  get connectionCount(): number {
    return this.#connections.size;
  }

  /** Response bytes written but not yet accepted by clients' sockets, summed over connections. */
  get bufferedResponseBytes(): number {
    let total = 0;
    for (const { socket } of this.#connections) total += socket.writableLength;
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
        this.#startSweeper();
        resolve({ host: address.address, port: address.port });
      });
    });
  }

  /** Stops accepting, drops every connection, and resolves once all of them are closed and released. */
  async close(): Promise<void> {
    if (!this.#server.listening) return;
    this.#stopSweeper();
    const stopped = new Promise<void>((resolve, reject) => this.#server.close((err) => (err ? reject(err) : resolve())));
    for (const { socket } of this.#connections) socket.destroy();
    await stopped;
    // net.Server may report closed before each socket's own 'close' handler has run.
    while (this.#connections.size > 0) await once(this, "connection-closed");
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

    const conn: Connection = {
      socket,
      lastInbound: performance.now(),
      pingSentAt: undefined,
      blockedSince: undefined,
      closing: false,
    };
    this.#connections.add(conn);
    socket.setNoDelay(true);
    // A socket error is always followed by 'close', which is where this connection's state is
    // released. Errors alone must neither crash the process nor release anything twice.
    socket.on("error", () => {});
    socket.on("close", () => {
      this.#connections.delete(conn);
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
        const response = this.#respond(consumer, frame);
        if (response === null) continue; // a heartbeat reply: nothing to answer
        if (!socket.write(response)) {
          blocked = true;
          conn.blockedSince = performance.now();
          socket.pause();
          this.emit("backpressure");
          socket.once("drain", () => {
            blocked = false;
            conn.blockedSince = undefined;
            pump();
            if (!blocked && !failed) socket.resume();
          });
        }
      }

      if (overflowed && !failed && !blocked && backlogHead >= backlog.length) {
        // Frame boundaries can no longer be trusted, so this connection ends. Others are unaffected.
        failed = true;
        conn.closing = true;
        socket.end(encodeError(null, "frame_too_large", `frame exceeds ${MAX_FRAME_BYTES} bytes`));
        // Keep draining (and ignoring) input so closing does not reset the connection and
        // discard the error frame. A sender that never stops is cut off after a grace period.
        const cutoff = setTimeout(() => socket.destroy(), FAILED_CONNECTION_GRACE_MS);
        cutoff.unref();
        socket.once("close", () => clearTimeout(cutoff));
      }
    };

    socket.on("data", (chunk: Buffer) => {
      // Any inbound bytes are evidence the peer is alive.
      conn.lastInbound = performance.now();
      conn.pingSentAt = undefined;
      if (failed) return;
      const batch = decoder.push(chunk);
      backlog.push(...batch.frames);
      if (batch.overflow) overflowed = true;
      pump();
    });
  }

  /** Heartbeats are liveness evidence only: they return null and never reach the core. */
  #respond(consumer: string, frame: Buffer): Buffer | null {
    const parsed = parseClientFrame(frame);
    if (parsed.kind === "pong") return null;
    if (!parsed.ok) return encodeError(parsed.id, parsed.code, parsed.message);

    try {
      return encodeOk(parsed.id, this.#execute(consumer, parsed.request));
    } catch (err) {
      if (err instanceof UnknownQueueError) return encodeError(parsed.id, "unknown_queue", err.message);
      console.error("broker: internal error", err);
      return encodeError(parsed.id, "internal_error", "internal error");
    }
  }

  #startSweeper(): void {
    if (this.#heartbeatIntervalMs === 0 || this.#sweeper !== undefined) return;
    // One timer for all connections. Ticking several times per interval and grace period keeps
    // detection within roughly a quarter of the shorter one, at O(connections) per tick.
    const tick = Math.max(5, Math.floor(Math.min(this.#heartbeatIntervalMs, this.#heartbeatGraceMs) / 4));
    this.#sweeper = setInterval(() => this.#sweep(), tick);
    this.#sweeper.unref();
  }

  #stopSweeper(): void {
    if (this.#sweeper !== undefined) clearInterval(this.#sweeper);
    this.#sweeper = undefined;
  }

  /**
   * Probes idle connections and closes silent ones. Timing is approximate: a dead peer is
   * noticed roughly intervalMs + graceMs after its last bytes, plus up to one tick.
   *
   * - Idle for intervalMs: send one ping. At most one is ever outstanding, and none is sent
   *   (or queued) while the socket is not accepting writes.
   * - Unanswered for graceMs: any inbound bytes would have cleared it, so the peer is dead.
   * - Not draining for intervalMs + graceMs: the peer is not reading at all (reading from it
   *   is paused too, so inbound evidence cannot arrive), so it is treated as dead.
   *
   * Closing is just socket.destroy(); the normal close path requeues exactly once.
   */
  #sweep(): void {
    const now = performance.now();
    for (const conn of this.#connections) {
      if (conn.closing) continue;

      if (conn.blockedSince !== undefined) {
        if (now - conn.blockedSince >= this.#heartbeatIntervalMs + this.#heartbeatGraceMs) this.#declareDead(conn);
        continue;
      }
      if (conn.pingSentAt !== undefined) {
        if (now - conn.pingSentAt >= this.#heartbeatGraceMs) this.#declareDead(conn);
      } else if (now - conn.lastInbound >= this.#heartbeatIntervalMs && !conn.socket.writableNeedDrain) {
        conn.pingSentAt = now;
        conn.socket.write(PING_FRAME);
        this.emit("heartbeat-ping");
      }
    }
  }

  #declareDead(conn: Connection): void {
    conn.closing = true;
    this.emit("heartbeat-timeout");
    conn.socket.destroy();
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
