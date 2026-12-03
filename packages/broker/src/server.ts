// TCP front end for BrokerCore. Speaks the newline-delimited JSON protocol defined in
// @broker/protocol. All routing, credit, admission and acknowledgement rules stay in the core.
//
// Two modes. Without a journal everything is in memory: `declared`, `bound`, `enqueued` and
// `accepted` mean only that the core changed its volatile state. With a journal, state-changing
// requests are answered only after their record was written and synced, with the distinct
// outcomes `declare_confirmed`, `bind_confirmed`, `confirmed` and `ack_confirmed`.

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
  type ClientFrame,
  type Request,
  type WireResult,
} from "@broker/protocol";
import { BrokerCore, UnknownQueueError, type BrokerCoreOptions, type BrokerEvents, type CoreInspection } from "./core.ts";
import { DurableBroker, type DurableObserver } from "./durable.ts";
import { JournalError, type Journal } from "./journal.ts";

/** How long a connection that sent an oversized frame may keep sending before it is cut off. */
const FAILED_CONNECTION_GRACE_MS = 2000;

/** On an orderly durable shutdown, how long clients get to receive their last responses and hang up. */
const SHUTDOWN_GRACE_MS = 1000;

/**
 * Durable mode: requests of one connection that may be waiting for the disk at once. Declarations
 * and bindings wait for everything before them, and everything after waits for them, so a
 * pipelined declare-then-bind behaves as it does in memory mode.
 */
const MAX_PIPELINED_DURABLE_OPS = 32;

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

/**
 * Everything the management layer can observe. All hooks are optional, synchronous, constant-cost and
 * must not throw; none receives a payload.
 */
export interface ServerObserver extends BrokerEvents, DurableObserver {
  /** A TCP connection was accepted. `consumer` is the broker-generated identity the core uses; `peer` is host:port. */
  connectionOpened?(consumer: string, peer: string): void;
  /** A connection closed (called before its deliveries are returned to ready). */
  connectionClosed?(consumer: string): void;
  /** A publish got a definite `rejected` answer. */
  publishRejected?(reason: string): void;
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
  /**
   * Durable mode: an open journal this server takes ownership of (close() closes it). Omit for
   * memory mode. Replay is not implemented, so the journal must have been opened empty.
   */
  readonly journal?: Journal;
  /** Observation hooks for the management layer. Ignored for a `core` supplied by the caller. */
  readonly observer?: ServerObserver;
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
 * - "storage-failure" (error): a journal write or sync failed. The server stops listening and
 *   drops every connection without answering the requests that were waiting on the disk, so
 *   those clients see an unknown outcome and nobody is told that a retry is safe.
 */
export class BrokerServer extends EventEmitter {
  readonly #core: BrokerCore;
  readonly #host: string;
  readonly #port: number;
  readonly #server: net.Server;
  readonly #connections = new Set<Connection>();
  readonly #heartbeatIntervalMs: number;
  readonly #heartbeatGraceMs: number;
  readonly #journal: Journal | undefined;
  readonly #durable: DurableBroker | undefined;
  readonly #observer: ServerObserver | undefined;
  #sweeper: NodeJS.Timeout | undefined;
  #listening = false;
  #draining = false;
  #storageFailure: JournalError | undefined;
  #closing: Promise<void> | undefined;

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
    this.#observer = options.observer;
    this.#core = options.core ?? new BrokerCore({ ...options.limits, ...(options.observer === undefined ? {} : { events: options.observer }) });
    this.#journal = options.journal;
    if (options.journal !== undefined) {
      this.#durable = new DurableBroker(this.#core, options.journal, options.observer);
      options.journal.on("failure", (err: JournalError) => this.#storageFailed(err));
    }
    this.#host = options.host ?? "127.0.0.1";
    this.#port = options.port ?? 0;
    this.#server = net.createServer((socket) => this.#accept(socket));
  }

  /** Number of currently open client connections. */
  get connectionCount(): number {
    return this.#connections.size;
  }

  /** True in durable mode. */
  get durable(): boolean {
    return this.#durable !== undefined;
  }

  /** Management view derived from the core's authoritative state. */
  inspect(): CoreInspection {
    return this.#core.inspect();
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

  /**
   * Stops accepting and resolves once every connection is closed and released. Memory mode drops
   * connections at once. Durable mode first lets every operation already admitted finish its
   * flush and answer, then hangs up, then closes the journal.
   */
  close(): Promise<void> {
    this.#closing ??= this.#close();
    return this.#closing;
  }

  async #close(): Promise<void> {
    this.#stopSweeper();
    const stopped = this.#server.listening
      ? new Promise<void>((resolve, reject) => this.#server.close((err) => (err ? reject(err) : resolve())))
      : Promise.resolve();

    let cutoff: NodeJS.Timeout | undefined;
    if (this.#journal !== undefined && this.#storageFailure === undefined) {
      this.#draining = true; // no new request is started from here on
      await this.#journal.drain();
      await new Promise<void>((resolve) => setImmediate(resolve)); // let the finished operations write their responses
      for (const { socket } of this.#connections) socket.end();
      cutoff = setTimeout(() => {
        for (const { socket } of this.#connections) socket.destroy();
      }, SHUTDOWN_GRACE_MS);
    } else {
      for (const { socket } of this.#connections) socket.destroy();
    }
    await stopped;
    // net.Server may report closed before each socket's own 'close' handler has run.
    while (this.#connections.size > 0) await once(this, "connection-closed");
    clearTimeout(cutoff);
    await this.#journal?.close();
  }

  /**
   * The journal failed: records may or may not be on disk, so nothing here can be trusted to
   * match it. Stop serving. Waiting requests get no answer; their connections just close.
   */
  #storageFailed(err: JournalError): void {
    if (this.#storageFailure !== undefined) return;
    this.#storageFailure = err;
    console.error(`broker: STORAGE FAILURE, no longer serving: ${err.message}`);
    this.#stopSweeper();
    if (this.#server.listening) this.#server.close();
    for (const conn of this.#connections) {
      conn.closing = true;
      conn.socket.destroy();
    }
    this.emit("storage-failure", err);
  }

  #accept(socket: net.Socket): void {
    if (this.#storageFailure !== undefined) {
      socket.destroy();
      return;
    }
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
    /** Durable mode: requests of this connection waiting for the journal, and whether one of them is a declare/bind. */
    let pendingOps = 0;
    let serialPending = false;
    /** The pump stopped because of pendingOps; the socket is paused until one settles. */
    let waiting = false;

    const conn: Connection = {
      socket,
      lastInbound: performance.now(),
      pingSentAt: undefined,
      blockedSince: undefined,
      closing: false,
    };
    this.#connections.add(conn);
    this.#observer?.connectionOpened?.(consumer, `${socket.remoteAddress ?? "?"}:${socket.remotePort ?? "?"}`);
    socket.setNoDelay(true);
    // A socket error is always followed by 'close', which is where this connection's state is
    // released. Errors alone must neither crash the process nor release anything twice.
    socket.on("error", () => {});
    socket.on("close", () => {
      this.#connections.delete(conn);
      if (!released) {
        released = true;
        this.#observer?.connectionClosed?.(consumer);
        // Observed disconnect: everything this connection held goes back to ready. Includes a
        // claim granted just before the socket died, whose response the client never saw.
        this.#core.releaseConsumer(consumer);
      }
      this.emit("connection-closed");
    });

    const send = (response: Buffer): void => {
      if (socket.destroyed || !socket.writable) return;
      if (!socket.write(response) && !blocked) {
        blocked = true;
        conn.blockedSince = performance.now();
        socket.pause();
        this.emit("backpressure");
        socket.once("drain", () => {
          blocked = false;
          conn.blockedSince = undefined;
          pump();
          if (!blocked && !failed && !waiting) socket.resume();
        });
      }
    };

    const settle = (serialOp: boolean): void => {
      pendingOps--;
      if (serialOp) serialPending = false;
      waiting = false;
      pump();
      if (!blocked && !failed && !waiting) socket.resume();
    };

    const pump = (): void => {
      while (!blocked && !failed && backlogHead < backlog.length) {
        if (this.#draining) break;
        const parsed = parseClientFrame(backlog[backlogHead]!);
        const serialOp = parsed.kind === "request" && parsed.ok && (parsed.request.op === "declareQueue" || parsed.request.op === "bind");
        if (this.#durable !== undefined && (serialPending || pendingOps >= MAX_PIPELINED_DURABLE_OPS || (serialOp && pendingOps > 0))) {
          waiting = true;
          socket.pause();
          break;
        }
        backlogHead++;
        if (backlogHead === backlog.length) {
          backlog.length = 0;
          backlogHead = 0;
        }
        const outcome = this.#handle(consumer, parsed);
        if (outcome === null) continue; // a heartbeat reply: nothing to answer
        if (outcome instanceof Promise) {
          pendingOps++;
          if (serialOp) serialPending = true;
          void outcome.then((response) => {
            if (response !== null) send(response);
            settle(serialOp);
          });
          continue;
        }
        send(outcome);
      }

      if (overflowed && !failed && !blocked && pendingOps === 0 && backlogHead >= backlog.length) {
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
      if (failed || this.#draining) return;
      const batch = decoder.push(chunk);
      backlog.push(...batch.frames);
      if (batch.overflow) overflowed = true;
      pump();
    });
  }

  /**
   * Answers one frame. Returns the response, null when there is nothing to send (a heartbeat reply,
   * or a request abandoned because the journal failed), or a promise of either when the request
   * is waiting for the disk. The promise never rejects.
   */
  #handle(consumer: string, parsed: ClientFrame): Buffer | null | Promise<Buffer | null> {
    // Heartbeats are liveness evidence only: they never reach the core.
    if (parsed.kind === "pong") return null;
    if (!parsed.ok) return encodeError(parsed.id, parsed.code, parsed.message);

    const { id } = parsed;
    try {
      const result = this.#execute(consumer, parsed.request);
      if (result instanceof Promise) {
        return result.then(
          (value) => encodeOk(id, value),
          (err) => this.#failedFrame(id, err),
        );
      }
      return encodeOk(id, result);
    } catch (err) {
      return this.#failedFrame(id, err);
    }
  }

  #failedFrame(id: string, err: unknown): Buffer | null {
    if (err instanceof JournalError) {
      this.#storageFailed(err);
      return null;
    }
    if (err instanceof UnknownQueueError) return encodeError(id, "unknown_queue", err.message);
    console.error("broker: internal error", err);
    return encodeError(id, "internal_error", "internal error");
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

  #execute(consumer: string, request: Request): WireResult | Promise<WireResult> {
    const durable = this.#durable;
    switch (request.op) {
      case "declareQueue":
        if (durable !== undefined) return durable.declareQueue(request.queue).then(() => ({ kind: "declare_confirmed" }) as const);
        this.#core.declareQueue(request.queue);
        return { kind: "declared" };
      case "bind":
        if (durable !== undefined) {
          return durable.bind({ queue: request.queue, routingKey: request.routingKey }).then(() => ({ kind: "bind_confirmed" }) as const);
        }
        this.#core.bind({ queue: request.queue, routingKey: request.routingKey });
        return { kind: "bound" };
      case "publish": {
        if (durable !== undefined) {
          return durable.publish({ routingKey: request.routingKey, payload: request.payload }).then((published) => {
            if (published.kind === "rejected") this.#observer?.publishRejected?.(published.reason);
            return published;
          });
        }
        const result = this.#core.publish({ routingKey: request.routingKey, payload: request.payload });
        switch (result.kind) {
          case "enqueued":
            return { kind: "enqueued", messageId: result.messageId, queues: result.queues };
          case "unroutable":
            return { kind: "unroutable" };
          case "rejected":
            this.#observer?.publishRejected?.(result.reason);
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
        if (durable !== undefined) return durable.acknowledge({ queue: request.queue, consumer, deliveryId: request.deliveryId });
        return this.#core.acknowledge({ queue: request.queue, consumer, deliveryId: request.deliveryId });
    }
  }
}
