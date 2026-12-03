import net from "node:net";
import {
  encodeRequestFrame,
  FrameDecoder,
  MAX_FRAME_BYTES,
  MAX_NAME_BYTES,
  parseServerFrame,
  payloadFromBase64,
  PONG_FRAME,
  type ErrorCode,
  type RejectReason,
  type Request,
  type WireResult,
} from "@broker/protocol";

export type PublishResult =
  /**
   * Memory-mode broker: recorded in the broker's memory for each listed queue. NOT durable; a
   * broker restart loses it.
   */
  | { readonly kind: "enqueued"; readonly messageId: string; readonly queues: readonly string[] }
  /**
   * Durable-mode broker: the message and its full set of destination queues are on disk (written
   * and synced) before this was sent. It says nothing about delivery. This is the only publish
   * outcome that promises durability.
   */
  | { readonly kind: "confirmed"; readonly messageId: string; readonly queues: readonly string[] }
  /** No queue is bound to the routing key. Nothing was enqueued. */
  | { readonly kind: "unroutable" }
  /**
   * The broker is full and definitely refused the message: zero queue copies exist and no
   * capacity was used, so publishing it again later cannot create a duplicate. Back off
   * before retrying (the SDK never retries for you). "copy_budget" means too many unfinished
   * queue copies; "byte_budget" means too many retained payload bytes. Both clear as workers
   * acknowledge work. "record_size" (durable mode) means the message plus its destination names
   * cannot fit in one journal record, and will not fit until fewer queues are bound to the key.
   * "disk_space" (durable mode) means the broker's disk is below its reserve: back off and retry later.
   * This differs from a ConnectionClosedError, where the outcome may be unknown.
   */
  | { readonly kind: "rejected"; readonly reason: RejectReason };

export type ClaimResult =
  | {
      readonly kind: "delivery";
      readonly queue: string;
      /** Stable across every delivery attempt and every queue copy of the message. */
      readonly messageId: string;
      /** Identifies this one delivery attempt. Needed to acknowledge it. */
      readonly deliveryId: string;
      readonly payload: Uint8Array;
      /**
       * true guarantees this copy was handed out before and that attempt was lost (its worker
       * disconnected). false guarantees nothing, so do not read it as "first time". Either way
       * the handler must be idempotent; deduplicate on messageId, never on deliveryId.
       */
      readonly redelivered: boolean;
    }
  /**
   * Nothing is ready in that queue. This connection has credit; there is just no work right
   * now. The broker neither pushes nor holds the request open, so when to ask again is the
   * caller's decision.
   */
  | { readonly kind: "empty" }
  /**
   * This connection already holds its prefetch limit of unacknowledged deliveries, across all
   * queues. Do not retry in a loop: the claim cannot succeed until a held delivery is
   * acknowledged on this connection. The queue may well have work.
   */
  | { readonly kind: "at_limit" };

export type AcknowledgeResult =
  /** Memory-mode broker: valid, recorded in the broker's memory only. NOT durable; the copy is redelivered after a restart. */
  | { readonly kind: "accepted" }
  /**
   * Durable-mode broker: valid, and this queue copy's completion is on disk. It will never be
   * redelivered. It says nothing about the message's copies in other queues.
   */
  | { readonly kind: "ack_confirmed" }
  /** Not the current attempt, or not owned by this connection. Nothing changed. */
  | { readonly kind: "stale" };

/** The broker rejected a well-formed request. `code` is a stable protocol error code. */
export class BrokerError extends Error {
  readonly code: ErrorCode;
  constructor(code: ErrorCode, message: string) {
    super(message);
    this.name = "BrokerError";
    this.code = code;
  }
}

/**
 * The connection ended before this request got a response.
 *
 * - outcome "not-sent": the request was never written, so it was definitely not applied.
 * - outcome "unknown": the request was written to the socket. The broker may or may not
 *   have applied it, and the SDK cannot tell. It is never retried automatically. For a
 *   publish this means the message may exist and a retry may duplicate it. For an
 *   acknowledgement the delivery may or may not have been completed. For a claim a
 *   delivery may now be outstanding to this (dead) connection.
 */
export class ConnectionClosedError extends Error {
  readonly outcome: "not-sent" | "unknown";
  constructor(outcome: "not-sent" | "unknown", reason: string, options?: ErrorOptions) {
    super(
      outcome === "unknown"
        ? `${reason}; the request was sent and its outcome is unknown`
        : `${reason}; the request was not sent`,
      options,
    );
    this.name = "ConnectionClosedError";
    this.outcome = outcome;
  }
}

/** Too many requests are already waiting on this connection. The request was not sent. */
export class ClientOverloadedError extends Error {
  constructor(maxQueued: number) {
    super(`too many requests waiting on this connection (limit ${maxQueued}); the request was not sent`);
    this.name = "ClientOverloadedError";
  }
}

/** Result of declareQueue and bind. `durable` is true when the broker confirmed the change is on disk (durable mode). */
export interface DeclarationResult {
  readonly durable: boolean;
}

export interface ConnectOptions {
  readonly host?: string;
  readonly port: number;
  /** Requests written to the socket and awaiting a response. Default 16. */
  readonly maxInFlight?: number;
  /** Further requests held back locally, waiting for a slot or for socket drain. Default 128. */
  readonly maxQueued?: number;
}

interface PendingRequest {
  readonly id: string;
  readonly frame: Buffer;
  readonly resolve: (result: WireResult) => void;
  readonly reject: (error: Error) => void;
}

function assertName(value: unknown, field: string, allowEmpty: boolean): asserts value is string {
  if (typeof value !== "string") throw new TypeError(`${field} must be a string`);
  if (!allowEmpty && value.length === 0) throw new TypeError(`${field} must not be empty`);
  if (Buffer.byteLength(value, "utf8") > MAX_NAME_BYTES) {
    throw new RangeError(`${field} must be at most ${MAX_NAME_BYTES} UTF-8 bytes`);
  }
}

function positiveInt(value: number | undefined, fallback: number, min: number, name: string): number {
  const v = value ?? fallback;
  if (!Number.isInteger(v) || v < min) throw new RangeError(`${name} must be an integer >= ${min}`);
  return v;
}

export class BrokerClient {
  readonly #socket: net.Socket;
  readonly #maxInFlight: number;
  readonly #maxQueued: number;
  readonly #decoder = new FrameDecoder(MAX_FRAME_BYTES);
  /** Written, awaiting a response. */
  readonly #inFlight = new Map<string, PendingRequest>();
  /** Not yet written. */
  readonly #waiting: PendingRequest[] = [];
  #nextId = 1;
  #awaitingDrain = false;
  /** A pong is written but not yet flushed. At most one is ever pending, so pings cannot pile up behind a blocked write. */
  #pongPending = false;
  #socketError: Error | undefined;
  #failure: { reason: string; cause: unknown } | undefined;

  /** Resolves (never rejects) once the connection is fully closed and all callers have settled. */
  readonly closed: Promise<void>;

  private constructor(socket: net.Socket, options: ConnectOptions) {
    this.#socket = socket;
    this.#maxInFlight = positiveInt(options.maxInFlight, 16, 1, "maxInFlight");
    this.#maxQueued = positiveInt(options.maxQueued, 128, 0, "maxQueued");

    socket.setNoDelay(true);
    // The error is kept as the cause; 'close' always follows and settles everything.
    socket.on("error", (err) => {
      this.#socketError = err;
    });
    socket.on("data", (chunk: Buffer) => this.#onData(chunk));
    this.closed = new Promise((resolve) => {
      socket.once("close", () => {
        this.#fail("connection closed", this.#socketError);
        resolve();
      });
    });
  }

  /** Opens a connection. Rejects if it cannot be established. */
  static connect(options: ConnectOptions): Promise<BrokerClient> {
    positiveInt(options.maxInFlight, 16, 1, "maxInFlight");
    positiveInt(options.maxQueued, 128, 0, "maxQueued");
    return new Promise((resolve, reject) => {
      const socket = net.connect({ host: options.host ?? "127.0.0.1", port: options.port });
      socket.once("error", reject);
      socket.once("connect", () => {
        socket.off("error", reject);
        resolve(new BrokerClient(socket, options));
      });
    });
  }

  async declareQueue(queue: string): Promise<DeclarationResult> {
    assertName(queue, "queue", false);
    const result = await this.#call({ op: "declareQueue", queue }, ["declared", "declare_confirmed"]);
    return { durable: result.kind === "declare_confirmed" };
  }

  async bind(options: { readonly queue: string; readonly routingKey: string }): Promise<DeclarationResult> {
    assertName(options.queue, "queue", false);
    assertName(options.routingKey, "routingKey", true);
    const result = await this.#call({ op: "bind", queue: options.queue, routingKey: options.routingKey }, ["bound", "bind_confirmed"]);
    return { durable: result.kind === "bind_confirmed" };
  }

  /**
   * Never retried automatically: after a ConnectionClosedError with outcome "unknown", retrying may duplicate.
   * That includes a durable broker's storage failure: the message may be on disk even though it was never confirmed.
   */
  async publish(options: { readonly routingKey: string; readonly payload: Uint8Array }): Promise<PublishResult> {
    assertName(options.routingKey, "routingKey", true);
    if (!(options.payload instanceof Uint8Array)) throw new TypeError("payload must be a Uint8Array");
    const result = await this.#call({ op: "publish", routingKey: options.routingKey, payload: options.payload }, [
      "enqueued",
      "confirmed",
      "unroutable",
      "rejected",
    ]);
    switch (result.kind) {
      case "enqueued":
      case "confirmed":
        return { kind: result.kind, messageId: result.messageId, queues: result.queues };
      case "rejected":
        return { kind: "rejected", reason: result.reason };
      default:
        return { kind: "unroutable" };
    }
  }

  async claim(options: { readonly queue: string }): Promise<ClaimResult> {
    assertName(options.queue, "queue", false);
    const result = await this.#call({ op: "claim", queue: options.queue }, ["delivery", "empty", "at_limit"]);
    switch (result.kind) {
      case "delivery":
        return {
          kind: "delivery",
          queue: result.queue,
          messageId: result.messageId,
          deliveryId: result.deliveryId,
          payload: payloadFromBase64(result.payload),
          redelivered: result.redelivered,
        };
      case "at_limit":
        return { kind: "at_limit" };
      default:
        return { kind: "empty" };
    }
  }

  /**
   * Never retried automatically: after a ConnectionClosedError with outcome "unknown", the delivery may or may not be completed
   * (the broker may have made the completion durable even though the confirmation never arrived).
   */
  async acknowledge(options: { readonly queue: string; readonly deliveryId: string }): Promise<AcknowledgeResult> {
    assertName(options.queue, "queue", false);
    assertName(options.deliveryId, "deliveryId", false);
    const result = await this.#call({ op: "acknowledge", queue: options.queue, deliveryId: options.deliveryId }, [
      "accepted",
      "ack_confirmed",
      "stale",
    ]);
    return { kind: result.kind };
  }

  /** Closes the connection. Requests still waiting settle with ConnectionClosedError. */
  close(): Promise<void> {
    this.#fail("client closed the connection", undefined);
    return this.closed;
  }

  async #call<K extends WireResult["kind"]>(
    request: Request,
    expected: readonly K[],
  ): Promise<Extract<WireResult, { kind: K }>> {
    const result = await this.#submit(request);
    if (!(expected as readonly string[]).includes(result.kind)) {
      const error = new Error(`protocol violation: unexpected result ${JSON.stringify(result.kind)} for ${request.op}`);
      this.#fail("protocol violation", error);
      throw error;
    }
    return result as Extract<WireResult, { kind: K }>;
  }

  #submit(request: Request): Promise<WireResult> {
    if (this.#failure !== undefined) {
      return Promise.reject(new ConnectionClosedError("not-sent", this.#failure.reason, { cause: this.#failure.cause }));
    }
    if (this.#inFlight.size + this.#waiting.length >= this.#maxInFlight + this.#maxQueued) {
      return Promise.reject(new ClientOverloadedError(this.#maxQueued));
    }
    const id = String(this.#nextId++);
    return new Promise((resolve, reject) => {
      this.#waiting.push({ id, frame: encodeRequestFrame(id, request), resolve, reject });
      this.#pump();
    });
  }

  /** Writes waiting requests while there is an in-flight slot and the socket is not backed up. */
  #pump(): void {
    while (!this.#awaitingDrain && this.#inFlight.size < this.#maxInFlight) {
      const next = this.#waiting.shift();
      if (next === undefined) return;
      this.#inFlight.set(next.id, next);
      if (!this.#socket.write(next.frame)) {
        this.#awaitingDrain = true;
        this.#socket.once("drain", () => {
          this.#awaitingDrain = false;
          this.#pump();
        });
      }
    }
  }

  #onData(chunk: Buffer): void {
    const batch = this.#decoder.push(chunk);
    for (const frame of batch.frames) {
      if (this.#failure !== undefined) return;
      const parsed = parseServerFrame(frame);
      if (parsed.kind === "invalid") return this.#fail("protocol violation", new Error("unparseable response frame"));
      if (parsed.kind === "ping") {
        // Answered here, automatically, whether or not requests are pending or the caller is busy
        // with a long job. Heartbeats never touch request state, so they cannot settle anything.
        this.#answerPing();
        continue;
      }

      const response = parsed.response;
      if (response.id === null) {
        // Connection-level error (for example frame_too_large). The broker closes after sending it.
        return this.#fail(
          "broker reported a connection error",
          new BrokerError(response.ok ? "internal_error" : response.error.code, response.ok ? "unexpected" : response.error.message),
        );
      }
      const pending = this.#inFlight.get(response.id);
      if (pending === undefined) return this.#fail("protocol violation", new Error(`response for unknown request ${response.id}`));

      this.#inFlight.delete(response.id);
      if (response.ok) pending.resolve(response.result);
      else pending.reject(new BrokerError(response.error.code, response.error.message));
    }
    if (batch.overflow) this.#fail("protocol violation", new Error("response frame too large"));
    this.#pump();
  }

  #answerPing(): void {
    if (this.#pongPending) return;
    this.#pongPending = true;
    this.#socket.write(PONG_FRAME, () => {
      this.#pongPending = false;
    });
  }

  /** Idempotent. Settles every pending caller exactly once and releases all request state. */
  #fail(reason: string, cause: unknown): void {
    if (this.#failure !== undefined) return;
    this.#failure = { reason, cause };

    const written = [...this.#inFlight.values()];
    const unsent = this.#waiting.splice(0);
    this.#inFlight.clear();
    for (const p of written) p.reject(new ConnectionClosedError("unknown", reason, { cause }));
    for (const p of unsent) p.reject(new ConnectionClosedError("not-sent", reason, { cause }));
    this.#socket.destroy();
  }
}
