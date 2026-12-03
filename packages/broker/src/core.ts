// In-memory queue and direct-routing core. Transport-independent: callers drive it directly.
//
// IMPORTANT: everything here is volatile state. Nothing is written anywhere, so no result
// from this module means "durably confirmed" in the sense of docs/broker-contract.md:
//   - publish returns `enqueued`, not a producer confirmation;
//   - acknowledge returns `accepted` (the contract's "ack accepted"), not ack-confirmed.
// A later milestone adds durability and decides when the stronger results may be sent.
//
// Routing model: the contract defines no exchanges, so there is one implicit direct
// exchange. A message goes to every queue bound to exactly its routing key.
//
// Flow control, in three independent pieces:
//   1. Consumer credit (prefetch): a consumer identity may hold at most `prefetch`
//      unacknowledged deliveries across ALL queues. A claim at the limit gets `at_limit`.
//   2. Admission budgets: broker-wide caps on retained payload bytes and on queue copies
//      that are not yet complete. A publish that would exceed either is `rejected` whole.
//   3. Requeue: releaseConsumer() returns a lost consumer's deliveries to ready.

import { randomUUID } from "node:crypto";
import { Fifo } from "./fifo.ts";

/** Stable for the life of a message; shared by all of its queue copies. */
export type MessageId = string & { readonly __brand: "MessageId" };
/** Identifies exactly one delivery attempt of one queue copy. Never reused. */
export type DeliveryId = string & { readonly __brand: "DeliveryId" };

export const DEFAULT_PREFETCH = 1;
/** Bounds the bytes of message payload held at once. Counted once per message, however many queues it reached. */
export const DEFAULT_MAX_RETAINED_PAYLOAD_BYTES = 64 * 1024 * 1024;
/** Bounds queue copies that are not complete: ready plus claimed. A message in N queues is N copies. */
export const DEFAULT_MAX_OUTSTANDING_COPIES = 10_000;

export interface BrokerCoreOptions {
  /** Most deliveries one consumer may hold unacknowledged, across all queues. Default 1. */
  readonly prefetch?: number;
  readonly maxRetainedPayloadBytes?: number;
  readonly maxOutstandingCopies?: number;
}

export class UnknownQueueError extends Error {
  readonly queue: string;
  constructor(queue: string) {
    super(`queue is not declared: ${JSON.stringify(queue)}`);
    this.name = "UnknownQueueError";
    this.queue = queue;
  }
}

/** One message as retained by the broker. A single instance is shared by all queue copies. */
interface StoredMessage {
  readonly id: MessageId;
  readonly payload: Uint8Array;
  /** Queue copies of this message that are not yet complete. The payload is released at 0. */
  remaining: number;
}

/** One queue's obligation to deliver one message. */
interface QueueCopy {
  readonly message: StoredMessage;
  /** Position in broker-wide enqueue order. Used to keep original order when copies are requeued. */
  readonly seq: number;
  /** True once an attempt was lost to a known disconnect. */
  redelivered: boolean;
}

interface QueueState {
  /** Never claimed. First-delivery order is publish order. */
  readonly fresh: Fifo<QueueCopy>;
  /** Returned by releaseConsumer(). Served before `fresh`. */
  readonly requeued: Fifo<QueueCopy>;
}

interface OutstandingDelivery {
  readonly queue: string;
  readonly consumer: string;
  readonly copy: QueueCopy;
}

export type RejectReason = "copy_budget" | "byte_budget";

export type PublishResult =
  /** Recorded in memory for every queue in `queues` (distinct, in binding order). Not durable. */
  | { readonly kind: "enqueued"; readonly messageId: MessageId; readonly queues: readonly string[] }
  /** No queue is bound to the routing key. Nothing was enqueued and no capacity was used. */
  | { readonly kind: "unroutable" }
  /**
   * A budget would be exceeded. Definitely refused: zero copies were enqueued and no capacity
   * was used, so the caller may safely publish again later.
   */
  | { readonly kind: "rejected"; readonly reason: RejectReason };

export type ClaimResult =
  | {
      readonly kind: "delivery";
      readonly queue: string;
      readonly messageId: MessageId;
      readonly deliveryId: DeliveryId;
      /** A private copy. Mutating it affects nothing inside the broker. */
      readonly payload: Uint8Array;
      /** true guarantees an earlier attempt existed. false guarantees nothing (contract A6). */
      readonly redelivered: boolean;
    }
  /** Nothing is ready in this queue (and the consumer has credit). */
  | { readonly kind: "empty" }
  /** This consumer already holds `prefetch` deliveries. Acknowledge one before claiming. */
  | { readonly kind: "at_limit" };

export type AcknowledgeResult =
  /** Valid: this queue copy is now complete. In memory only, not durable. */
  | { readonly kind: "accepted" }
  /**
   * Not the current attempt, or not owned by this consumer or queue. Covers unknown and
   * repeated acknowledgements. No state changed anywhere, and no credit was released.
   */
  | { readonly kind: "stale" };

export interface BrokerUsage {
  /** Queue copies not yet complete (ready plus claimed). Compared with maxOutstandingCopies. */
  readonly outstandingCopies: number;
  /** Of those, copies currently claimed by a consumer. */
  readonly deliveriesInFlight: number;
  /** Payload bytes retained, counting each message once. Compared with maxRetainedPayloadBytes. */
  readonly retainedPayloadBytes: number;
}

function requireNonEmptyString(value: unknown, what: string): asserts value is string {
  if (typeof value !== "string" || value.length === 0) throw new TypeError(`${what} must be a non-empty string`);
}

function positiveInteger(value: number | undefined, fallback: number, name: string): number {
  const v = value ?? fallback;
  if (!Number.isSafeInteger(v) || v < 1) throw new RangeError(`${name} must be a positive integer`);
  return v;
}

export class BrokerCore {
  readonly #prefetch: number;
  readonly #maxBytes: number;
  readonly #maxCopies: number;

  readonly #queues = new Map<string, QueueState>();
  /** Routing key -> distinct queue names. Set keeps insertion order and ignores duplicates. */
  readonly #bindings = new Map<string, Set<string>>();
  /** Claimed, unacknowledged copies by delivery ID. */
  readonly #outstanding = new Map<DeliveryId, OutstandingDelivery>();
  /**
   * Delivery IDs held per consumer. An entry exists only while the consumer holds something,
   * so size is proportional to live deliveries and nothing is kept for idle or departed consumers.
   * Its size is the consumer's used credit.
   */
  readonly #held = new Map<string, Set<DeliveryId>>();

  #nextSeq = 0;
  #copies = 0;
  #bytes = 0;

  constructor(options: BrokerCoreOptions = {}) {
    this.#prefetch = positiveInteger(options.prefetch, DEFAULT_PREFETCH, "prefetch");
    this.#maxBytes = positiveInteger(options.maxRetainedPayloadBytes, DEFAULT_MAX_RETAINED_PAYLOAD_BYTES, "maxRetainedPayloadBytes");
    this.#maxCopies = positiveInteger(options.maxOutstandingCopies, DEFAULT_MAX_OUTSTANDING_COPIES, "maxOutstandingCopies");
  }

  /** Current budget usage. Claiming, requeueing and redelivery never change it; only publish and acknowledge do. */
  get usage(): BrokerUsage {
    return {
      outstandingCopies: this.#copies,
      deliveriesInFlight: this.#outstanding.size,
      retainedPayloadBytes: this.#bytes,
    };
  }

  /** Declares a queue. Declaring an existing queue changes nothing. */
  declareQueue(name: string): void {
    requireNonEmptyString(name, "queue name");
    if (!this.#queues.has(name)) this.#queues.set(name, { fresh: new Fifo(), requeued: new Fifo() });
  }

  /** Binds a declared queue to an exact routing key. Repeating a binding changes nothing. */
  bind(options: { readonly queue: string; readonly routingKey: string }): void {
    const { queue, routingKey } = options;
    if (typeof routingKey !== "string") throw new TypeError("routing key must be a string");
    if (!this.#queues.has(queue)) throw new UnknownQueueError(queue);

    let bound = this.#bindings.get(routingKey);
    if (bound === undefined) {
      bound = new Set();
      this.#bindings.set(routingKey, bound);
    }
    bound.add(queue);
  }

  /**
   * Resolves destination queues now, checks every budget, then enqueues one independent copy
   * per queue. Either all copies are enqueued or none is. Later bindings never receive this
   * message. Identical content published twice is two messages. The payload is copied: later
   * changes to the caller's buffer do not affect the message.
   */
  publish(options: { readonly routingKey: string; readonly payload: Uint8Array }): PublishResult {
    const { routingKey, payload } = options;
    if (typeof routingKey !== "string") throw new TypeError("routing key must be a string");
    if (!(payload instanceof Uint8Array)) throw new TypeError("payload must be a Uint8Array");

    const destinations = this.#bindings.get(routingKey);
    if (destinations === undefined || destinations.size === 0) return { kind: "unroutable" };

    // Every applicable budget is checked before anything is mutated.
    if (this.#copies + destinations.size > this.#maxCopies) return { kind: "rejected", reason: "copy_budget" };
    if (this.#bytes + payload.byteLength > this.#maxBytes) return { kind: "rejected", reason: "byte_budget" };

    const queues = [...destinations];
    const message: StoredMessage = {
      id: randomUUID() as MessageId,
      payload: new Uint8Array(payload),
      remaining: queues.length,
    };
    for (const name of queues) {
      this.#queues.get(name)!.fresh.push({ message, seq: this.#nextSeq++, redelivered: false });
    }
    this.#copies += queues.length;
    this.#bytes += message.payload.byteLength;
    return { kind: "enqueued", messageId: message.id, queues };
  }

  /**
   * Gives `consumer` the next ready copy in `queue`, if it has credit. Order of checks:
   * unknown queue throws; a consumer already holding `prefetch` deliveries gets `at_limit`
   * (even if the queue is empty); then an empty queue gets `empty`.
   *
   * Requeued copies are served before never-claimed ones; otherwise oldest first. The copy
   * moves to outstanding before this returns, so two callers can never own the same copy.
   */
  claim(options: { readonly queue: string; readonly consumer: string }): ClaimResult {
    const { queue, consumer } = options;
    requireNonEmptyString(consumer, "consumer");
    const state = this.#queues.get(queue);
    if (state === undefined) throw new UnknownQueueError(queue);

    const held = this.#held.get(consumer);
    if (held !== undefined && held.size >= this.#prefetch) return { kind: "at_limit" };

    const copy = state.requeued.shift() ?? state.fresh.shift();
    if (copy === undefined) return { kind: "empty" };

    const deliveryId = randomUUID() as DeliveryId;
    this.#outstanding.set(deliveryId, { queue, consumer, copy });
    if (held === undefined) this.#held.set(consumer, new Set([deliveryId]));
    else held.add(deliveryId);

    return {
      kind: "delivery",
      queue,
      messageId: copy.message.id,
      deliveryId,
      payload: new Uint8Array(copy.message.payload),
      redelivered: copy.redelivered,
    };
  }

  /**
   * Completes one queue copy, only if `deliveryId` is currently outstanding for this exact
   * queue and consumer. Anything else (unknown, already acknowledged, another consumer's,
   * another queue's) is `stale` and changes nothing: no completion, no credit, no capacity.
   * No acknowledged IDs are remembered.
   *
   * A valid acknowledgement releases the consumer's credit and the copy's capacity exactly
   * once, and the payload's capacity when this was the message's last incomplete copy.
   */
  acknowledge(options: {
    readonly queue: string;
    readonly consumer: string;
    readonly deliveryId: string;
  }): AcknowledgeResult {
    const { queue, consumer, deliveryId } = options;
    const delivery = this.#outstanding.get(deliveryId as DeliveryId);
    if (delivery === undefined || delivery.queue !== queue || delivery.consumer !== consumer) {
      return { kind: "stale" };
    }

    this.#outstanding.delete(deliveryId as DeliveryId);
    const held = this.#held.get(consumer)!;
    held.delete(deliveryId as DeliveryId);
    if (held.size === 0) this.#held.delete(consumer);

    this.#copies--;
    const message = delivery.copy.message;
    if (--message.remaining === 0) this.#bytes -= message.payload.byteLength;
    return { kind: "accepted" };
  }

  /**
   * Called when a consumer is known to be gone. Returns each delivery it held to ready, marked
   * redelivered, keeping its message ID and queue (the next claim assigns a fresh delivery ID,
   * and the old one is dead). Copies already complete are untouched. The consumer's credit
   * disappears with its record.
   *
   * Ready order for returned copies: they are served before never-claimed copies; copies
   * returned together keep their original enqueue order; between disconnects, earlier returns
   * go first. The contract promises no order after a redelivery (section 7).
   *
   * Budget usage does not change: the copies are still outstanding. Safe to call more than
   * once or for an unknown consumer: only the first call does anything. Cost is proportional
   * to the number of deliveries the consumer held.
   *
   * @returns how many copies were returned to ready
   */
  releaseConsumer(consumer: string): number {
    const held = this.#held.get(consumer);
    if (held === undefined) return 0;
    this.#held.delete(consumer);

    const returned: Array<{ queue: string; copy: QueueCopy }> = [];
    for (const deliveryId of held) {
      const delivery = this.#outstanding.get(deliveryId)!;
      this.#outstanding.delete(deliveryId);
      returned.push({ queue: delivery.queue, copy: delivery.copy });
    }
    returned.sort((a, b) => a.copy.seq - b.copy.seq);
    for (const { queue, copy } of returned) {
      copy.redelivered = true;
      this.#queues.get(queue)!.requeued.push(copy);
    }
    return returned.length;
  }
}
