// In-memory queue and direct-routing core. Transport-independent: callers drive it directly.
//
// IMPORTANT: everything here is volatile state, and this module never touches a disk. Its own
// results therefore never mean "durably confirmed" in the sense of docs/broker-contract.md:
//   - publish returns `enqueued`, not a producer confirmation;
//   - acknowledge returns `accepted` (the contract's "ack accepted"), not ack-confirmed.
// Durable mode drives the same state in two steps (see durable.ts): reservePublish/beginAcknowledge
// validate and reserve now, and commitPublish/finishAcknowledge apply the outcome only after the
// journal has made the record durable. Memory mode runs both steps back to back.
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
import { performance } from "node:perf_hooks";
import { Fifo } from "./fifo.ts";
import { encodedRecordBytes, JOURNAL_HEADER, publishRecordBytes, type JournalRecord } from "./journal-format.ts";
import type { RecoveredState } from "./recovery.ts";

/** Stable for the life of a message; shared by all of its queue copies. */
export type MessageId = string & { readonly __brand: "MessageId" };
/** Identifies exactly one delivery attempt of one queue copy. Never reused. */
export type DeliveryId = string & { readonly __brand: "DeliveryId" };

export const DEFAULT_PREFETCH = 1;
/** Bounds the bytes of message payload held at once. Counted once per message, however many queues it reached. */
export const DEFAULT_MAX_RETAINED_PAYLOAD_BYTES = 64 * 1024 * 1024;
/** Bounds queue copies that are not complete: ready plus claimed. A message in N queues is N copies. */
export const DEFAULT_MAX_OUTSTANDING_COPIES = 10_000;

/**
 * Observation hooks. Each is called synchronously, once, at the moment the state change happens, and
 * must be constant-cost and must not throw. They never carry payloads. Nothing here affects behavior.
 */
export interface BrokerEvents {
  /** A publish became visible to claims (not called for state restored from a journal). */
  published?(event: { readonly messageId: string; readonly queues: readonly string[]; readonly payloadBytes: number }): void;
  /** A delivery attempt was granted. `attempt` counts attempts seen by this process (1 = first). */
  claimed?(event: {
    readonly queue: string;
    readonly messageId: string;
    readonly deliveryId: string;
    readonly consumer: string;
    readonly attempt: number;
    readonly redelivered: boolean;
  }): void;
  /** An attempt was revoked because its consumer is gone, and the copy returned to ready. */
  requeued?(event: { readonly queue: string; readonly messageId: string; readonly deliveryId: string; readonly consumer: string }): void;
  /** A queue copy became complete (its acknowledgement is durable in durable mode). Exactly once per copy. */
  completed?(event: { readonly queue: string; readonly messageId: string; readonly deliveryId: string; readonly consumer: string }): void;
}

export interface BrokerCoreOptions {
  /** Most deliveries one consumer may hold unacknowledged, across all queues. Default 1. */
  readonly prefetch?: number;
  readonly maxRetainedPayloadBytes?: number;
  readonly maxOutstandingCopies?: number;
  /** Observation hooks (metrics, timeline). Optional. */
  readonly events?: BrokerEvents;
}

/** Point-in-time state derived from the core's own structures, for the management API. Not a stored counter. */
export interface CoreInspection {
  readonly queues: ReadonlyArray<{
    readonly name: string;
    /** Claimable now: never claimed plus returned to ready. */
    readonly ready: number;
    /** Claimed and not yet acknowledged (the contract's In flight). */
    readonly inFlight: number;
    /** Acknowledgement accepted, completion not yet durable (the contract's Completing). */
    readonly completing: number;
    /** Distinct consumers (connections) holding at least one in-flight or completing delivery of this queue. */
    readonly holders: number;
    /**
     * performance.now() when the oldest ready copy became claimable in THIS process; null when nothing
     * is ready; undefined when it cannot be known (a ready copy restored from the journal).
     */
    readonly oldestReadyVisibleAt: number | null | undefined;
  }>;
  /** Per consumer identity: deliveries held. Consumers holding nothing are absent. */
  readonly consumers: ReadonlyMap<string, { readonly held: number; readonly completing: number; readonly oldestClaimedAt: number }>;
  readonly usage: BrokerUsage;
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
  /** Queues whose copy of this message is not yet complete, in original destination order. The payload is released when empty. */
  readonly owed: Set<string>;
}

/** One queue's obligation to deliver one message. */
interface QueueCopy {
  readonly message: StoredMessage;
  /** Position in broker-wide enqueue order. Used to keep original order when copies are requeued. */
  readonly seq: number;
  /** True once an attempt was lost to a known disconnect. */
  redelivered: boolean;
  /** Delivery attempts granted by this process. A restored copy starts at 0 whatever happened before the restart. */
  attempts: number;
  /** performance.now() when the copy became claimable, or undefined for a copy restored from the journal. */
  readonly visibleAt: number | undefined;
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
  /** performance.now() when this attempt was granted. */
  readonly claimedAt: number;
  /** Set once a valid acknowledgement started completing this copy and its record is not yet durable. */
  completion?: Completion;
}

/**
 * A publish that passed validation and holds budget, but is not visible to claims yet. Pass it to
 * commitPublish() once it is durable. Abandoning it without abortPublish() leaks its budget.
 */
export interface PublishReservation {
  readonly messageId: MessageId;
  readonly queues: readonly string[];
  readonly payload: Uint8Array;
  settled: boolean;
}

/** A queue copy whose acknowledgement was accepted and is waiting to become durable ("Completing"). */
export interface Completion {
  readonly messageId: MessageId;
  readonly queue: string;
  readonly deliveryId: DeliveryId;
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

export type ReservePublishResult =
  | { readonly kind: "reserved"; readonly reservation: PublishReservation }
  | { readonly kind: "unroutable" }
  | { readonly kind: "rejected"; readonly reason: RejectReason };

export type BeginAcknowledgeResult =
  /** First valid acknowledgement of this attempt: make the completion durable, then call finishAcknowledge. */
  | { readonly kind: "begin"; readonly completion: Completion }
  /** The same attempt is already Completing (contract W5): wait for that completion, change nothing. */
  | { readonly kind: "duplicate"; readonly completion: Completion }
  | { readonly kind: "stale" };

export interface BrokerUsage {
  /** Queue copies not yet complete (ready, claimed, or reserved by a publish awaiting durability). Compared with maxOutstandingCopies. */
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
  readonly #events: BrokerEvents;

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

  /** Messages with at least one copy not complete, in the order they became visible. What a journal snapshot is made of. */
  readonly #live = new Map<MessageId, StoredMessage>();

  #nextSeq = 0;
  #copies = 0;
  #bytes = 0;
  /** Encoded size of the records a snapshot of the durable state would hold (excluding the file header). */
  #liveRecordBytes = 0;

  constructor(options: BrokerCoreOptions = {}) {
    this.#prefetch = positiveInteger(options.prefetch, DEFAULT_PREFETCH, "prefetch");
    this.#maxBytes = positiveInteger(options.maxRetainedPayloadBytes, DEFAULT_MAX_RETAINED_PAYLOAD_BYTES, "maxRetainedPayloadBytes");
    this.#maxCopies = positiveInteger(options.maxOutstandingCopies, DEFAULT_MAX_OUTSTANDING_COPIES, "maxOutstandingCopies");
    this.#events = options.events ?? {};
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
    if (this.#queues.has(name)) return;
    this.#queues.set(name, { fresh: new Fifo(), requeued: new Fifo() });
    this.#liveRecordBytes += encodedRecordBytes({ type: "declareQueue", queue: name });
  }

  hasQueue(name: string): boolean {
    return this.#queues.has(name);
  }

  isBound(options: { readonly queue: string; readonly routingKey: string }): boolean {
    return this.#bindings.get(options.routingKey)?.has(options.queue) ?? false;
  }

  /** Queues a message published with this routing key would reach right now (distinct, in binding order). */
  route(routingKey: string): readonly string[] {
    const destinations = this.#bindings.get(routingKey);
    return destinations === undefined ? [] : [...destinations];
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
    if (!bound.has(queue)) this.#liveRecordBytes += encodedRecordBytes({ type: "bind", queue, routingKey });
    bound.add(queue);
  }

  /**
   * Resolves destination queues now, checks every budget, then enqueues one independent copy
   * per queue. Either all copies are enqueued or none is. Later bindings never receive this
   * message. Identical content published twice is two messages. The payload is copied: later
   * changes to the caller's buffer do not affect the message.
   */
  publish(options: { readonly routingKey: string; readonly payload: Uint8Array }): PublishResult {
    const reserved = this.reservePublish(options);
    if (reserved.kind !== "reserved") return reserved;
    this.commitPublish(reserved.reservation);
    const { messageId, queues } = reserved.reservation;
    return { kind: "enqueued", messageId, queues };
  }

  /**
   * First half of a publish: resolves destinations, checks every budget, and holds the capacity
   * (so concurrent publishes cannot oversubscribe while a record is being written). Nothing is
   * claimable until commitPublish(). Same results as publish() except `reserved`.
   */
  reservePublish(options: { readonly routingKey: string; readonly payload: Uint8Array }): ReservePublishResult {
    const { routingKey, payload } = options;
    if (typeof routingKey !== "string") throw new TypeError("routing key must be a string");
    if (!(payload instanceof Uint8Array)) throw new TypeError("payload must be a Uint8Array");

    const destinations = this.#bindings.get(routingKey);
    if (destinations === undefined || destinations.size === 0) return { kind: "unroutable" };

    // Every applicable budget is checked before anything is mutated.
    if (this.#copies + destinations.size > this.#maxCopies) return { kind: "rejected", reason: "copy_budget" };
    if (this.#bytes + payload.byteLength > this.#maxBytes) return { kind: "rejected", reason: "byte_budget" };

    const queues = [...destinations];
    this.#copies += queues.length;
    this.#bytes += payload.byteLength;
    return {
      kind: "reserved",
      reservation: { messageId: randomUUID() as MessageId, queues, payload: new Uint8Array(payload), settled: false },
    };
  }

  /** Second half: makes every reserved copy ready at once. A reservation settles exactly once. */
  commitPublish(reservation: PublishReservation): void {
    if (reservation.settled) throw new Error("publish reservation already settled");
    reservation.settled = true;
    this.#makeReady(reservation.messageId, reservation.payload, reservation.queues, false);
    this.#events.published?.({ messageId: reservation.messageId, queues: reservation.queues, payloadBytes: reservation.payload.byteLength });
  }

  #makeReady(id: MessageId, payload: Uint8Array, queues: readonly string[], restored: boolean): void {
    const message: StoredMessage = { id, payload, owed: new Set(queues) };
    this.#live.set(id, message);
    this.#liveRecordBytes += publishRecordBytes(id, queues, payload.byteLength);
    const visibleAt = restored ? undefined : performance.now();
    for (const name of queues) {
      this.#queues.get(name)!.fresh.push({ message, seq: this.#nextSeq++, redelivered: false, attempts: 0, visibleAt });
    }
    if (restored) {
      // Reservation already counted these in live publishing; restoring counts them here.
      this.#copies += queues.length;
      this.#bytes += payload.byteLength;
    }
  }

  /**
   * Loads state recovered from a journal into an EMPTY core, before anything is served. This is
   * not a publish: it bypasses admission (history may have peaked above today's limits, and the
   * final backlog may exceed a lowered budget), and writes nothing. Every remaining queue copy
   * becomes ready, in publish order, with redelivered=false (the disk cannot say whether it was
   * ever dispatched; contract A6). Copy and byte accounting are rebuilt exactly. If the backlog
   * exceeds a budget, every copy is kept, claims drain it, and new publishes are rejected until
   * it fits.
   */
  restore(state: RecoveredState): void {
    if (this.#queues.size > 0 || this.#bindings.size > 0 || this.#live.size > 0 || this.#copies > 0) {
      throw new Error("restore() requires an empty core");
    }
    for (const queue of state.queues) this.declareQueue(queue);
    for (const binding of state.bindings) this.bind(binding);
    for (const message of state.messages) this.#makeReady(message.id as MessageId, new Uint8Array(message.payload), message.owed, true);
  }

  /**
   * The journal records that reproduce the current durable state, as a compacted journal body:
   * topology, then each live message once, with only the destinations it still owes, in order.
   * Transient state (claims, credit) is not part of it. Lazy: valid only while no durable
   * mutation is applied, which the journal guarantees while it writes a replacement.
   */
  *snapshotRecords(): Generator<JournalRecord> {
    for (const queue of this.#queues.keys()) yield { type: "declareQueue", queue };
    for (const [routingKey, queues] of this.#bindings) for (const queue of queues) yield { type: "bind", queue, routingKey };
    for (const message of this.#live.values()) {
      yield { type: "publish", messageId: message.id, queues: [...message.owed], payload: message.payload };
    }
  }

  /** Size in bytes a freshly compacted journal of the current durable state would have. */
  get liveJournalBytes(): number {
    return JOURNAL_HEADER.length + this.#liveRecordBytes;
  }

  /** Releases a reservation whose record was definitely not written. */
  abortPublish(reservation: PublishReservation): void {
    if (reservation.settled) throw new Error("publish reservation already settled");
    reservation.settled = true;
    this.#copies -= reservation.queues.length;
    this.#bytes -= reservation.payload.byteLength;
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
    copy.attempts++;
    this.#outstanding.set(deliveryId, { queue, consumer, copy, claimedAt: performance.now() });
    if (held === undefined) this.#held.set(consumer, new Set([deliveryId]));
    else held.add(deliveryId);

    this.#events.claimed?.({ queue, messageId: copy.message.id, deliveryId, consumer, attempt: copy.attempts, redelivered: copy.redelivered });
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
    const begun = this.beginAcknowledge(options);
    if (begun.kind !== "begin") return { kind: "stale" };
    this.finishAcknowledge(begun.completion);
    return { kind: "accepted" };
  }

  /**
   * First half of an acknowledgement. Validates ownership once (same rules as acknowledge()) and
   * moves the copy to Completing: it stays outstanding, keeps its capacity and the consumer's
   * credit, and can no longer be requeued by releaseConsumer(). Another acknowledgement of the
   * same attempt meanwhile is a `duplicate` of this one and changes nothing.
   */
  beginAcknowledge(options: {
    readonly queue: string;
    readonly consumer: string;
    readonly deliveryId: string;
  }): BeginAcknowledgeResult {
    const { queue, consumer, deliveryId } = options;
    const delivery = this.#outstanding.get(deliveryId as DeliveryId);
    if (delivery === undefined || delivery.queue !== queue || delivery.consumer !== consumer) {
      return { kind: "stale" };
    }
    if (delivery.completion !== undefined) return { kind: "duplicate", completion: delivery.completion };

    delivery.completion = { messageId: delivery.copy.message.id, queue, deliveryId: deliveryId as DeliveryId };
    return { kind: "begin", completion: delivery.completion };
  }

  /**
   * Second half, called once the completion is durable (or at once in memory mode). Releases the
   * consumer's credit (if that consumer is still connected), the copy's capacity, and the
   * payload's capacity when this was the message's last incomplete copy. Exactly once: a repeat
   * call, or a completion that is no longer current, does nothing and returns false.
   */
  finishAcknowledge(completion: Completion): boolean {
    const delivery = this.#outstanding.get(completion.deliveryId);
    if (delivery === undefined || delivery.completion !== completion) return false;

    this.#outstanding.delete(completion.deliveryId);
    const held = this.#held.get(delivery.consumer);
    if (held !== undefined) {
      held.delete(completion.deliveryId);
      if (held.size === 0) this.#held.delete(delivery.consumer);
    }

    this.#copies--;
    const message = delivery.copy.message;
    message.owed.delete(completion.queue);
    this.#liveRecordBytes -= 2 + Buffer.byteLength(completion.queue, "utf8");
    if (message.owed.size === 0) {
      this.#bytes -= message.payload.byteLength;
      this.#live.delete(message.id);
      this.#liveRecordBytes -= publishRecordBytes(message.id, [], message.payload.byteLength);
    }
    this.#events.completed?.({ queue: completion.queue, messageId: message.id, deliveryId: completion.deliveryId, consumer: delivery.consumer });
    return true;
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
   * Copies that are Completing (acknowledged, awaiting durability) are not returned.
   *
   * @returns how many copies were returned to ready
   */
  releaseConsumer(consumer: string): number {
    const held = this.#held.get(consumer);
    if (held === undefined) return 0;
    this.#held.delete(consumer);

    const returned: Array<{ queue: string; copy: QueueCopy; deliveryId: DeliveryId }> = [];
    for (const deliveryId of held) {
      const delivery = this.#outstanding.get(deliveryId)!;
      // A Completing copy is not requeued: its acknowledgement was accepted, so its fate is decided
      // by whether that record becomes durable. It stays outstanding until finishAcknowledge().
      if (delivery.completion !== undefined) continue;
      this.#outstanding.delete(deliveryId);
      returned.push({ queue: delivery.queue, copy: delivery.copy, deliveryId });
    }
    returned.sort((a, b) => a.copy.seq - b.copy.seq);
    for (const { queue, copy } of returned) {
      copy.redelivered = true;
      this.#queues.get(queue)!.requeued.push(copy);
    }
    if (this.#events.requeued !== undefined) {
      for (const { queue, copy, deliveryId } of returned) {
        this.#events.requeued({ queue, messageId: copy.message.id, deliveryId, consumer });
      }
    }
    return returned.length;
  }

  /**
   * Derives the management view from authoritative state. Cost is proportional to the number of
   * queues plus claimed deliveries (bounded by credit times connections), never to the backlog.
   */
  inspect(): CoreInspection {
    const perQueue = new Map<string, { inFlight: number; completing: number; holders: Set<string> }>();
    const consumers = new Map<string, { held: number; completing: number; oldestClaimedAt: number }>();
    for (const delivery of this.#outstanding.values()) {
      let q = perQueue.get(delivery.queue);
      if (q === undefined) perQueue.set(delivery.queue, (q = { inFlight: 0, completing: 0, holders: new Set() }));
      let c = consumers.get(delivery.consumer);
      if (c === undefined) consumers.set(delivery.consumer, (c = { held: 0, completing: 0, oldestClaimedAt: delivery.claimedAt }));
      c.held++;
      c.oldestClaimedAt = Math.min(c.oldestClaimedAt, delivery.claimedAt);
      q.holders.add(delivery.consumer);
      if (delivery.completion !== undefined) {
        q.completing++;
        c.completing++;
      } else q.inFlight++;
    }
    const queues = [...this.#queues].map(([name, state]) => {
      const held = perQueue.get(name);
      const requeuedHead = state.requeued.peek();
      const freshHead = state.fresh.peek();
      const ready = state.requeued.size + state.fresh.size;
      let oldest: number | null | undefined = null;
      if (ready > 0) {
        // The oldest ready copy is one of the two line heads. A head restored from the journal has no known time.
        const heads = [requeuedHead, freshHead].filter((h) => h !== undefined);
        oldest = heads.some((h) => h.visibleAt === undefined) ? undefined : Math.min(...heads.map((h) => h.visibleAt!));
      }
      return {
        name,
        ready,
        inFlight: held?.inFlight ?? 0,
        completing: held?.completing ?? 0,
        holders: held?.holders.size ?? 0,
        oldestReadyVisibleAt: oldest,
      };
    });
    return { queues, consumers, usage: this.usage };
  }
}
