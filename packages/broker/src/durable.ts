// Durable mode: runs each state-changing operation as "validate and reserve now, apply after the
// journal made the record durable". Every method does its validation and reservation
// synchronously, in call order, before its first await, so concurrent callers are serialized by
// the core exactly as in memory mode; only the visible effect waits for the disk.
//
// What waits for durability, and why:
//   - declareQueue / bind: applied to the core after their record is durable, so no client can
//     use (and no later record can refer to) a queue or binding the disk does not know.
//   - publish: the message holds budget from the moment it is reserved, but is claimable only
//     after commit, so a worker never receives a message a crash could erase (contract P3).
//   - acknowledge: ownership is validated once; the copy is then Completing and cannot be
//     completed again or requeued until the record is durable (W5, W7, F15). If the owner
//     disconnects meanwhile, the flush decides: success completes exactly that queue copy.
//
// Recovery: constructing a DurableBroker loads the state the journal recovered into the (empty)
// core, so a server built on it is complete before it listens.
//
// Any JournalError means the journal is dead. Callers must stop serving and must not tell the
// requester that anything definitely did or did not happen.

import { performance } from "node:perf_hooks";
import {
  BrokerCore,
  UnknownQueueError,
  type Completion,
  type RejectReason as CoreRejectReason,
} from "./core.ts";
import { encodeRecord, MAX_RECORD_BYTES, publishRecordBytes } from "./journal-format.ts";
import type { Journal } from "./journal.ts";

export type DurablePublishResult =
  | { readonly kind: "confirmed"; readonly messageId: string; readonly queues: readonly string[] }
  | { readonly kind: "unroutable" }
  | { readonly kind: "rejected"; readonly reason: CoreRejectReason | "record_size" | "disk_space" };

export type DurableAcknowledgeResult = { readonly kind: "ack_confirmed" } | { readonly kind: "stale" };

/** Observation hook for durable-only facts. Constant-cost; must not throw. */
export interface DurableObserver {
  /**
   * A publish reached durable confirmation. `durationMs` runs from admission (budgets and disk reserve
   * checked, capacity reserved) to the moment the record is synced and the message becomes claimable.
   * It excludes socket read, frame parsing and the response write, so it is smaller than a client's round trip.
   */
  publishConfirmed?(durationMs: number): void;
}

export class DurableBroker {
  readonly #core: BrokerCore;
  readonly #journal: Journal;
  /** Writes in progress, so concurrent identical requests share one record and one wait. */
  readonly #pendingQueues = new Map<string, Promise<void>>();
  readonly #pendingBindings = new Map<string, Promise<void>>();
  /** One flush per Completing copy; a duplicate acknowledgement waits on the same one. */
  readonly #completions = new WeakMap<Completion, Promise<void>>();

  readonly #observer: DurableObserver;

  constructor(core: BrokerCore, journal: Journal, observer: DurableObserver = {}) {
    this.#observer = observer;
    this.#core = core;
    this.#journal = journal;
    const recovered = journal.takeRecovered();
    if (recovered !== undefined) core.restore(recovered);
    journal.attachState({ snapshot: () => core.snapshotRecords(), liveBytes: () => core.liveJournalBytes });
  }

  declareQueue(queue: string): Promise<void> {
    if (typeof queue !== "string" || queue.length === 0) return Promise.reject(new TypeError("queue name must be a non-empty string"));
    if (this.#core.hasQueue(queue)) return Promise.resolve(); // present means already durable
    let pending = this.#pendingQueues.get(queue);
    if (pending === undefined) {
      pending = this.#journal
        .append(encodeRecord({ type: "declareQueue", queue }))
        .then(() => this.#core.declareQueue(queue))
        .finally(() => this.#pendingQueues.delete(queue));
      this.#pendingQueues.set(queue, pending);
    }
    return pending;
  }

  bind(options: { readonly queue: string; readonly routingKey: string }): Promise<void> {
    const { queue, routingKey } = options;
    if (typeof routingKey !== "string") return Promise.reject(new TypeError("routing key must be a string"));
    if (!this.#core.hasQueue(queue)) return Promise.reject(new UnknownQueueError(queue));
    if (this.#core.isBound(options)) return Promise.resolve();
    const key = JSON.stringify([queue, routingKey]);
    let pending = this.#pendingBindings.get(key);
    if (pending === undefined) {
      pending = this.#journal
        .append(encodeRecord({ type: "bind", queue, routingKey }))
        .then(() => this.#core.bind(options))
        .finally(() => this.#pendingBindings.delete(key));
      this.#pendingBindings.set(key, pending);
    }
    return pending;
  }

  async publish(options: { readonly routingKey: string; readonly payload: Uint8Array }): Promise<DurablePublishResult> {
    // The record must hold the message ID (a UUID, 36 bytes), the payload and every destination
    // name. Check before reserving anything, so an oversized fan-out is a definite refusal.
    const destinations = this.#core.route(options.routingKey);
    if (destinations.length > 0 && publishRecordBytes("0".repeat(36), destinations, options.payload.byteLength) > MAX_RECORD_BYTES) {
      return { kind: "rejected", reason: "record_size" };
    }

    // Below the disk reserve, refuse new work (a definite answer: nothing was recorded) so that
    // acknowledgements, which are what free space, keep flowing.
    if (destinations.length > 0 && !this.#journal.acceptingPublishes) return { kind: "rejected", reason: "disk_space" };

    const reserved = this.#core.reservePublish(options);
    if (reserved.kind !== "reserved") return reserved;

    const { reservation } = reserved;
    const admittedAt = performance.now();
    await this.#journal.append(
      encodeRecord({ type: "publish", messageId: reservation.messageId, queues: reservation.queues, payload: reservation.payload }),
    );
    this.#core.commitPublish(reservation);
    this.#observer.publishConfirmed?.(performance.now() - admittedAt);
    return { kind: "confirmed", messageId: reservation.messageId, queues: reservation.queues };
  }

  async acknowledge(options: {
    readonly queue: string;
    readonly consumer: string;
    readonly deliveryId: string;
  }): Promise<DurableAcknowledgeResult> {
    const begun = this.#core.beginAcknowledge(options);
    if (begun.kind === "stale") return begun;

    const { completion } = begun;
    let flush = this.#completions.get(completion);
    if (flush === undefined) {
      flush = this.#journal
        .append(encodeRecord({ type: "complete", messageId: completion.messageId, queue: completion.queue }))
        .then(() => void this.#core.finishAcknowledge(completion));
      this.#completions.set(completion, flush);
    }
    await flush;
    return { kind: "ack_confirmed" };
  }
}
