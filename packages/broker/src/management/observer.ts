// The single observation model. The broker's hooks feed constant-cost counters and a bounded timeline
// here; the REST API, the SSE stream and /metrics all read the same cached snapshot, so their numbers agree.
//
// Counted from the broker's own state-change points, not from client responses:
//   publishes         core.commitPublish (durable: after the record is synced)
//   completedCopies   core.finishAcknowledge (durable: after the completion record is synced), exactly once per copy
//   redeliveries      a granted claim whose copy had an attempt lost to an observed disconnect
// Ready, in-flight and completing counts are NOT counters: they are derived from the core's structures at snapshot time.

import { performance } from "node:perf_hooks";
import type { CoreInspection } from "../core.ts";
import type { ServerObserver } from "../server.ts";
import type {
  ConnectionView,
  EventKind,
  Gauges,
  OldestReady,
  QueueView,
  Recovered,
  Snapshot,
  TimelineEvent,
  TimelineMeta,
  TimelineResponse,
  Totals,
} from "./model.ts";

export const DEFAULT_TIMELINE_MAX_EVENTS = 5_000;
export const DEFAULT_TIMELINE_MAX_AGE_MS = 15 * 60_000;
const SNAPSHOT_TTL_MS = 250;
const RATE_SAMPLE_EVERY_MS = 1_000;
const RATE_WINDOW_SAMPLES = 11; // about 10 s
const CLOSED_LABELS_KEPT = 256;
/** The reject reasons the broker can produce. Anything else is folded into "other" to keep series bounded. */
export const REJECT_REASONS = ["copy_budget", "byte_budget", "record_size", "disk_space"] as const;

export interface ObserverOptions {
  readonly mode: "durable" | "memory";
  readonly limits: { readonly prefetch: number; readonly maxOutstandingCopies: number; readonly maxRetainedPayloadBytes: number };
  readonly recovered?: Recovered;
  readonly maxEvents?: number;
  readonly maxAgeMs?: number;
  readonly demoControlsUrl?: string;
  /**
   * Queues that belong to a private integration. They are shown publicly only through an explicit allowlist:
   * the queue name, its counts and oldest-ready age, and timeline events reduced to time, kind and attempt number.
   * Their message IDs, delivery IDs, connection labels and connections are never exposed.
   */
  readonly privateQueues?: ReadonlySet<string>;
}

/** What the observer needs from the running broker. */
export interface ObservedBroker {
  inspect(): CoreInspection;
  readonly connectionCount: number;
}

interface ConnectionRecord {
  readonly id: string;
  readonly peer: string;
  readonly openedAt: number; // performance.now()
  claims: number;
  lastClaimAt: number | undefined;
}

export class BrokerObserver implements ServerObserver {
  readonly #options: ObserverOptions;
  readonly #maxEvents: number;
  readonly #maxAgeMs: number;
  readonly #startedAtWall = Date.now();
  readonly #startedAt = performance.now();

  #broker: ObservedBroker | undefined;
  #ready = false;
  #version = 0;

  #publishes = 0;
  #publishedCopies = 0;
  #completedCopies = 0;
  #redeliveries = 0;
  #requeuedCopies = 0;
  #claims = 0;
  #connectionsOpened = 0;
  readonly #rejected: Record<string, number> = Object.fromEntries([...REJECT_REASONS, "other"].map((r) => [r, 0]));
  #confirmCount = 0;
  #confirmSumSeconds = 0;
  /** Set by the metrics module so each confirmation also lands in the Prometheus histogram. */
  latencySink: ((seconds: number) => void) | undefined;

  // Bounded timeline: array with a head index (amortized O(1) trim), bounded by count and age.
  #events: TimelineEvent[] = [];
  #head = 0;
  #nextSeq = 1;
  #discarded = 0;

  // Connection labels. Labels outlive their connection briefly so a late completion still names its worker.
  readonly #connections = new Map<string, ConnectionRecord>();
  readonly #labels = new Map<string, string>();
  /** Connections that were granted a delivery of a private queue. Hidden from the public connection list and timeline. */
  readonly #privateConsumers = new Set<string>();
  /** Attempt number of each delivery of a private queue that is still held, so its requeue or completion can name the attempt. Bounded by what is in flight. */
  readonly #privateAttempts = new Map<string, number>();
  #nextLabel = 1;

  #cache: { at: number; snapshot: Snapshot } | undefined;
  #samples: Array<{ t: number; publishes: number; completed: number }> = [];
  #sampler: NodeJS.Timeout | undefined;

  constructor(options: ObserverOptions) {
    this.#options = options;
    this.#maxEvents = options.maxEvents ?? DEFAULT_TIMELINE_MAX_EVENTS;
    this.#maxAgeMs = options.maxAgeMs ?? DEFAULT_TIMELINE_MAX_AGE_MS;
  }

  /** Binds the running broker and starts the 1 s rate sampler. Call once. */
  attach(broker: ObservedBroker): void {
    this.#broker = broker;
    this.#sample();
    this.#sampler = setInterval(() => {
      this.#sample();
      this.#trim(Date.now());
    }, RATE_SAMPLE_EVERY_MS);
    this.#sampler.unref();
  }

  stop(): void {
    if (this.#sampler !== undefined) clearInterval(this.#sampler);
    this.#sampler = undefined;
  }

  /** The broker is listening and (in durable mode) recovery has finished. */
  markReady(): void {
    this.#ready = true;
    this.#changed();
  }

  get version(): number {
    return this.#version;
  }

  // --- hooks ----------------------------------------------------------------------------------

  published(event: { messageId: string; queues: readonly string[] }): void {
    this.#publishes++;
    this.#publishedCopies += event.queues.length;
    const publicQueues = event.queues.filter((q) => !this.#isPrivate(q));
    for (const queue of event.queues) if (this.#isPrivate(queue)) this.#recordPrivate("publish", queue, {});
    if (publicQueues.length > 0) this.#record("publish", { queues: publicQueues, messageId: event.messageId });
  }

  claimed(event: { queue: string; messageId: string; deliveryId: string; consumer: string; attempt: number; redelivered: boolean }): void {
    this.#claims++;
    if (event.redelivered) this.#redeliveries++;
    const conn = this.#connections.get(event.consumer);
    if (conn !== undefined) {
      conn.claims++;
      conn.lastClaimAt = performance.now();
    }
    if (this.#isPrivate(event.queue)) {
      this.#privateConsumers.add(event.consumer);
      this.#privateAttempts.set(event.deliveryId, event.attempt);
      return this.#recordPrivate("claim", event.queue, { attempt: event.attempt, redelivered: event.redelivered });
    }
    this.#record("claim", { queues: [event.queue], messageId: event.messageId, deliveryId: event.deliveryId, attempt: event.attempt, redelivered: event.redelivered, connection: this.#label(event.consumer) });
  }

  requeued(event: { queue: string; messageId: string; deliveryId: string; consumer: string }): void {
    this.#requeuedCopies++;
    if (this.#isPrivate(event.queue)) return this.#recordPrivate("requeue", event.queue, { attempt: this.#takePrivateAttempt(event.deliveryId) });
    this.#record("requeue", { queues: [event.queue], messageId: event.messageId, deliveryId: event.deliveryId, connection: this.#label(event.consumer) });
  }

  completed(event: { queue: string; messageId: string; deliveryId: string; consumer: string }): void {
    this.#completedCopies++;
    if (this.#isPrivate(event.queue)) return this.#recordPrivate("complete", event.queue, { attempt: this.#takePrivateAttempt(event.deliveryId) });
    this.#record("complete", { queues: [event.queue], messageId: event.messageId, deliveryId: event.deliveryId, connection: this.#label(event.consumer) });
  }

  publishConfirmed(durationMs: number): void {
    this.#confirmCount++;
    this.#confirmSumSeconds += durationMs / 1000;
    this.latencySink?.(durationMs / 1000);
  }

  publishRejected(reason: string): void {
    const key = reason in this.#rejected ? reason : "other";
    this.#rejected[key] = (this.#rejected[key] ?? 0) + 1;
    this.#changed();
  }

  connectionOpened(consumer: string, peer: string): void {
    this.#connectionsOpened++;
    const id = this.#label(consumer);
    this.#connections.set(consumer, { id, peer, openedAt: performance.now(), claims: 0, lastClaimAt: undefined });
    this.#changed();
  }

  connectionClosed(consumer: string): void {
    const record = this.#connections.get(consumer);
    this.#connections.delete(consumer);
    if (this.#privateConsumers.delete(consumer)) return this.#changed();
    // Keep the label of a closed connection for a while, bounded, so late completions still name it.
    if (this.#labels.size - this.#connections.size > CLOSED_LABELS_KEPT) {
      for (const key of this.#labels.keys()) {
        if (!this.#connections.has(key)) {
          this.#labels.delete(key);
          break;
        }
      }
    }
    if (record !== undefined) this.#record("disconnect", { queues: [], connection: record.id });
    else this.#changed();
  }

  // --- reads ----------------------------------------------------------------------------------

  /** Shared by every viewer and by /metrics: at most one build per SNAPSHOT_TTL_MS unless the state version moved on. */
  snapshot(): Snapshot {
    const now = performance.now();
    if (this.#cache !== undefined && now - this.#cache.at < SNAPSHOT_TTL_MS && this.#cache.snapshot.version === this.#version) return this.#cache.snapshot;
    const snapshot = this.#build(now);
    this.#cache = { at: now, snapshot };
    return snapshot;
  }

  timeline(query: { messageId?: string | undefined; queue?: string | undefined; kind?: EventKind | undefined; limit?: number | undefined } = {}): TimelineResponse {
    this.#trim(Date.now());
    const limit = Math.max(1, Math.min(1000, Math.floor(query.limit ?? 200)));
    const matched: TimelineEvent[] = [];
    for (let i = this.#events.length - 1; i >= this.#head && matched.length <= limit; i--) {
      const event = this.#events[i]!;
      if (query.messageId !== undefined && event.messageId !== query.messageId) continue;
      if (query.queue !== undefined && !event.queues.includes(query.queue)) continue;
      if (query.kind !== undefined && event.kind !== query.kind) continue;
      matched.push(event);
    }
    const truncated = matched.length > limit;
    if (truncated) matched.pop();
    return { events: matched.reverse(), timeline: this.#meta(), scope: "process", truncated };
  }

  // --- internals ------------------------------------------------------------------------------

  #isPrivate(queue: string): boolean {
    return this.#options.privateQueues?.has(queue) ?? false;
  }

  #takePrivateAttempt(deliveryId: string): number | undefined {
    const attempt = this.#privateAttempts.get(deliveryId);
    this.#privateAttempts.delete(deliveryId);
    return attempt;
  }

  /**
   * The only way an event of a private queue reaches the public timeline. The allowlist is this signature:
   * kind, queue name, attempt and redelivered. No message ID, delivery ID or connection label is passed on.
   */
  #recordPrivate(kind: "publish" | "claim" | "requeue" | "complete", queue: string, fields: { attempt?: number | undefined; redelivered?: boolean }): void {
    this.#record(kind, {
      queues: [queue],
      ...(fields.attempt !== undefined ? { attempt: fields.attempt } : {}),
      ...(fields.redelivered !== undefined ? { redelivered: fields.redelivered } : {}),
    });
  }

  #label(consumer: string): string {
    let label = this.#labels.get(consumer);
    if (label === undefined) {
      label = `c${this.#nextLabel++}`;
      this.#labels.set(consumer, label);
    }
    return label;
  }

  #changed(): void {
    this.#version++;
  }

  #record(
    kind: EventKind,
    fields: { queues: readonly string[]; messageId?: string; deliveryId?: string; attempt?: number; redelivered?: boolean; connection?: string },
  ): void {
    const now = Date.now();
    this.#events.push({
      seq: this.#nextSeq++,
      at: now,
      kind,
      queues: fields.queues,
      messageId: fields.messageId ?? null,
      deliveryId: fields.deliveryId ?? null,
      attempt: fields.attempt ?? null,
      redelivered: fields.redelivered ?? null,
      connection: fields.connection ?? null,
    });
    this.#changed();
    this.#trim(now);
  }

  /** Drops events beyond the count bound or older than the age bound. */
  #trim(now: number): void {
    const bound = now - this.#maxAgeMs;
    while (this.#events.length - this.#head > this.#maxEvents || (this.#head < this.#events.length && this.#events[this.#head]!.at < bound)) {
      this.#head++;
      this.#discarded++;
    }
    if (this.#head > 1024 && this.#head * 2 >= this.#events.length) {
      this.#events = this.#events.slice(this.#head);
      this.#head = 0;
    }
  }

  #meta(): TimelineMeta {
    const retained = this.#events.length - this.#head;
    return {
      latestSeq: this.#nextSeq - 1,
      retainedEvents: retained,
      maxEvents: this.#maxEvents,
      maxAgeMs: this.#maxAgeMs,
      oldestRetainedAt: retained === 0 ? null : this.#events[this.#head]!.at,
      discardedEvents: this.#discarded,
    };
  }

  #sample(): void {
    this.#samples.push({ t: performance.now(), publishes: this.#publishes, completed: this.#completedCopies });
    if (this.#samples.length > RATE_WINDOW_SAMPLES) this.#samples.shift();
  }

  #build(now: number): Snapshot {
    const broker = this.#broker;
    const inspection = broker?.inspect();
    const queues: QueueView[] = (inspection?.queues ?? []).map((q) => {
      let oldestReady: OldestReady;
      if (q.oldestReadyVisibleAt === null) oldestReady = { state: "none" };
      else if (q.oldestReadyVisibleAt === undefined) oldestReady = { state: "unavailable" };
      else oldestReady = { state: "known", ageMs: Math.max(0, now - q.oldestReadyVisibleAt) };
      // An explicit allowlist: counts and ages only, built field by field. A private queue is marked so the console can say so.
      return {
        name: q.name,
        ...(this.#isPrivate(q.name) ? { private: true as const } : {}),
        ready: q.ready,
        inFlight: q.inFlight,
        completing: q.completing,
        outstanding: q.ready + q.inFlight + q.completing,
        workersHoldingDeliveries: q.holders,
        oldestReady,
      };
    });
    queues.sort((a, b) => a.name.localeCompare(b.name));

    const connections: ConnectionView[] = [...this.#connections].filter(([consumer]) => !this.#privateConsumers.has(consumer)).map(([consumer, c]) => {
      const held = inspection?.consumers.get(consumer);
      return {
        id: c.id,
        peer: c.peer,
        connectedMs: now - c.openedAt,
        held: held?.held ?? 0,
        completing: held?.completing ?? 0,
        oldestHeldMs: held === undefined ? null : Math.max(0, now - held.oldestClaimedAt),
        claims: c.claims,
        lastClaimAgoMs: c.lastClaimAt === undefined ? null : now - c.lastClaimAt,
      };
    });
    connections.sort((a, b) => Number(a.id.slice(1)) - Number(b.id.slice(1)));

    let ready = 0;
    let inFlight = 0;
    let completing = 0;
    for (const q of queues) {
      ready += q.ready;
      inFlight += q.inFlight;
      completing += q.completing;
    }
    const gauges: Gauges = {
      queues: queues.length,
      readyCopies: ready,
      inFlightCopies: inFlight,
      completingCopies: completing,
      outstandingCopies: ready + inFlight + completing,
      retainedPayloadBytes: inspection?.usage.retainedPayloadBytes ?? 0,
      connections: this.#connections.size,
    };
    const totals: Totals = {
      publishes: this.#publishes,
      publishedCopies: this.#publishedCopies,
      completedCopies: this.#completedCopies,
      rejected: { ...this.#rejected },
      redeliveries: this.#redeliveries,
      requeuedCopies: this.#requeuedCopies,
      claims: this.#claims,
      connectionsOpened: this.#connectionsOpened,
    };

    let rates: Snapshot["rates"] = { windowSeconds: null, publishesPerSecond: null, completedCopiesPerSecond: null };
    const first = this.#samples[0];
    const last = this.#samples.at(-1);
    if (first !== undefined && last !== undefined && last.t - first.t >= 500) {
      const seconds = (last.t - first.t) / 1000;
      rates = { windowSeconds: seconds, publishesPerSecond: (last.publishes - first.publishes) / seconds, completedCopiesPerSecond: (last.completed - first.completed) / seconds };
    }

    return {
      generatedAt: Date.now(),
      version: this.#version,
      broker: {
        mode: this.#options.mode,
        ready: this.#ready,
        startedAt: this.#startedAtWall,
        uptimeMs: now - this.#startedAt,
        recovered: this.#options.recovered ?? null,
        limits: this.#options.limits,
        demoControlsUrl: this.#options.demoControlsUrl ?? null,
      },
      totals,
      gauges,
      rates,
      confirmLatency: this.#options.mode === "durable" ? { count: this.#confirmCount, sumSeconds: this.#confirmSumSeconds } : null,
      queues,
      connections,
      timeline: this.#meta(),
    };
  }
}
