// Types of the management API. Dependency-free on purpose: the React console imports them as types.
// One model feeds the REST API, the SSE stream and /metrics, so their numbers agree.

export type EventKind = "publish" | "claim" | "requeue" | "complete" | "disconnect";

/** One traced fact. Never carries a payload. Process-local: nothing before this process started is here. */
export interface TimelineEvent {
  /** Increases by one per recorded event for the life of the process. Gaps never occur inside the retained window. */
  readonly seq: number;
  /** Wall-clock time the broker observed it (ms since epoch). */
  readonly at: number;
  readonly kind: EventKind;
  /** publish: every queue the message was routed to. claim/requeue/complete: the one queue. disconnect: empty. */
  readonly queues: readonly string[];
  readonly messageId: string | null;
  /** The attempt's delivery ID (claim, requeue, complete). */
  readonly deliveryId: string | null;
  /** Attempt number of this queue copy as counted by this process (1 = first). Claim only. */
  readonly attempt: number | null;
  /** Claim only: an earlier attempt was lost to a disconnect the broker observed. */
  readonly redelivered: boolean | null;
  /** The TCP connection involved, as a short label like "c3" (claim, requeue, complete, disconnect). */
  readonly connection: string | null;
}

export type OldestReady =
  | { readonly state: "none" }
  /** Time since the oldest ready copy became claimable in this process (publish confirmed, or returned to ready counts from its original publish). */
  | { readonly state: "known"; readonly ageMs: number }
  /** The oldest ready copy was restored from the journal, which records no timestamps. */
  | { readonly state: "unavailable" };

export interface QueueView {
  readonly name: string;
  /** Present on a queue that belongs to a private integration: only this view of it is public (counts and ages, never payloads or identifiers). */
  readonly private?: true;
  /** Claimable now. */
  readonly ready: number;
  /** Claimed, not yet acknowledged. */
  readonly inFlight: number;
  /** Acknowledgement accepted, completion not yet durable. Still counted in outstanding. */
  readonly completing: number;
  /** ready + inFlight + completing: queue copies not yet complete. */
  readonly outstanding: number;
  /** Distinct TCP connections holding at least one in-flight or completing delivery of this queue. Not subscriptions: the protocol has none. */
  readonly workersHoldingDeliveries: number;
  readonly oldestReady: OldestReady;
}

export interface ConnectionView {
  /** Process-local label, e.g. "c3". Assigned in order of first sight. */
  readonly id: string;
  readonly peer: string;
  readonly connectedMs: number;
  /** In-flight plus completing deliveries held across all queues. */
  readonly held: number;
  readonly completing: number;
  /** Age of the oldest delivery this connection holds, or null when it holds none. */
  readonly oldestHeldMs: number | null;
  /** Claims granted to this connection (process lifetime). */
  readonly claims: number;
  readonly lastClaimAgoMs: number | null;
}

export interface Totals {
  /** Logical messages accepted: confirmed in durable mode, enqueued in memory mode. */
  readonly publishes: number;
  /** Queue copies those publishes created (a message routed to N queues is N copies). */
  readonly publishedCopies: number;
  /** Queue copies that became complete (durable in durable mode). */
  readonly completedCopies: number;
  /** Publishes refused, by reason (a fixed small set). */
  readonly rejected: Readonly<Record<string, number>>;
  /** Deliveries granted whose copy had an earlier attempt lost to an observed disconnect. */
  readonly redeliveries: number;
  /** Copies returned to ready because their connection closed. */
  readonly requeuedCopies: number;
  readonly claims: number;
  readonly connectionsOpened: number;
}

export interface Gauges {
  readonly queues: number;
  readonly readyCopies: number;
  readonly inFlightCopies: number;
  readonly completingCopies: number;
  readonly outstandingCopies: number;
  /** Counts each message once; includes publishes reserved but not yet confirmed. */
  readonly retainedPayloadBytes: number;
  readonly connections: number;
}

export interface Recovered {
  readonly generation: number;
  readonly records: number;
  readonly messages: number;
  readonly copies: number;
  readonly payloadBytes: number;
}

export interface TimelineMeta {
  readonly latestSeq: number;
  readonly retainedEvents: number;
  readonly maxEvents: number;
  readonly maxAgeMs: number;
  /** Wall-clock time of the oldest retained event, or null when empty. Nothing earlier can be shown. */
  readonly oldestRetainedAt: number | null;
  /** Events discarded by the count or age bound since the process started. */
  readonly discardedEvents: number;
}

export interface Snapshot {
  readonly generatedAt: number;
  /** Increases whenever any observed state changed. */
  readonly version: number;
  readonly broker: {
    readonly mode: "durable" | "memory";
    readonly ready: boolean;
    readonly startedAt: number;
    readonly uptimeMs: number;
    /** Durable mode only: what recovery found at start. Null in memory mode. */
    readonly recovered: Recovered | null;
    readonly limits: { readonly prefetch: number; readonly maxOutstandingCopies: number; readonly maxRetainedPayloadBytes: number };
    /** Where the local demo's controls live, when this broker was started by the demo. */
    readonly demoControlsUrl: string | null;
  };
  readonly totals: Totals;
  readonly gauges: Gauges;
  /** Broker-wide, over a short recent window. Not per queue. */
  readonly rates: {
    readonly windowSeconds: number | null;
    readonly publishesPerSecond: number | null;
    readonly completedCopiesPerSecond: number | null;
  };
  /** Durable mode: publishes confirmed and total admission-to-confirmation time. Null in memory mode. */
  readonly confirmLatency: { readonly count: number; readonly sumSeconds: number } | null;
  readonly queues: readonly QueueView[];
  readonly connections: readonly ConnectionView[];
  readonly timeline: TimelineMeta;
}

export interface TimelineResponse {
  readonly events: readonly TimelineEvent[];
  readonly timeline: TimelineMeta;
  /** Always "process": events are observed by this process only and are lost on restart. */
  readonly scope: "process";
  readonly truncated: boolean;
}
