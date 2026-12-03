// Pure logic behind the message-flow diagram: observed events (plus the visitor's own run facts) become an
// ordered list of stages, and any prefix of that list folds into what the diagram shows. Nothing here knows
// about React, timers or the DOM, so it can be tested directly.
//
// What counts as observed: publish, claim, requeue and completion come from the broker's own timeline. Two
// stages are the worker's own side, not broker events, and are labelled that way: the handler producing a
// result, and the ACK the worker sends after it. The queue copy counts as complete only at the broker's
// durable completion event.
import type { TimelineEvent } from "@broker/broker/model";

export type Worker = "A" | "B";
export type Place = "producer" | "queue" | "workerA" | "workerB";

export interface RunFacts {
  readonly queue: string;
  readonly deliveries: ReadonlyArray<{ readonly deliveryId: string; readonly worker: Worker }>;
  /** The handler result, which is the worker's own work. */
  readonly result: { readonly handledBy: string } | null;
  /** The visitor has pressed Send in this run (before the broker has answered). */
  readonly submitted: boolean;
}

export type Stage =
  | { readonly key: "submitted"; readonly kind: "submitted" }
  | { readonly key: string; readonly kind: "publish" }
  | { readonly key: string; readonly kind: "claim"; readonly worker: Worker; readonly attempt: number; readonly deliveryId: string | null }
  | { readonly key: string; readonly kind: "requeue"; readonly worker: Worker }
  | { readonly key: string; readonly kind: "result"; readonly worker: Worker }
  | { readonly key: string; readonly kind: "ack-sent"; readonly worker: Worker }
  | { readonly key: string; readonly kind: "complete"; readonly worker: Worker };

const workerOfDelivery = (facts: RunFacts, deliveryId: string | null): Worker | undefined => facts.deliveries.find((d) => d.deliveryId === deliveryId)?.worker;

/**
 * Stages in the order the broker observed them. Events are de-duplicated by sequence number, so replaying the
 * same events (a refetch, a reconnect) yields the same stages with the same keys.
 */
export function buildStages(facts: RunFacts, events: readonly TimelineEvent[]): Stage[] {
  const stages: Stage[] = [];
  if (facts.submitted || events.length > 0) stages.push({ key: "submitted", kind: "submitted" });

  const seen = new Set<number>();
  const ordered = [...events].sort((a, b) => a.seq - b.seq);
  let lastClaimWorker: Worker = "A";
  let redeliveryClaimed = false;
  const resultWorker: Worker | undefined = facts.result === null ? undefined : facts.result.handledBy.endsWith("B") ? "B" : "A";
  let resultAdded = false;

  const addResult = (worker: Worker) => {
    if (resultAdded) return;
    resultAdded = true;
    stages.push({ key: "result", kind: "result", worker }, { key: "ack-sent", kind: "ack-sent", worker });
  };

  for (const event of ordered) {
    if (seen.has(event.seq)) continue;
    seen.add(event.seq);
    const key = `e${event.seq}`;
    switch (event.kind) {
      case "publish":
        stages.push({ key, kind: "publish" });
        break;
      case "claim": {
        // The demo's worker A takes attempt 1 and worker B the redelivery; the run's own delivery list is authoritative when present.
        const worker = workerOfDelivery(facts, event.deliveryId) ?? ((event.attempt ?? 1) <= 1 ? "A" : "B");
        lastClaimWorker = worker;
        if (worker === "B") redeliveryClaimed = true;
        stages.push({ key, kind: "claim", worker, attempt: event.attempt ?? 1, deliveryId: event.deliveryId });
        break;
      }
      case "requeue":
        stages.push({ key, kind: "requeue", worker: workerOfDelivery(facts, event.deliveryId) ?? "A" });
        break;
      case "complete": {
        const worker = workerOfDelivery(facts, event.deliveryId) ?? (redeliveryClaimed ? "B" : lastClaimWorker);
        addResult(resultWorker ?? worker); // the result precedes the durable acknowledgement it led to
        stages.push({ key, kind: "complete", worker });
        break;
      }
      case "disconnect":
        break; // not tied to this message
    }
  }
  // The worker has produced its result and sent its ACK, but the broker has not yet confirmed it durable.
  if (resultWorker !== undefined) addResult(resultWorker);
  return stages;
}

export type Edge = "producer-broker" | "broker-queue" | "queue-workerA" | "queue-workerB" | "ack-workerA" | "ack-workerB";
export type EdgeState = "idle" | "traveled" | "active" | "lost";

export interface Visual {
  /** Where the message token sits, or null before anything was submitted. */
  readonly token: Place | null;
  readonly complete: boolean;
  readonly attempt: number;
  readonly status: Readonly<Record<"producer" | "broker" | "queue" | "workerA" | "workerB", string>>;
  readonly edges: Readonly<Record<Edge, EdgeState>>;
  /** The worker's ACK indicator: not sent, on its way to the broker, or recorded durably by the broker. */
  readonly ack: { readonly at: "none" | "traveling" | "broker"; readonly worker: Worker | null };
  /** One plain-language sentence about the latest shown stage. */
  readonly caption: string;
  /** Delivery ID of each worker's attempt, shown as secondary detail. */
  readonly deliveryIds: Readonly<Record<Worker, string | null>>;
  /** The node that should look active. */
  readonly active: "producer" | "broker" | "queue" | "workerA" | "workerB" | null;
}

const idleEdges = (): Record<Edge, EdgeState> => ({
  "producer-broker": "idle",
  "broker-queue": "idle",
  "queue-workerA": "idle",
  "queue-workerB": "idle",
  "ack-workerA": "idle",
  "ack-workerB": "idle",
});

/** What the diagram shows once the first `count` stages have been shown. */
export function visualAt(stages: readonly Stage[], count: number): Visual {
  const shown = stages.slice(0, Math.max(0, count));
  let token: Place | null = null;
  let complete = false;
  let attempt = 0;
  let active: Visual["active"] = null;
  let caption = "Write a message and press Send.";
  const status = { producer: "Ready to send", broker: "Waiting", queue: "Empty", workerA: "Idle", workerB: "Standby" };
  const edges = idleEdges();
  const ack: { at: "none" | "traveling" | "broker"; worker: Worker | null } = { at: "none", worker: null };
  const deliveryIds: Record<Worker, string | null> = { A: null, B: null };

  const settle = () => {
    // Everything already travelled stays visible but is no longer the current movement.
    for (const edge of Object.keys(edges) as Edge[]) if (edges[edge] === "active") edges[edge] = "traveled";
  };

  for (const stage of shown) {
    settle();
    switch (stage.kind) {
      case "submitted":
        token = "producer";
        active = "producer";
        status.producer = "Message submitted";
        caption = "The producer submitted your message to the broker.";
        break;
      case "publish":
        token = "queue";
        active = "queue";
        status.broker = "Saved to disk";
        status.queue = "Ready · 1 message";
        edges["producer-broker"] = "traveled";
        edges["broker-queue"] = "active";
        caption = "The broker saved your message to disk and confirmed it. It is now ready in the queue.";
        break;
      case "claim": {
        const place: Place = stage.worker === "A" ? "workerA" : "workerB";
        token = place;
        active = place;
        attempt = stage.attempt;
        deliveryIds[stage.worker] = stage.deliveryId;
        status[place] = `Holding message · Attempt ${stage.attempt}`;
        status.queue = "In flight · 1 message";
        edges[stage.worker === "A" ? "queue-workerA" : "queue-workerB"] = "active";
        caption =
          stage.attempt > 1
            ? `Worker ${stage.worker} claimed the same message again (attempt ${stage.attempt}) with a new delivery ID. The broker still owes it until a durable ACK.`
            : `Worker ${stage.worker} claimed your message (attempt ${stage.attempt}). It is holding it; the broker still owes it until a durable ACK.`;
        break;
      }
      case "requeue": {
        const place: Place = stage.worker === "A" ? "workerA" : "workerB";
        token = "queue";
        active = "queue";
        status[place] = "Disconnected";
        status.queue = "Returned to ready · 1 message";
        edges[stage.worker === "A" ? "queue-workerA" : "queue-workerB"] = "lost";
        caption = `Worker ${stage.worker}'s connection closed. The broker noticed and returned the same message to the queue; that delivery can never be acknowledged.`;
        break;
      }
      case "result": {
        const place: Place = stage.worker === "A" ? "workerA" : "workerB";
        active = place;
        status[place] = "Result produced";
        caption = `Worker ${stage.worker} ran the handler and produced a result. That is its own work; the broker does not count the message complete yet.`;
        break;
      }
      case "ack-sent": {
        const place: Place = stage.worker === "A" ? "workerA" : "workerB";
        active = place;
        ack.at = "traveling";
        ack.worker = stage.worker;
        edges[stage.worker === "A" ? "ack-workerA" : "ack-workerB"] = "active";
        status[place] = "ACK sent · waiting for the broker";
        caption = `Worker ${stage.worker} sent its ACK. The message is complete only once the broker records that durably.`;
        break;
      }
      case "complete": {
        const place: Place = stage.worker === "A" ? "workerA" : "workerB";
        complete = true;
        active = "broker";
        ack.at = "broker";
        ack.worker = stage.worker;
        status.broker = "Durable ACK recorded";
        status.queue = "Copy complete";
        status[place] = "Done · ACK confirmed";
        edges[stage.worker === "A" ? "ack-workerA" : "ack-workerB"] = "traveled";
        caption = "The broker durably recorded the ACK: the queue copy is complete and will never be delivered again.";
        break;
      }
    }
  }
  return { token, complete, attempt, status, edges, ack, caption, deliveryIds, active };
}
