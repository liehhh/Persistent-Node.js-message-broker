// Prometheus metrics (prom-client). Every value comes from the observer's snapshot, so /metrics, the
// REST API and SSE agree. Label cardinality is fixed: the only label is `reason` (4 reject reasons plus
// "other") and `mode` on the info gauge. Queue names, message IDs, delivery IDs and connection IDs are never labels.

import { collectDefaultMetrics, Counter, Gauge, Histogram, Registry } from "prom-client";
import { REJECT_REASONS, type BrokerObserver } from "./observer.ts";

/**
 * Durable publish confirmation latency, in seconds. Buckets resolve 0.5-30 ms finely (Step 10 saw
 * about 1-6 ms on NVMe, 17-30 ms with one sync per record) and still reach 2.5 s for slow or contended disks.
 */
export const CONFIRM_BUCKETS_SECONDS = [0.0005, 0.001, 0.0015, 0.002, 0.003, 0.004, 0.006, 0.008, 0.01, 0.015, 0.02, 0.03, 0.05, 0.1, 0.25, 0.5, 1, 2.5];

export function createMetrics(observer: BrokerObserver): Registry {
  const registry = new Registry();
  collectDefaultMetrics({ register: registry });
  const snap = () => observer.snapshot();

  new Gauge({
    name: "broker_info",
    help: "Always 1. The label says whether the broker is durable or memory-only.",
    labelNames: ["mode"],
    registers: [registry],
    collect() {
      this.reset();
      this.set({ mode: snap().broker.mode }, 1);
    },
  });
  new Gauge({
    name: "broker_ready",
    help: "1 once the broker listens and, in durable mode, recovery has finished.",
    registers: [registry],
    collect() {
      this.set(snap().broker.ready ? 1 : 0);
    },
  });

  const gauge = (name: string, help: string, read: () => number) =>
    new Gauge({
      name,
      help,
      registers: [registry],
      collect() {
        this.set(read());
      },
    });
  gauge("broker_queues", "Declared queues.", () => snap().gauges.queues);
  gauge("broker_queue_copies_ready", "Queue copies claimable now, summed over all queues. A message routed to N queues is N copies.", () => snap().gauges.readyCopies);
  gauge("broker_queue_copies_in_flight", "Queue copies claimed and not yet acknowledged, summed over all queues.", () => snap().gauges.inFlightCopies);
  gauge("broker_queue_copies_completing", "Queue copies whose acknowledgement was accepted but whose completion is not yet durable.", () => snap().gauges.completingCopies);
  gauge("broker_queue_copies_outstanding", "Queue copies not yet complete: ready + in flight + completing.", () => snap().gauges.outstandingCopies);
  gauge("broker_retained_payload_bytes", "Payload bytes retained, counting each message once (includes publishes awaiting confirmation).", () => snap().gauges.retainedPayloadBytes);
  gauge("broker_connections", "Open TCP connections to the broker.", () => snap().gauges.connections);

  // Counters are owned by the observer; prom-client counters are set from them at scrape time.
  const counter = (name: string, help: string, read: () => number) =>
    new Counter({
      name,
      help,
      registers: [registry],
      collect() {
        this.reset();
        this.inc(read());
      },
    });
  counter("broker_publishes_total", "Logical messages accepted: durably confirmed in durable mode, enqueued in memory mode. Not multiplied by fan-out.", () => snap().totals.publishes);
  counter("broker_published_copies_total", "Queue copies created by accepted publishes (fan-out counted).", () => snap().totals.publishedCopies);
  counter("broker_copies_completed_total", "Queue copies that became complete (completion durable in durable mode). Counted once per copy.", () => snap().totals.completedCopies);
  counter("broker_redeliveries_total", "Deliveries granted for a copy whose earlier attempt was lost to a disconnect the broker observed. Excludes unobservable losses such as a restart.", () => snap().totals.redeliveries);
  counter("broker_requeued_copies_total", "Copies returned to ready because the connection holding them closed.", () => snap().totals.requeuedCopies);

  new Counter({
    name: "broker_publishes_rejected_total",
    help: "Publishes refused with a definite rejection, by reason. Nothing was recorded.",
    labelNames: ["reason"],
    registers: [registry],
    collect() {
      this.reset();
      const rejected = snap().totals.rejected;
      for (const reason of [...REJECT_REASONS, "other"]) this.inc({ reason }, rejected[reason] ?? 0);
    },
  });

  const histogram = new Histogram({
    name: "broker_publish_confirm_duration_seconds",
    help:
      "Durable mode only. Time from broker admission (budgets and disk reserve passed, capacity reserved) to durable confirmation (record synced, message claimable). " +
      "Excludes socket read, frame parsing and the response write, so it is smaller than the client-observed round trip.",
    buckets: CONFIRM_BUCKETS_SECONDS,
    registers: [registry],
  });
  observer.latencySink = (seconds) => histogram.observe(seconds);
  return registry;
}
