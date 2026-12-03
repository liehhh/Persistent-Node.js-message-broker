// Reconciles what the recovery verifier OBSERVED against what the scenario says the broker owes.
//
// Everything here is evidence collected by the verifier: SDK responses seen by the producer and
// worker processes, the scenario's own routing table, and the verifier's record of which
// processes it killed and when. Nothing is read from the broker's journal or recovery code, so a
// recovery bug cannot also corrupt the expectation.
//
// A delivery obligation is a (message ID, queue) pair. The application ID inside each payload lets
// a publish whose response was lost be correlated with the message found after the restart.
//
// Terms (docs/broker-contract.md): a copy is complete only after `ack_confirmed`. A worker having
// received a delivery says nothing about completion.

export type Routes = Readonly<Record<string, readonly string[]>>;

export interface PublishRecord {
  readonly appId: string;
  readonly routingKey: string;
  /** confirmed: the producer received `confirmed`. unknown: the connection died with no answer. */
  readonly outcome: "confirmed" | "unknown";
  readonly messageId?: string;
  readonly queues?: readonly string[];
  /** Independent evidence (a proxy that saw the broker's reply) that the broker had durably confirmed an "unknown" publish. */
  readonly confirmedOnTheWire?: boolean;
}

export interface DeliveryRecord {
  readonly seq: number;
  /** 1 before the broker was killed, 2 after it was restarted. */
  readonly epoch: number;
  readonly worker: string;
  readonly queue: string;
  readonly messageId: string;
  readonly deliveryId: string;
  /** Application ID parsed from the payload the worker received. */
  readonly appId: string | undefined;
  /** The payload equals what the scenario published for that application ID, byte for byte. */
  readonly payloadMatches: boolean;
  readonly redelivered: boolean;
}

export interface AckRecord {
  readonly seq: number;
  readonly epoch: number;
  readonly worker: string;
  readonly queue: string;
  readonly messageId: string;
  readonly deliveryId: string;
  readonly result: "ack_confirmed" | "stale" | "unknown-outcome";
}

export interface Interruption {
  readonly seq: number;
  readonly kind: "worker-killed" | "broker-killed";
  /** For worker-killed. */
  readonly worker?: string;
}

export interface Evidence {
  readonly routes: Routes;
  readonly publishes: readonly PublishRecord[];
  readonly deliveries: readonly DeliveryRecord[];
  readonly acks: readonly AckRecord[];
  readonly interruptions: readonly Interruption[];
}

export interface Counts {
  publishesConfirmed: number;
  /** One per (message, queue) the producer was told the message reached. */
  confirmedCopies: number;
  /** Publishes with no answer. Kept out of every confirmed total. */
  publishesUnknownOutcome: number;
  unknownOutcomeFoundAfterRestart: number;
  ackedBeforeBrokerKill: number;
  /** Confirmed copies not complete when the broker was killed. */
  outstandingAtBrokerKill: number;
  outstandingClaimedAtKill: number;
  outstandingNeverClaimedAtKill: number;
  deliveriesTotal: number;
  deliveriesAfterRestart: number;
  /** Copies completed (`ack_confirmed`) after the restart. */
  completedAfterRestart: number;
  /** Extra delivery attempts that follow an attempt the verifier interrupted (worker killed, broker killed). */
  expectedRedeliveries: number;
  /** Extra attempts with no interruption to explain them. */
  unexpectedDuplicates: number;
  /** A copy delivered again after its `ack_confirmed`. */
  deliveredAfterCompletion: number;
  /** Obligations that never reached `ack_confirmed`. */
  missingCopies: number;
  /** Deliveries of a message or queue nobody owes. */
  unexpectedDeliveries: number;
  payloadMismatches: number;
  staleAcks: number;
}

export interface Report {
  readonly counts: Counts;
  /** Empty when the run reconciles. Each entry names the copy and what is wrong. */
  readonly problems: readonly string[];
}

const copyKey = (messageId: string, queue: string) => `${messageId}\u0000${queue}`;
const same = (a: readonly string[], b: readonly string[]) => a.length === b.length && [...a].sort().join("\u0000") === [...b].sort().join("\u0000");

export function reconcile(evidence: Evidence): Report {
  const { routes, publishes, deliveries, acks, interruptions } = evidence;
  const problems: string[] = [];
  const counts: Counts = {
    publishesConfirmed: 0,
    confirmedCopies: 0,
    publishesUnknownOutcome: 0,
    unknownOutcomeFoundAfterRestart: 0,
    ackedBeforeBrokerKill: 0,
    outstandingAtBrokerKill: 0,
    outstandingClaimedAtKill: 0,
    outstandingNeverClaimedAtKill: 0,
    deliveriesTotal: deliveries.length,
    deliveriesAfterRestart: deliveries.filter((d) => d.epoch >= 2).length,
    completedAfterRestart: 0,
    expectedRedeliveries: 0,
    unexpectedDuplicates: 0,
    deliveredAfterCompletion: 0,
    missingCopies: 0,
    unexpectedDeliveries: 0,
    payloadMismatches: 0,
    staleAcks: acks.filter((a) => a.result === "stale").length,
  };

  // What the broker owes, from the producer's confirmed responses, cross-checked against the scenario's routing table.
  const label = new Map<string, string>(); // copyKey -> "appId@queue"
  const owed = new Set<string>();
  const appIdOfMessage = new Map<string, string>();
  for (const p of publishes) {
    if (p.outcome !== "confirmed") continue;
    counts.publishesConfirmed++;
    const expectedQueues = routes[p.routingKey] ?? [];
    if (p.messageId === undefined || p.queues === undefined) {
      problems.push(`publish ${p.appId} is marked confirmed but has no message ID or destinations`);
      continue;
    }
    if (!same(p.queues, expectedQueues)) {
      problems.push(`publish ${p.appId} was confirmed for [${p.queues.join(", ")}] but the bindings say [${expectedQueues.join(", ")}]`);
    }
    appIdOfMessage.set(p.messageId, p.appId);
    for (const queue of p.queues) {
      const key = copyKey(p.messageId, queue);
      owed.add(key);
      label.set(key, `${p.appId}@${queue}`);
      counts.confirmedCopies++;
    }
  }

  // Publishes with no answer: the message may or may not exist. Find it later by application ID.
  const unknown = new Map(publishes.filter((p) => p.outcome === "unknown").map((p) => [p.appId, p]));
  counts.publishesUnknownOutcome = unknown.size;
  const unknownMessageIds = new Map<string, string>(); // messageId -> appId
  const unknownFound = new Set<string>();

  const deliveriesByCopy = new Map<string, DeliveryRecord[]>();
  for (const d of [...deliveries].sort((a, b) => a.seq - b.seq)) {
    const key = copyKey(d.messageId, d.queue);
    if (!d.payloadMatches) {
      counts.payloadMismatches++;
      problems.push(`delivery of ${d.messageId} on ${d.queue} carried a payload that differs from what was published`);
    }
    if (owed.has(key)) {
      if (d.appId !== appIdOfMessage.get(d.messageId)) {
        problems.push(`message ${d.messageId} was published as ${appIdOfMessage.get(d.messageId)} but delivered with payload ${d.appId}`);
      }
    } else {
      const candidate = d.appId === undefined ? undefined : unknown.get(d.appId);
      const alreadyBound = unknownMessageIds.get(d.messageId);
      if (candidate !== undefined && (alreadyBound === undefined || alreadyBound === candidate.appId) && (routes[candidate.routingKey] ?? []).includes(d.queue)) {
        // A publish the producer never heard back about, found durable after the restart. Its own obligation.
        unknownMessageIds.set(d.messageId, candidate.appId);
        unknownFound.add(candidate.appId);
        owed.add(key);
        label.set(key, `${candidate.appId}@${d.queue} (unconfirmed)`);
      } else {
        counts.unexpectedDeliveries++;
        problems.push(`unexpected delivery: message ${d.messageId} (payload ${d.appId ?? "unreadable"}) on queue ${d.queue}, which nothing owes`);
        continue;
      }
    }
    const list = deliveriesByCopy.get(key) ?? [];
    list.push(d);
    deliveriesByCopy.set(key, list);
  }
  counts.unknownOutcomeFoundAfterRestart = unknownFound.size;
  for (const appId of unknown.keys()) {
    if (!unknownFound.has(appId) && unknown.get(appId)!.confirmedOnTheWire === true) {
      problems.push(`publish ${appId} had no answer for the producer, but the broker had confirmed it on the wire, and it was never found after the restart`);
    }
  }

  // Completion, per copy: only ack_confirmed counts.
  const completedAt = new Map<string, AckRecord>();
  for (const a of [...acks].sort((x, y) => x.seq - y.seq)) {
    if (a.result !== "ack_confirmed") continue;
    const key = copyKey(a.messageId, a.queue);
    if (!owed.has(key)) {
      problems.push(`ack_confirmed for ${a.messageId} on ${a.queue}, which nothing owes`);
      continue;
    }
    const first = completedAt.get(key);
    if (first !== undefined) {
      problems.push(`${label.get(key)} reached ack_confirmed twice (deliveries ${first.deliveryId} and ${a.deliveryId})`);
      continue;
    }
    completedAt.set(key, a);
    if (a.epoch >= 2) counts.completedAfterRestart++;
  }

  // The broker was killed at the boundary between epochs: classify every confirmed copy at that instant.
  const killSeq = interruptions.find((i) => i.kind === "broker-killed")?.seq ?? Infinity;
  for (const p of publishes) {
    if (p.outcome !== "confirmed" || p.messageId === undefined || p.queues === undefined) continue;
    for (const queue of p.queues) {
      const key = copyKey(p.messageId, queue);
      const done = completedAt.get(key);
      if (done !== undefined && done.seq < killSeq) {
        counts.ackedBeforeBrokerKill++;
        continue;
      }
      counts.outstandingAtBrokerKill++;
      if ((deliveriesByCopy.get(key) ?? []).some((d) => d.seq < killSeq)) counts.outstandingClaimedAtKill++;
      else counts.outstandingNeverClaimedAtKill++;
    }
  }

  // Per copy: nothing is delivered after its completion; later attempts need an interruption to explain them.
  for (const [key, list] of deliveriesByCopy) {
    const done = completedAt.get(key);
    for (let i = 0; i < list.length; i++) {
      const d = list[i]!;
      if (done !== undefined && d.seq > done.seq) {
        counts.deliveredAfterCompletion++;
        problems.push(`${label.get(key)} was delivered again after its ack_confirmed (delivery ${d.deliveryId})`);
        continue;
      }
      if (i === 0) continue;
      const prev = list[i - 1]!;
      const interrupted = interruptions.some(
        (x) => x.seq > prev.seq && x.seq < d.seq && (x.kind === "broker-killed" || x.worker === prev.worker),
      );
      if (interrupted) counts.expectedRedeliveries++;
      else {
        counts.unexpectedDuplicates++;
        problems.push(`${label.get(key)} was delivered twice with nothing interrupting the first attempt (deliveries ${prev.deliveryId}, ${d.deliveryId})`);
      }
    }
  }

  for (const key of owed) {
    if (!completedAt.has(key)) {
      counts.missingCopies++;
      const seen = deliveriesByCopy.get(key)?.length ?? 0;
      problems.push(`${label.get(key)} never reached ack_confirmed (${seen === 0 ? "never delivered: lost work" : `delivered ${seen}x but not completed`})`);
    }
  }

  return { counts, problems };
}
