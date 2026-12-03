// The recovery verifier is only useful if it fails when recovery is wrong. These feed reconcile()
// evidence from a consistent run and from broken ones.
import assert from "node:assert/strict";
import { test } from "node:test";
import { reconcile, type AckRecord, type DeliveryRecord, type Evidence } from "../src/reconcile.ts";

const routes = { fan: ["a", "b"], one: ["c"] };
const payload = (appId: string) => JSON.stringify({ appId });

const delivery = (seq: number, epoch: number, worker: string, queue: string, messageId: string, appId: string): DeliveryRecord => ({
  seq, epoch, worker, queue, messageId, deliveryId: `d${seq}`, appId, payloadMatches: true, redelivered: false,
});
const ack = (seq: number, epoch: number, d: DeliveryRecord): AckRecord => ({
  seq, epoch, worker: d.worker, queue: d.queue, messageId: d.messageId, deliveryId: d.deliveryId, result: "ack_confirmed",
});

/** m1 fans out to a and b; m2 goes to c; "lost" has no answer. a/m1 completes, then the broker is killed. */
function consistent(): Evidence {
  const a1 = delivery(1, 1, "w1", "a", "m1", "p1");
  const c1 = delivery(3, 1, "w1", "c", "m2", "p2"); // claimed, never acknowledged before the kill
  const b2 = delivery(5, 2, "w3", "b", "m1", "p1");
  const c2 = delivery(7, 2, "w3", "c", "m2", "p2");
  const l2 = delivery(9, 2, "w3", "c", "m9", "lost");
  return {
    routes,
    publishes: [
      { appId: "p1", routingKey: "fan", outcome: "confirmed", messageId: "m1", queues: ["a", "b"] },
      { appId: "p2", routingKey: "one", outcome: "confirmed", messageId: "m2", queues: ["c"] },
      { appId: "lost", routingKey: "one", outcome: "unknown", confirmedOnTheWire: true },
    ],
    deliveries: [a1, c1, b2, c2, l2],
    acks: [ack(2, 1, a1), ack(6, 2, b2), ack(8, 2, c2), ack(10, 2, l2)],
    interruptions: [{ seq: 4, kind: "broker-killed" }],
  };
}

test("a consistent run reconciles, and its counts separate completed, outstanding, redelivered and unknown-outcome copies", () => {
  const { counts, problems } = reconcile(consistent());
  assert.deepEqual(problems, []);
  assert.deepEqual(
    [counts.confirmedCopies, counts.ackedBeforeBrokerKill, counts.outstandingAtBrokerKill, counts.outstandingClaimedAtKill, counts.outstandingNeverClaimedAtKill],
    [3, 1, 2, 1, 1],
  );
  assert.deepEqual([counts.expectedRedeliveries, counts.completedAfterRestart, counts.publishesUnknownOutcome, counts.unknownOutcomeFoundAfterRestart], [1, 3, 1, 1]);
});

test("lost work, resurrected work, stray deliveries and unexplained duplicates are each reported", () => {
  const base = consistent();

  const lostCopy = reconcile({ ...base, deliveries: base.deliveries.filter((d) => d.queue !== "b"), acks: base.acks.filter((a) => a.queue !== "b") });
  assert.equal(lostCopy.counts.missingCopies, 1);
  assert.match(lostCopy.problems.join("\n"), /p1@b never reached ack_confirmed \(never delivered: lost work\)/);

  const resurrected = reconcile({ ...base, deliveries: [...base.deliveries, delivery(11, 2, "w3", "a", "m1", "p1")] });
  assert.equal(resurrected.counts.deliveredAfterCompletion, 1);

  const stray = reconcile({ ...base, deliveries: [...base.deliveries, delivery(11, 2, "w3", "c", "m1", "p1")] });
  assert.equal(stray.counts.unexpectedDeliveries, 1, "message m1 was never bound to queue c");

  const noKill = reconcile({ ...base, interruptions: [] });
  assert.equal(noKill.counts.unexpectedDuplicates, 1, "a second attempt with no interruption to explain it");

  const lostOnTheWire = reconcile({ ...base, deliveries: base.deliveries.filter((d) => d.appId !== "lost"), acks: base.acks.filter((a) => a.messageId !== "m9") });
  assert.match(lostOnTheWire.problems.join("\n"), /lost.*confirmed it on the wire/);
});
