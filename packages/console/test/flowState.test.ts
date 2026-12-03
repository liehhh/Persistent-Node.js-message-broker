import assert from "node:assert/strict";
import { test } from "node:test";
import type { TimelineEvent } from "@broker/broker/model";
import { buildStages, visualAt, type RunFacts } from "../src/flowState.ts";

const MSG = "m-1234567890";
const D1 = "d-1";
const D2 = "d-2";
const ev = (seq: number, kind: TimelineEvent["kind"], deliveryId: string | null, attempt: number | null, redelivered = false): TimelineEvent =>
  ({ seq, at: seq, kind, queues: ["demo.echo.lane1"], messageId: MSG, deliveryId, attempt, redelivered, connection: "c" }) as TimelineEvent;

const facts = (over: Partial<RunFacts> = {}): RunFacts => ({
  queue: "demo.echo.lane1",
  deliveries: [{ deliveryId: D1, worker: "A" }, { deliveryId: D2, worker: "B" }],
  result: null,
  submitted: true,
  ...over,
});
const final = (f: RunFacts, e: TimelineEvent[]) => { const s = buildStages(f, e); return visualAt(s, s.length); };

test("nothing is shown as saved before the durable publish event", () => {
  const v = final(facts(), []);
  assert.equal(v.status.producer, "Message submitted");
  assert.notEqual(v.status.broker, "Saved to disk");
  assert.equal(v.token, "producer");
  assert.equal(final(facts(), [ev(1, "publish", null, null)]).status.broker, "Saved to disk");
});

test("a claim by worker A holds the token there as attempt 1", () => {
  const v = final(facts(), [ev(1, "publish", null, null), ev(2, "claim", D1, 1)]);
  assert.equal(v.token, "workerA");
  assert.equal(v.status.workerA, "Holding message · Attempt 1");
  assert.equal(v.complete, false);
});

test("requeue returns the token to the queue; the next claim moves it to worker B with a new delivery", () => {
  const events = [ev(1, "publish", null, null), ev(2, "claim", D1, 1), ev(3, "requeue", D1, 1), ev(4, "claim", D2, 2, true)];
  const stages = buildStages(facts(), events);
  const afterRequeue = visualAt(stages, 4);
  assert.equal(afterRequeue.token, "queue");
  assert.equal(afterRequeue.status.workerA, "Disconnected");
  assert.equal(afterRequeue.edges["queue-workerA"], "lost");
  const v = visualAt(stages, stages.length);
  assert.equal(v.token, "workerB");
  assert.equal(v.status.workerB, "Holding message · Attempt 2");
  assert.deepEqual(v.deliveryIds, { A: D1, B: D2 });
});

test("completion is shown only at the broker's durable event; the result and ACK come first and are not completion", () => {
  const claimed = [ev(1, "publish", null, null), ev(2, "claim", D1, 1)];
  const withResult = final(facts({ result: { handledBy: "worker A" } }), claimed);
  assert.equal(withResult.complete, false);
  assert.equal(withResult.ack.at, "traveling");
  assert.equal(withResult.status.workerA, "ACK sent · waiting for the broker");

  const done = final(facts({ result: { handledBy: "worker A" } }), [...claimed, ev(3, "complete", D1, 1)]);
  assert.equal(done.complete, true);
  assert.equal(done.ack.at, "broker");
  assert.equal(done.status.queue, "Copy complete");
});

test("redelivery route ends at worker B with the durable ACK", () => {
  const events = [ev(1, "publish", null, null), ev(2, "claim", D1, 1), ev(3, "requeue", D1, 1), ev(4, "claim", D2, 2, true), ev(5, "complete", D2, 2)];
  const stages = buildStages(facts({ result: { handledBy: "worker B" } }), events);
  assert.deepEqual(stages.map((s) => s.kind), ["submitted", "publish", "claim", "requeue", "claim", "result", "ack-sent", "complete"]);
  const v = visualAt(stages, stages.length);
  assert.equal(v.status.workerB, "Done · ACK confirmed");
  assert.equal(v.ack.worker, "B");
});

test("events are ordered by sequence and de-duplicated, so replays give identical stages", () => {
  const events = [ev(2, "claim", D1, 1), ev(1, "publish", null, null), ev(2, "claim", D1, 1), ev(1, "publish", null, null)];
  const a = buildStages(facts(), events);
  assert.deepEqual(a.map((s) => s.kind), ["submitted", "publish", "claim"]);
  assert.deepEqual(buildStages(facts(), [...events, ...events]), a);
});
