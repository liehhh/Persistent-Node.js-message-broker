// The benchmark's only calculation logic that could silently misreport. No timing assertions.
import assert from "node:assert/strict";
import { test } from "node:test";
import { median, percentile, perSecond, summarize } from "../src/bench-stats.ts";

test("percentiles are nearest-rank and report their sample count", () => {
  const hundred = Array.from({ length: 100 }, (_, i) => i + 1); // 1..100
  assert.deepEqual(summarize(hundred), { n: 100, p50: 50, p95: 95, p99: 99, max: 100 });
  assert.deepEqual(summarize([5, 1, 3]), { n: 3, p50: 3, p95: 5, p99: 5, max: 5 }, "small samples round up and input order does not matter");
  assert.equal(percentile([7], 99), 7);
  assert.equal(summarize([]), undefined, "no successful samples means no percentiles, not zeros");
});

test("input is not modified, and median and rates handle edges", () => {
  const input = [3, 1, 2];
  summarize(input);
  assert.deepEqual(input, [3, 1, 2]);
  assert.equal(median([4, 1, 3, 2]), 2.5);
  assert.equal(median([]), undefined);
  assert.equal(perSecond(500, 250), 2000);
  assert.equal(perSecond(10, 0), undefined);
});
