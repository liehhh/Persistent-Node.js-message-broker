// The Grafana dashboard is only useful if it asks for metrics the broker really exports.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { createMetrics } from "../src/management/metrics.ts";
import { BrokerObserver } from "../src/management/observer.ts";

const dashboard = JSON.parse(readFileSync(fileURLToPath(new URL("../../../grafana/broker-dashboard.json", import.meta.url)), "utf8"));

test("the dashboard is importable: selectable Prometheus data source, unique panel ids, every query uses an exported broker metric", async () => {
  const variable = dashboard.templating.list.find((v: any) => v.name === "datasource");
  assert.deepEqual([variable?.type, variable?.query], ["datasource", "prometheus"]);

  const observer = new BrokerObserver({ mode: "durable", limits: { prefetch: 1, maxOutstandingCopies: 1, maxRetainedPayloadBytes: 1 } });
  const registry = createMetrics(observer);
  observer.publishConfirmed(2);
  const exported = await registry.metrics();
  const names = new Set([...exported.matchAll(/^# TYPE (\S+) /gm)].map((m) => m[1]!));

  const ids = dashboard.panels.map((p: any) => p.id);
  assert.equal(new Set(ids).size, ids.length, "panel ids are unique");
  let queries = 0;
  for (const panel of dashboard.panels) {
    assert.deepEqual(panel.datasource, { type: "prometheus", uid: "${datasource}" }, `${panel.title} uses the selected data source`);
    for (const target of panel.targets) {
      queries++;
      const used = [...String(target.expr).matchAll(/\bbroker_[a-z_]+/g)].map((m) => m[0].replace(/_(bucket|count|sum)$/, ""));
      assert.ok(used.length > 0, `${panel.title}: query references a broker metric`);
      for (const metric of used) assert.ok(names.has(metric), `${panel.title}: ${metric} is exported by /metrics`);
    }
  }
  assert.ok(queries >= 10);
  assert.match(exported, /broker_publish_confirm_duration_seconds_bucket\{le="0\.002"\} 1/, "histogram resolves milliseconds");
});

test("metric label cardinality is bounded: the only labels are reason and mode", async () => {
  const observer = new BrokerObserver({ mode: "memory", limits: { prefetch: 1, maxOutstandingCopies: 1, maxRetainedPayloadBytes: 1 } });
  const registry = createMetrics(observer);
  observer.publishRejected("copy_budget");
  observer.publishRejected("something_unexpected");
  const text = await registry.metrics();
  const labels = new Set([...text.matchAll(/^broker_\w+\{([^}]*)\}/gm)].flatMap((m) => m[1]!.split(",").map((l) => l.split("=")[0]!)));
  assert.deepEqual([...labels].filter((l) => l !== "le").sort(), ["mode", "reason"]);
  assert.match(text, /broker_publishes_rejected_total\{reason="other"\} 1/, "unknown reasons fold into other");
});
