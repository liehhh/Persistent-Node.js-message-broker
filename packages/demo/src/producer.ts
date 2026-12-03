// Demo producer (temporary form): writes a report.requested fixture to a local file.
// It does NOT publish to a broker; no broker protocol exists yet.
import { mkdir, writeFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { parseArgs } from "node:util";
import { buildSampleFixture } from "./fixture.ts";

const { values } = parseArgs({
  options: {
    "job-id": { type: "string", default: "demo-report-0001" },
    out: { type: "string", default: ".data/fixtures/report-requested.json" },
  },
});

const fixture = buildSampleFixture(values["job-id"]);
const out = resolve(values.out);
await mkdir(dirname(out), { recursive: true });
await writeFile(out, JSON.stringify(fixture, null, 2) + "\n", "utf8");
console.log(`[producer] fixture file written: job=${fixture.jobId} file=${out}`);
