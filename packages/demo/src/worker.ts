// Demo worker entry point (temporary form): reads a local fixture file and runs the CSV
// export handler. This is NOT broker delivery. The handler returning means only that the
// CSV was written; it is not an acknowledgement and says nothing about broker state.
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { parseArgs } from "node:util";
import { exportReport } from "./export-csv.ts";
import { parseReportRequested } from "./fixture.ts";

const { values } = parseArgs({
  options: {
    "worker-id": { type: "string" },
    fixture: { type: "string" },
    "out-dir": { type: "string" },
  },
});

const workerId = values["worker-id"];
if (workerId === undefined || !/^[A-Za-z0-9_-]{1,32}$/.test(workerId)) {
  console.error("--worker-id is required (1-32 characters: letters, digits, _ or -)");
  process.exit(2);
}
if (values.fixture === undefined) {
  console.error("--fixture <path> is required");
  process.exit(2);
}
const outDir = resolve(values["out-dir"] ?? process.env["EXPORT_DIR"] ?? ".data/exports");

try {
  const job = parseReportRequested(JSON.parse(await readFile(resolve(values.fixture), "utf8")));
  console.log(`[worker ${workerId}] fixture loaded: job=${job.jobId}`);
  const result = await exportReport(job, outDir);
  console.log(
    `[worker ${workerId}] export written: job=${job.jobId} rows=${result.rows} bytes=${result.bytes} file=${result.path}`,
  );
} catch (err) {
  console.error(`[worker ${workerId}] export failed: ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
}
