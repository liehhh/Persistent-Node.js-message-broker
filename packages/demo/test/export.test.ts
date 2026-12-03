import assert from "node:assert/strict";
import { mkdtemp, readdir, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, test } from "node:test";
import { exportFileName, exportReport, toCsv } from "../src/export-csv.ts";
import { buildSampleFixture, FixtureError, parseReportRequested } from "../src/fixture.ts";

const EXPECTED = [
  "order_id,customer,region,amount_eur",
  '1001,"Acme, Inc.",EMEA,1250.5',
  "1002,Globex,APAC,310",
  '1003,"Initech ""East""",AMER,87.25',
  "1004,Umbrella,EMEA,4200",
  "1005,Hooli,AMER,15.75",
  "",
].join("\n");

let dir: string;
before(async () => {
  dir = await mkdtemp(join(tmpdir(), "export-test-"));
});
after(async () => {
  await rm(dir, { recursive: true, force: true });
});

test("processing the same job twice leaves one complete final CSV", async () => {
  const outDir = join(dir, "twice");
  const job = buildSampleFixture("job-42");

  const first = await exportReport(job, outDir);
  const second = await exportReport(job, outDir);

  assert.equal(first.path, second.path);
  assert.deepEqual(await readdir(outDir), [exportFileName("job-42")], "only the final file remains, no temp files");
  assert.equal(await readFile(second.path, "utf8"), EXPECTED);
});

test("concurrent processing of the same job leaves one identical CSV", async () => {
  const outDir = join(dir, "concurrent");
  const job = buildSampleFixture("job-43");

  await Promise.all([exportReport(job, outDir), exportReport(job, outDir)]);

  const files = await readdir(outDir);
  assert.deepEqual(files, [exportFileName("job-43")]);
  assert.equal(await readFile(join(outDir, files[0]!), "utf8"), EXPECTED);
});

test("filenames are safe and distinct for distinct job IDs", () => {
  assert.match(exportFileName("../../etc/passwd"), /^[A-Za-z0-9_-]+\.csv$/);
  assert.notEqual(exportFileName("a/b"), exportFileName("a_b"));
  assert.notEqual(exportFileName("Job1"), exportFileName("job1"));
});

test("toCsv quotes commas, quotes and newlines", () => {
  assert.equal(toCsv(["a"], [["x,y"], ['q"r'], ["l1\nl2"]]), 'a\n"x,y"\n"q""r"\n"l1\nl2"\n');
});

test("malformed fixtures are rejected", () => {
  assert.throws(() => parseReportRequested({ type: "other" }), FixtureError);
  assert.throws(
    () => parseReportRequested({ type: "report.requested", jobId: "x", columns: ["a", "b"], rows: [[1]] }),
    FixtureError,
  );
});
