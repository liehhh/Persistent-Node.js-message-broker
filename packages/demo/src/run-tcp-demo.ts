// Runs the real round trip: broker process -> producer process -> worker process, all
// talking over TCP through the SDK. Verifies the CSV and cleans up every process it starts.
//
// State is in the broker's memory only; stopping the broker discards it.
import { spawn, type ChildProcess } from "node:child_process";
import { mkdir, readdir, readFile, rm } from "node:fs/promises";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { BrokerClient } from "@broker/sdk";
import { exportFileName, toCsv } from "./export-csv.ts";
import { buildSampleFixture } from "./fixture.ts";
import { REPORT_QUEUE, REPORT_ROUTING_KEY } from "./tcp-topology.ts";

const STEP_TIMEOUT_MS = 20_000;
const JOB_ID = "demo-report-0001";
const outDir = resolve(".data/tcp-exports");

const localScript = (file: string) => fileURLToPath(new URL(file, import.meta.url));
const brokerMain = () => fileURLToPath(import.meta.resolve("@broker/broker/main"));

const running = new Set<ChildProcess>();

function exited(child: ChildProcess): Promise<number | null> {
  if (child.exitCode !== null || child.signalCode !== null) return Promise.resolve(child.exitCode);
  return new Promise((done) => child.once("exit", (code) => done(code)));
}

async function stop(child: ChildProcess): Promise<void> {
  if (child.exitCode === null && child.signalCode === null) child.kill();
  await exited(child);
  running.delete(child);
}

function launch(script: string, args: string[], stdout: "inherit" | "pipe"): ChildProcess {
  const child = spawn(process.execPath, [script, ...args], { stdio: ["ignore", stdout, "inherit"] });
  running.add(child);
  return child;
}

/** Runs a short-lived process to completion, killing it if it overruns. */
async function runToCompletion(label: string, script: string, args: string[]): Promise<void> {
  const child = launch(script, args, "inherit");
  const timer = setTimeout(() => child.kill(), STEP_TIMEOUT_MS);
  const code = await exited(child);
  clearTimeout(timer);
  running.delete(child);
  if (code !== 0) throw new Error(`${label} failed (exit code ${code})`);
}

/** Starts the broker on a free port and resolves once it prints its readiness line. */
function startBroker(): Promise<number> {
  const child = launch(brokerMain(), ["--port", "0"], "pipe");
  return new Promise((resolveReady, reject) => {
    const timer = setTimeout(() => reject(new Error("broker did not report readiness in time")), STEP_TIMEOUT_MS);
    child.once("exit", (code) => reject(new Error(`broker exited before it was ready (code ${code})`)));
    createInterface({ input: child.stdout! }).on("line", (line) => {
      console.log(`[broker] ${line}`);
      const match = /^broker listening host=\S+ port=(\d+)$/.exec(line);
      if (match) {
        clearTimeout(timer);
        resolveReady(Number(match[1]));
      }
    });
  });
}

let failed = false;
try {
  await rm(outDir, { recursive: true, force: true });
  await mkdir(outDir, { recursive: true });

  const port = await startBroker();
  const common = ["--port", String(port)];

  await runToCompletion("producer", localScript("./tcp-producer.ts"), [...common, "--job-id", JOB_ID]);
  await runToCompletion("worker", localScript("./tcp-worker.ts"), [...common, "--worker-id", "tcp-worker-1", "--out-dir", outDir]);

  // Verify the CSV the worker wrote from the delivered payload.
  const fixture = buildSampleFixture(JOB_ID);
  const expected = toCsv(fixture.columns, fixture.rows);
  const files = await readdir(outDir);
  const file = files[0];
  if (files.length !== 1 || file !== exportFileName(JOB_ID)) {
    throw new Error(`unexpected export directory contents: ${files.join(", ")}`);
  }
  const actual = await readFile(join(outDir, file), "utf8");
  if (actual !== expected) throw new Error("exported CSV does not match the expected contents");
  console.log(`[tcp-demo] verified CSV: ${join(outDir, file)} (${actual.length} bytes, ${fixture.rows.length} rows)`);

  // The acknowledged message must not be handed out again.
  const probe = await BrokerClient.connect({ port });
  try {
    await probe.declareQueue(REPORT_QUEUE);
    await probe.bind({ queue: REPORT_QUEUE, routingKey: REPORT_ROUTING_KEY });
    const again = await probe.claim({ queue: REPORT_QUEUE });
    if (again.kind !== "empty") throw new Error("the acknowledged message was delivered again");
  } finally {
    await probe.close();
  }
  console.log("[tcp-demo] OK: published, claimed, exported and acknowledged over TCP (broker state is in memory only)");
} catch (err) {
  failed = true;
  console.error(`[tcp-demo] FAILED: ${err instanceof Error ? err.message : String(err)}`);
} finally {
  await Promise.all([...running].map(stop));
}
process.exitCode = failed ? 1 : 0;
