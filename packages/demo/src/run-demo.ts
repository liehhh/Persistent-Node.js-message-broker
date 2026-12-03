// Runs the fixture demo: one producer process, then two independent worker processes
// that each process the same fixture file. Two workers on one file deliberately shows
// that reprocessing leaves a single complete CSV. A real broker would give each queue
// copy to one worker at a time; that behavior is not implemented here.
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

function run(script: string, args: string[]): Promise<void> {
  const path = fileURLToPath(new URL(script, import.meta.url));
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [path, ...args], { stdio: "inherit" });
    child.on("error", reject);
    child.on("exit", (code) =>
      code === 0 ? resolve() : reject(new Error(`${script} exited with code ${code}`)),
    );
  });
}

const fixture = ".data/fixtures/report-requested.json";
await run("./producer.ts", ["--out", fixture]);
await Promise.all([
  run("./worker.ts", ["--worker-id", "worker-1", "--fixture", fixture]),
  run("./worker.ts", ["--worker-id", "worker-2", "--fixture", fixture]),
]);
