// Production start command: `node packages/demo/src/start-production.ts` (or `pnpm start:production`).
//
// Runs the real broker (packages/broker/src/main.ts) in ONE process, configured from environment variables:
//   - one public HTTP origin on 0.0.0.0:$PORT serving the prebuilt React console, the Express API, SSE
//     and the visitor walkthrough (the visitor plugin);
//   - the broker's TCP protocol on loopback only (127.0.0.1:$BROKER_PORT, default 7070);
//   - the durable journal in $BROKER_DATA_DIR (default /data/broker), which this program never deletes.
// It serves prebuilt assets: nothing is compiled or bundled at start. Build first (`pnpm build:production`).
//
// Environment:
//   PORT                 required. The public HTTP port (Railway sets it).
//   BROKER_DATA_DIR      durable directory. Default /data/broker (mount a persistent volume there).
//   PUBLIC_ORIGIN        public origin, for example https://broker.example.com. Falls back to
//                        https://$RAILWAY_PUBLIC_DOMAIN. Without it only loopback Host names are accepted.
//   BROKER_PORT          loopback TCP port for the broker protocol. Default 7070.
//   DEMO_LANES, DEMO_MAX_PAYLOAD_BYTES, DEMO_RUN_IDLE_SECONDS   visitor limits (defaults 4, 2048, 120).
//   INTERVIEWER_PRODUCER_TOKEN, INTERVIEWER_WORKER_TOKEN        enable the private job API at /api/v1 (docs/interviewer-api.md).
//   INTERVIEWER_LEASE_SECONDS, INTERVIEWER_MAX_LEASES           its lease length (default 900) and lease bound (default 16).
import { existsSync, mkdirSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

function fail(message: string): never {
  console.error(`start-production: ${message}`);
  process.exit(2);
}

const port = process.env["PORT"];
if (port === undefined || !/^\d+$/.test(port) || Number(port) < 1 || Number(port) > 65535) fail("PORT must be set to the public HTTP port (1-65535)");

const dataDir = path.resolve(process.env["BROKER_DATA_DIR"] || "/data/broker");
try {
  mkdirSync(dataDir, { recursive: true });
} catch (err) {
  fail(`cannot create or use BROKER_DATA_DIR ${dataDir}: ${err instanceof Error ? err.message : String(err)}`);
}

let publicOrigin = process.env["PUBLIC_ORIGIN"];
if (!publicOrigin && process.env["RAILWAY_PUBLIC_DOMAIN"]) publicOrigin = `https://${process.env["RAILWAY_PUBLIC_DOMAIN"]}`;
if (publicOrigin) {
  try {
    publicOrigin = new URL(publicOrigin).origin;
  } catch {
    fail(`PUBLIC_ORIGIN is not a URL: ${publicOrigin}`);
  }
}

const brokerMain = import.meta.resolve("@broker/broker/main"); // a file: URL, which dynamic import needs on Windows too
const consoleDist = fileURLToPath(new URL("../../console/dist", import.meta.url));
if (!existsSync(path.join(consoleDist, "index.html"))) fail(`the console is not built (${consoleDist} has no index.html). Run: pnpm build:production`);

// Everything below is read by the broker's own flag parsing (flags first, then these variables).
process.env["BROKER_HOST"] = "127.0.0.1"; // the broker protocol stays private
process.env["BROKER_PORT"] ||= "7070";
process.env["BROKER_DATA_DIR"] = dataDir;
process.env["BROKER_MANAGEMENT_HOST"] = "0.0.0.0";
process.env["BROKER_MANAGEMENT_PORT"] = port;
process.env["BROKER_MANAGEMENT_PLUGIN"] = fileURLToPath(new URL("./production-plugin.ts", import.meta.url));
process.env["BROKER_PRIVATE_QUEUES"] ||= "interviewer-ai"; // counted in aggregates, hidden from the public queue list, connection list and activity feed
if (publicOrigin) process.env["BROKER_MANAGEMENT_PUBLIC_ORIGIN"] = publicOrigin;
else console.warn("start-production: WARNING no PUBLIC_ORIGIN (or RAILWAY_PUBLIC_DOMAIN): browsers using a public hostname will get 421. Set PUBLIC_ORIGIN.");

console.log(`start-production: public HTTP 0.0.0.0:${port}, origin ${publicOrigin ?? "(loopback only)"}, durable directory ${dataDir} (never deleted by this program)`);
await import(brokerMain); // runs the broker; it handles SIGTERM and SIGINT itself
