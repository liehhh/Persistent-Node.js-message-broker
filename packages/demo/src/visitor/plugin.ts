// Management plugin for the visitor walkthrough: `--management-plugin packages/demo/src/visitor/plugin.ts`.
// Mounted at /visit on the broker's one public HTTP origin, next to the console, /api and SSE.
//
// Scoping. A run is addressed only by its secret token (header X-Run-Token), returned once when the run is
// created. There is no run listing and no way to name another visitor's run, and every action acts on the
// token's own run, its own lane and its own two worker connections. The visitor's JSON and the handler result
// are returned only to that token. They never enter /metrics or the public activity feed (the timeline holds
// ids and event kinds, never payloads).
//
//   POST   /visit/runs                  start a run (409 + retryAfterSeconds when every lane is busy)
//   GET    /visit/runs/current          this run's state
//   POST   /visit/runs/current/send     { "payload": "<JSON text>" }  publish; worker A claims and pauses
//   POST   /visit/runs/current/finish   worker A runs the handler and acknowledges
//   POST   /visit/runs/current/disconnect  close worker A's connection; worker B takes over
//   DELETE /visit/runs/current          end the run
import type { IncomingMessage, ServerResponse } from "node:http";
import type { ManagementPlugin, PluginContext } from "@broker/broker/plugin";
import { RunError, RunManager, type Run } from "./runs.ts";

const MAX_BODY_BYTES = 8 * 1024;

function integerEnv(name: string, fallback: number, min: number, max: number): number {
  const text = process.env[name];
  if (text === undefined || text === "") return fallback;
  const value = /^\d+$/.test(text) ? Number(text) : NaN;
  if (!(value >= min && value <= max)) throw new Error(`${name} must be a whole number from ${min} to ${max}, got ${JSON.stringify(text)}`);
  return value;
}

async function readBody(req: IncomingMessage): Promise<unknown> {
  let size = 0;
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    size += (chunk as Buffer).length;
    if (size > MAX_BODY_BYTES) throw new RunError(413, "Request body is too large.");
    chunks.push(chunk as Buffer);
  }
  if (chunks.length === 0) return {};
  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8"));
  } catch {
    throw new RunError(400, "Request body must be JSON.");
  }
}

export interface PluginOptions {
  readonly lanes?: number;
  readonly maxPayloadBytes?: number;
  readonly idleMs?: number;
  readonly maxLifetimeMs?: number;
}

/** Creates the plugin. Limits come from DEMO_LANES, DEMO_MAX_PAYLOAD_BYTES and DEMO_RUN_IDLE_SECONDS unless given. */
export function createVisitorPlugin(context: PluginContext, options: PluginOptions = {}): ManagementPlugin {
  const manager = new RunManager({
    tcp: context.tcp,
    lanes: options.lanes ?? integerEnv("DEMO_LANES", 4, 1, 32),
    maxPayloadBytes: options.maxPayloadBytes ?? integerEnv("DEMO_MAX_PAYLOAD_BYTES", 2048, 16, 65_536),
    idleMs: options.idleMs ?? integerEnv("DEMO_RUN_IDLE_SECONDS", 120, 5, 3600) * 1000,
    ...(options.maxLifetimeMs === undefined ? {} : { maxLifetimeMs: options.maxLifetimeMs }),
    log: context.log,
  });
  context.log(`visitor demo: ${JSON.stringify(manager.limits)}`);

  const send = (res: ServerResponse, status: number, body: unknown, headers: Record<string, string> = {}) => {
    res.writeHead(status, { "Content-Type": "application/json", "Cache-Control": "no-store", ...headers });
    res.end(JSON.stringify(body));
  };

  const handle = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    const url = (req.url ?? "/").split("?")[0]!.replace(/\/+$/, "");
    const method = req.method ?? "GET";
    // Every state-changing request must come from a page this origin served (public origin or loopback) and
    // be JSON, which makes a cross-site form post impossible. The token is a second, independent check.
    if (method !== "GET") {
      if (!context.isAllowedOrigin(req.headers.origin)) throw new RunError(403, "Requests must come from this site.");
      if (method === "POST" && !String(req.headers["content-type"] ?? "").startsWith("application/json")) throw new RunError(415, "Send application/json.");
    }

    if (method === "POST" && url === "/runs") {
      const run = await manager.create();
      return send(res, 201, { token: run.token, run: run.view(), limits: manager.limits });
    }
    if (url === "/limits" && method === "GET") return send(res, 200, { ...manager.limits, activeRuns: manager.activeRuns });

    const tokenHeader = req.headers["x-run-token"];
    const run: Run | undefined = manager.get(typeof tokenHeader === "string" ? tokenHeader : undefined);
    if (!url.startsWith("/runs/current")) throw new RunError(404, "Not found.");
    if (run === undefined) throw new RunError(404, "No such run. It may have expired; start a new one.");

    if (method === "GET" && url === "/runs/current") return send(res, 200, run.view());
    if (method === "DELETE" && url === "/runs/current") {
      await run.end();
      return send(res, 200, run.view());
    }
    if (method === "POST") {
      switch (url) {
        case "/runs/current/send": {
          const body = (await readBody(req)) as { payload?: unknown };
          if (typeof body.payload !== "string") throw new RunError(400, 'Body must be {"payload": "<JSON text>"}.');
          await run.send(body.payload);
          return send(res, 200, run.view());
        }
        case "/runs/current/finish":
          await run.finish();
          return send(res, 200, run.view());
        case "/runs/current/disconnect":
          await run.disconnect();
          return send(res, 200, run.view());
      }
    }
    throw new RunError(404, "Not found.");
  };

  return {
    mountPath: "/visit",
    handler(req, res) {
      handle(req, res).catch((err: unknown) => {
        if (err instanceof RunError) {
          send(res, err.status, { error: err.message, ...(err.retryAfterSeconds === undefined ? {} : { retryAfterSeconds: err.retryAfterSeconds }) }, err.retryAfterSeconds === undefined ? {} : { "Retry-After": String(err.retryAfterSeconds) });
        } else {
          console.error("visitor demo: unexpected error", err);
          send(res, 500, { error: "Unexpected error." });
        }
      });
    },
    close: () => manager.close(),
  };
}

export default async function create(context: PluginContext): Promise<ManagementPlugin> {
  return createVisitorPlugin(context);
}
