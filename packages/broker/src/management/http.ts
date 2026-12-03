// Management HTTP listener: read-only JSON API, an SSE stream, /metrics and the built console, all from one
// origin. Separate from the broker's TCP protocol. Every response is derived from the observer's shared
// snapshot, so the API, SSE and metrics agree.
//
// Safe by construction: only GET is routed; the listener binds loopback by default; requests whose Host
// header is not the address we listen on are refused (DNS rebinding); nothing here can change broker state.

import { existsSync } from "node:fs";
import type { Server } from "node:http";
import path from "node:path";
import express, { type Request, type Response } from "express";
import type { Registry } from "prom-client";
import type { CreatePlugin, ManagementPlugin } from "./plugin.ts";
import type { BrokerObserver } from "./observer.ts";

const SSE_KEEPALIVE_MS = 5_000;
/** A client whose socket buffer holds more than this is not keeping up. */
const SSE_MAX_BUFFERED_BYTES = 256 * 1024;
/** Consecutive broadcast ticks a client may skip (its socket was full) before it is dropped. */
const SSE_MAX_SKIPPED_TICKS = 5;

export interface ManagementOptions {
  readonly observer: BrokerObserver;
  readonly metrics: Registry;
  readonly host?: string;
  /** 0 asks the OS for a free port. */
  readonly port?: number;
  /** Directory of the built console (index.html and assets). Without it the root explains how to build it. */
  readonly staticDir?: string;
  /** Broadcast cadence for SSE. Default 1000 ms. */
  readonly sseIntervalMs?: number;
  /** Most simultaneous SSE viewers; more get 503. Default 32. */
  readonly maxSseClients?: number;
  /**
   * The public origin this listener is served from (for example https://broker.example.com), when it is
   * reached through a proxy or a public hostname. Requests are accepted for this host and for loopback
   * names only; anything else gets 421.
   */
  readonly publicOrigin?: string;
  /** Hostnames a platform health checker uses. They may reach /healthz and /readyz only. */
  readonly healthCheckHosts?: readonly string[];
  /** Optional plugin, created just before routes are registered, and closed with the server. */
  readonly plugin?: { create: CreatePlugin; tcp: { host: string; port: number } };
  readonly log?: (message: string) => void;
}

interface SseClient {
  readonly res: Response;
  skipped: number;
}

export class ManagementServer {
  readonly #options: ManagementOptions;
  readonly #host: string;
  #server: Server | undefined;
  #plugin: ManagementPlugin | undefined;
  #port = 0;
  readonly #clients = new Set<SseClient>();
  #ticker: NodeJS.Timeout | undefined;
  #lastSentVersion = -1;
  #lastSentAt = 0;

  constructor(options: ManagementOptions) {
    this.#options = options;
    this.#host = options.host ?? "127.0.0.1";
    if (options.publicOrigin !== undefined) {
      const url = new URL(options.publicOrigin); // throws on a malformed value: fail at start, not at the first request
      if (url.protocol !== "http:" && url.protocol !== "https:") throw new Error(`publicOrigin must be an http(s) origin, got ${options.publicOrigin}`);
    }
  }

  /** `Origin` header values this listener serves: its public origin and the loopback origins on its port. */
  isAllowedOrigin(origin: string | undefined): boolean {
    if (origin === undefined) return false;
    if (this.#options.publicOrigin !== undefined && origin === new URL(this.#options.publicOrigin).origin) return true;
    return origin === `http://127.0.0.1:${this.#port}` || origin === `http://localhost:${this.#port}` || origin === `http://[::1]:${this.#port}`;
  }

  #allowedHosts(): Set<string> {
    const hosts = new Set([`127.0.0.1:${this.#port}`, `localhost:${this.#port}`, `[::1]:${this.#port}`]);
    if (this.#host !== "0.0.0.0" && this.#host !== "::") hosts.add(`${this.#host}:${this.#port}`);
    if (this.#options.publicOrigin !== undefined) hosts.add(new URL(this.#options.publicOrigin).host.toLowerCase());
    return hosts;
  }

  /** Number of connected SSE viewers. */
  get sseClientCount(): number {
    return this.#clients.size;
  }

  /** Broadcasts to all viewers now, as the timer does. Exposed so tests need no sleeping. */
  broadcast(): void {
    const { observer } = this.#options;
    const snapshot = observer.snapshot();
    const now = Date.now();
    if (snapshot.version === this.#lastSentVersion && now - this.#lastSentAt < SSE_KEEPALIVE_MS) return;
    this.#lastSentVersion = snapshot.version;
    this.#lastSentAt = now;
    const frame = sseFrame(snapshot.version, JSON.stringify(snapshot)); // serialized once for every viewer
    for (const client of this.#clients) {
      if (client.res.writableNeedDrain || client.res.writableLength > SSE_MAX_BUFFERED_BYTES) {
        // Snapshots are whole state, so skipping one loses nothing. A viewer that stays full is dropped,
        // so a stuck browser never makes the broker buffer without bound. EventSource reconnects and
        // gets a fresh snapshot first.
        if (++client.skipped >= SSE_MAX_SKIPPED_TICKS) this.#drop(client, true);
        continue;
      }
      client.skipped = 0;
      client.res.write(frame);
    }
  }

  async listen(): Promise<{ host: string; port: number }> {
    const { plugin } = this.#options;
    if (plugin !== undefined) {
      this.#plugin = await plugin.create({
        tcp: plugin.tcp,
        isAllowedOrigin: (origin) => this.isAllowedOrigin(origin),
        publicOrigin: this.#options.publicOrigin,
        log: this.#options.log ?? ((message) => console.log(message)),
      });
    }
    const app = this.#app();
    return new Promise((resolve, reject) => {
      const server = app.listen(this.#options.port ?? 0, this.#host);
      server.once("error", reject);
      server.once("listening", () => {
        server.off("error", reject);
        const address = server.address();
        if (address === null || typeof address === "string") return reject(new Error("management listener has no address"));
        this.#server = server;
        this.#port = address.port;
        this.#ticker = setInterval(() => this.broadcast(), this.#options.sseIntervalMs ?? 1000);
        this.#ticker.unref();
        resolve({ host: address.address, port: address.port });
      });
    });
  }

  async close(): Promise<void> {
    if (this.#ticker !== undefined) clearInterval(this.#ticker);
    this.#ticker = undefined;
    for (const client of [...this.#clients]) this.#drop(client, false);
    await this.#plugin?.close().catch((err: unknown) => console.error("broker: management plugin failed to close cleanly:", err));
    const server = this.#server;
    this.#server = undefined;
    if (server === undefined) return;
    await new Promise<void>((resolve) => {
      server.close(() => resolve());
      server.closeAllConnections();
    });
  }

  #drop(client: SseClient, destroy: boolean): void {
    if (!this.#clients.delete(client)) return;
    if (destroy) client.res.destroy();
    else client.res.end();
  }

  #app(): express.Express {
    const { observer, metrics } = this.#options;
    const app = express();
    app.disable("x-powered-by");

    // DNS-rebinding guard: only the names this listener is reachable by. A platform health checker may
    // use its own hostname, but only for the readiness paths.
    const hostGuard = (req: Request, res: Response, next: () => void) => {
      const host = (req.headers.host ?? "").toLowerCase();
      if (this.#allowedHosts().has(host)) return next();
      const healthHosts = this.#options.healthCheckHosts ?? [];
      if (healthHosts.includes(host.split(":")[0]!) && (req.path === "/healthz" || req.path === "/readyz")) return next();
      res.status(421).type("text/plain").send("unrecognized Host header");
    };
    app.use(hostGuard);

    app.get(["/healthz", "/readyz"], (_req, res) => {
      const { broker } = observer.snapshot();
      res.status(broker.ready ? 200 : 503).json({ ready: broker.ready, mode: broker.mode });
    });

    app.get("/metrics", async (_req, res) => {
      res.set("Content-Type", metrics.contentType);
      res.send(await metrics.metrics());
    });

    app.get("/api/snapshot", (_req, res) => void res.json(observer.snapshot()));
    app.get("/api/overview", (_req, res) => {
      const { queues: _queues, connections: _connections, ...overview } = observer.snapshot();
      res.json(overview);
    });
    app.get("/api/queues", (_req, res) => {
      const { generatedAt, version, queues } = observer.snapshot();
      res.json({ generatedAt, version, queues });
    });
    app.get("/api/connections", (_req, res) => {
      const { generatedAt, version, connections } = observer.snapshot();
      res.json({ generatedAt, version, connections });
    });
    app.get("/api/timeline", (req, res) => {
      const text = (value: unknown) => (typeof value === "string" && value.length > 0 && value.length <= 512 ? value : undefined);
      const limit = typeof req.query["limit"] === "string" && /^\d{1,4}$/.test(req.query["limit"]) ? Number(req.query["limit"]) : undefined;
      const kind = text(req.query["kind"]);
      const kinds = ["publish", "claim", "requeue", "complete", "disconnect"] as const;
      res.json(observer.timeline({ messageId: text(req.query["messageId"]), queue: text(req.query["queue"]), kind: kinds.find((k) => k === kind), limit }));
    });

    app.get("/api/events", (req, res) => this.#subscribe(req, res));
    if (this.#plugin !== undefined) app.use(this.#plugin.mountPath, this.#plugin.handler);
    app.use("/api", (_req, res) => void res.status(404).json({ error: "not found" }));

    const staticDir = this.#options.staticDir;
    if (staticDir !== undefined && existsSync(path.join(staticDir, "index.html"))) {
      app.use(express.static(staticDir, { index: "index.html", maxAge: "1h", setHeaders: (res, file) => file.endsWith("index.html") && res.setHeader("Cache-Control", "no-cache") }));
      app.get(/^\/(?!api\/|metrics$).*/, (_req, res) => void res.sendFile(path.join(staticDir, "index.html")));
    } else {
      app.get("/", (_req, res) => {
        res.type("text/plain").send("Management API is up. The console is not built: run `pnpm build` and restart. API: /api/snapshot, /api/events, /metrics\n");
      });
    }
    return app;
  }

  #subscribe(req: Request, res: Response): void {
    if (this.#clients.size >= (this.#options.maxSseClients ?? 32)) {
      res.status(503).json({ error: "too many live viewers" });
      return;
    }
    res.status(200).set({ "Content-Type": "text/event-stream", "Cache-Control": "no-cache, no-transform", Connection: "keep-alive", "X-Accel-Buffering": "no" });
    res.flushHeaders();
    req.socket.setNoDelay(true);
    req.socket.setTimeout(0);
    res.write("retry: 2000\n\n");
    // A fresh snapshot first, so a reconnecting viewer never starts from stale numbers.
    const snapshot = this.#options.observer.snapshot();
    res.write(sseFrame(snapshot.version, JSON.stringify(snapshot)));
    const client: SseClient = { res, skipped: 0 };
    this.#clients.add(client);
    const gone = () => void this.#clients.delete(client);
    req.on("close", gone);
    res.on("error", gone);
  }
}

function sseFrame(id: number, json: string): string {
  return `id: ${id}\nevent: snapshot\ndata: ${json}\n\n`;
}
