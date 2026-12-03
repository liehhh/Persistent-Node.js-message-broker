// HTTPS job API for the private InterviewerAI integration. Mounted at /api/v1 on the one public HTTP origin.
//
//   POST /api/v1/jobs         producer token   publish a job; 201 only after the broker made it durable
//   POST /api/v1/jobs/claim   worker token     204 when empty, else the job + opaque receipt + lease expiry
//   POST /api/v1/jobs/ack     worker token     { "receipt": "..." }; 200 after the queue copy's completion is durable
//
// Credentials come from INTERVIEWER_PRODUCER_TOKEN and INTERVIEWER_WORKER_TOKEN. If either is missing the
// integration is disabled (nothing is mounted, no queue is declared) and the rest of the service starts as before.
// Tokens and receipts are never logged, never placed in URLs, and never stored anywhere but this process's memory
// (receipts as digests). Job bodies carry only identifiers: the API rejects any other field, so transcripts,
// resumes, answers and model credentials cannot reach the broker through it.
import { createHash, timingSafeEqual } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import type { ManagementPlugin, PluginContext } from "@broker/broker/plugin";
import { GatewayError, JobGateway, JOB_TYPES, type JobType } from "./gateway.ts";

const MAX_BODY_BYTES = 4 * 1024;
const MIN_TOKEN_LENGTH = 32;
const ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;

export interface InterviewerConfig {
  readonly producerToken: string;
  readonly workerToken: string;
  readonly leaseSeconds: number;
  readonly maxLeases: number;
}

function integerEnv(env: NodeJS.ProcessEnv, name: string, fallback: number, min: number, max: number): number {
  const text = env[name];
  if (text === undefined || text === "") return fallback;
  const value = /^\d+$/.test(text) ? Number(text) : NaN;
  if (!(value >= min && value <= max)) throw new Error(`${name} must be a whole number from ${min} to ${max}, got ${JSON.stringify(text)}`);
  return value;
}

/** Reads the configuration, or returns undefined (logging the reason, never a secret) when the integration stays off. */
export function readInterviewerConfig(env: NodeJS.ProcessEnv, log: (message: string) => void): InterviewerConfig | undefined {
  const producerToken = env["INTERVIEWER_PRODUCER_TOKEN"] ?? "";
  const workerToken = env["INTERVIEWER_WORKER_TOKEN"] ?? "";
  if (producerToken === "" && workerToken === "") return undefined;
  const off = (why: string) => {
    log(`interviewer API disabled: ${why}`);
    return undefined;
  };
  if (producerToken === "" || workerToken === "") return off("both INTERVIEWER_PRODUCER_TOKEN and INTERVIEWER_WORKER_TOKEN must be set");
  if (producerToken.length < MIN_TOKEN_LENGTH || workerToken.length < MIN_TOKEN_LENGTH) return off(`each token must be at least ${MIN_TOKEN_LENGTH} characters`);
  if (producerToken === workerToken) return off("the producer and worker tokens must be different");
  return {
    producerToken,
    workerToken,
    leaseSeconds: integerEnv(env, "INTERVIEWER_LEASE_SECONDS", 900, 5, 86_400),
    maxLeases: integerEnv(env, "INTERVIEWER_MAX_LEASES", 16, 1, 256),
  };
}

const sha = (text: string) => createHash("sha256").update(text).digest();

function bearer(req: IncomingMessage): string | undefined {
  const header = req.headers.authorization;
  const match = typeof header === "string" ? /^Bearer (\S+)$/.exec(header) : null;
  return match?.[1];
}

/** Constant-time comparison of digests, so the check leaks nothing about the expected token. */
function tokenMatches(presented: string | undefined, expected: string): boolean {
  return presented !== undefined && timingSafeEqual(sha(presented), sha(expected));
}

async function readJson(req: IncomingMessage): Promise<Record<string, unknown>> {
  if (!String(req.headers["content-type"] ?? "").toLowerCase().startsWith("application/json")) throw new GatewayError(415, "unsupported_media_type", "Send Content-Type: application/json.");
  let size = 0;
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    size += (chunk as Buffer).length;
    if (size > MAX_BODY_BYTES) throw new GatewayError(413, "body_too_large", `The body may be at most ${MAX_BODY_BYTES} bytes.`);
    chunks.push(chunk as Buffer);
  }
  let value: unknown;
  try {
    value = JSON.parse(Buffer.concat(chunks).toString("utf8"));
  } catch {
    throw new GatewayError(400, "invalid_json", "The body must be a JSON object.");
  }
  if (typeof value !== "object" || value === null || Array.isArray(value)) throw new GatewayError(400, "invalid_json", "The body must be a JSON object.");
  return value as Record<string, unknown>;
}

function parseJobRequest(body: Record<string, unknown>): { type: JobType; interviewId: string; jobId: string } {
  const allowed = new Set(["type", "interviewId", "jobId"]);
  for (const key of Object.keys(body)) {
    if (!allowed.has(key)) throw new GatewayError(400, "unknown_field", `Field ${JSON.stringify(key.slice(0, 40))} is not accepted. A job carries only type, interviewId and jobId; keep content out of the queue.`);
  }
  const type = body["type"];
  if (typeof type !== "string" || !JOB_TYPES.includes(type as JobType)) throw new GatewayError(400, "invalid_type", `type must be one of ${JOB_TYPES.join(", ")}.`);
  for (const field of ["interviewId", "jobId"] as const) {
    const value = body[field];
    if (typeof value !== "string" || !ID_PATTERN.test(value)) throw new GatewayError(400, "invalid_field", `${field} must be 1-128 characters: letters, digits, and . _ : - (starting with a letter or digit).`);
  }
  return { type: type as JobType, interviewId: body["interviewId"] as string, jobId: body["jobId"] as string };
}

export interface InterviewerPluginOptions {
  /** Tests only: a lease length finer than whole seconds. */
  readonly leaseMs?: number;
}

export async function createInterviewerPlugin(context: PluginContext, config: InterviewerConfig, options: InterviewerPluginOptions = {}): Promise<ManagementPlugin> {
  const gateway = new JobGateway({ tcp: context.tcp, leaseMs: options.leaseMs ?? config.leaseSeconds * 1000, maxLeases: config.maxLeases, log: context.log });
  await gateway.provision();
  context.log(`interviewer API enabled: queue interviewer-ai, lease ${options.leaseMs === undefined ? `${config.leaseSeconds} s` : `${options.leaseMs} ms`}, at most ${config.maxLeases} leased jobs`);

  const send = (res: ServerResponse, status: number, body?: unknown, headers: Record<string, string> = {}) => {
    res.writeHead(status, { "Cache-Control": "no-store", ...(body === undefined ? {} : { "Content-Type": "application/json" }), ...headers });
    res.end(body === undefined ? undefined : JSON.stringify(body));
  };

  const handle = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    const url = (req.url ?? "/").split("?")[0]!.replace(/\/+$/, "");
    const route = url === "/jobs" ? "publish" : url === "/jobs/claim" ? "claim" : url === "/jobs/ack" ? "ack" : undefined;
    if (route === undefined) throw new GatewayError(404, "not_found", "Not found.");
    if (req.method !== "POST") throw new GatewayError(405, "method_not_allowed", "Use POST.");
    // Authenticate before reading anything. Each token opens only its own routes.
    const presented = bearer(req);
    if (!tokenMatches(presented, route === "publish" ? config.producerToken : config.workerToken)) {
      if (presented === undefined) throw new GatewayError(401, "unauthorized", "A bearer token is required.");
      throw new GatewayError(403, "forbidden", "This token is not valid for this endpoint.");
    }

    if (route === "publish") {
      const job = parseJobRequest(await readJson(req));
      const { messageId } = await gateway.publish(job);
      return send(res, 201, { status: "queued", durable: true, type: job.type, interviewId: job.interviewId, jobId: job.jobId, messageId });
    }
    if (route === "claim") {
      req.resume(); // the claim takes no input
      const claimed = await gateway.claim();
      if (claimed === undefined) return send(res, 204);
      return send(res, 200, {
        job: { type: claimed.job.type, interviewId: claimed.job.interviewId, jobId: claimed.job.jobId, messageId: claimed.job.messageId },
        redelivered: claimed.redelivered,
        receipt: claimed.receipt,
        leaseExpiresAt: new Date(claimed.leaseExpiresAt).toISOString(),
        leaseSeconds: Math.round((claimed.leaseExpiresAt - Date.now()) / 1000),
      });
    }
    const body = await readJson(req);
    const receipt = body["receipt"];
    if (typeof receipt !== "string" || receipt.length < 16 || receipt.length > 128 || Object.keys(body).length !== 1) {
      throw new GatewayError(400, "invalid_body", 'The body must be {"receipt": "<receipt from claim>"}.');
    }
    const done = await gateway.acknowledge(receipt);
    return send(res, 200, { status: done.alreadyAcknowledged ? "already_acknowledged" : "acknowledged", durable: true, jobId: done.jobId });
  };

  return {
    mountPath: "/api/v1",
    handler(req, res) {
      handle(req, res).catch((err: unknown) => {
        if (err instanceof GatewayError) {
          const headers: Record<string, string> = {};
          if (err.retryAfterSeconds !== undefined) headers["Retry-After"] = String(err.retryAfterSeconds);
          if (err.status === 401) headers["WWW-Authenticate"] = "Bearer";
          send(res, err.status, { error: { code: err.code, message: err.message } }, headers);
        } else {
          console.error("interviewer API: unexpected error", err instanceof Error ? err.name : "unknown");
          send(res, 500, { error: { code: "internal_error", message: "Unexpected error." } });
        }
      });
    },
    close: () => gateway.close(),
  };
}
