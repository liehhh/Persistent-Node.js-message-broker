// Supported demo handlers. A handler is the worker's own work on a message's business data; whether the
// broker considers the queue copy complete is decided only by the acknowledgement that follows.
export const HANDLER_NAME = "demo.echo";

/** The business payload a visitor's message carries. It knows nothing about broker IDs, queues or connections. */
export interface JobEnvelope {
  readonly handler: typeof HANDLER_NAME;
  readonly jobId: string;
  readonly input: unknown;
}

export interface HandlerResult {
  readonly handler: typeof HANDLER_NAME;
  readonly jobId: string;
  readonly handledBy: "worker A" | "worker B";
  /** The visitor's JSON, returned unchanged. */
  readonly echo: unknown;
  readonly inputBytes: number;
  readonly handledAt: string;
}

export function runHandler(job: JobEnvelope, worker: HandlerResult["handledBy"]): HandlerResult {
  if (job.handler !== HANDLER_NAME) throw new Error(`unsupported handler ${JSON.stringify(job.handler)}`);
  return {
    handler: HANDLER_NAME,
    jobId: job.jobId,
    handledBy: worker,
    echo: job.input,
    inputBytes: Buffer.byteLength(JSON.stringify(job.input), "utf8"),
    handledAt: new Date().toISOString(),
  };
}

const RUN_JOB_ID = /^visit-([0-9a-f]{12})$/;

/**
 * Ownership of a lane message, read from the bytes the demo itself published: an envelope for the supported
 * handler whose job ID names a visitor run. Anything else is not demo-run work and is never touched.
 */
export function parseRunJob(payload: Uint8Array): { readonly jobId: string; readonly runId: string } | undefined {
  try {
    const value: unknown = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(payload));
    if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
    const job = value as Record<string, unknown>;
    if (job["handler"] !== HANDLER_NAME || typeof job["jobId"] !== "string" || !("input" in job)) return undefined;
    const match = RUN_JOB_ID.exec(job["jobId"]);
    return match === null ? undefined : { jobId: job["jobId"], runId: match[1]! };
  } catch {
    return undefined;
  }
}
