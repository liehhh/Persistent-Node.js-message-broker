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
