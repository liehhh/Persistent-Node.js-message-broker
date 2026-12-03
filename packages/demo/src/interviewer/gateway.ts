// Job gateway for one private queue (`interviewer-ai`), built on the public SDK and the durable broker.
//
// Why a connection per lease. The broker's ownership rule is that a delivery belongs to the TCP connection that
// claimed it: while that connection lives nobody else can get the copy, and when it closes the broker returns the
// copy to ready (contract: connection ownership and requeue). An HTTP request is short-lived, so the gateway
// keeps the claiming connection open itself, on behalf of the worker, until the worker acknowledges or the lease
// expires. Closing the connection (expiry, or any failure) is therefore the one way a lease is released, and it
// is the broker's own requeue that makes the job claimable again. The gateway never fakes a requeue.
//
// A receipt is a random opaque string naming one lease, that is one delivery attempt. It is remembered only as
// a SHA-256 digest, in this process's memory. When the lease ends, or the process restarts (the broker's
// connections end with it and every unfinished copy is ready again after recovery), the receipt names nothing,
// so it can never acknowledge a later attempt.
//
// Vocabulary (CLAUDE.md): only the broker's `ack_confirmed` means the queue copy is complete.
import { createHash, randomBytes } from "node:crypto";
import { BrokerClient, ConnectionClosedError } from "@broker/sdk";

export const INTERVIEWER_QUEUE = "interviewer-ai";
export const JOB_TYPES = ["interview.plan", "interview.evaluate"] as const;
export type JobType = (typeof JOB_TYPES)[number];

/** The only data the broker ever sees for this integration: two identifiers and the job type. */
export interface JobPayload {
  readonly type: JobType;
  readonly interviewId: string;
  readonly jobId: string;
}

export class GatewayError extends Error {
  readonly status: number;
  readonly code: string;
  readonly retryAfterSeconds: number | undefined;
  constructor(status: number, code: string, message: string, retryAfterSeconds?: number) {
    super(message);
    this.status = status;
    this.code = code;
    this.retryAfterSeconds = retryAfterSeconds;
  }
}

export interface GatewayOptions {
  readonly tcp: { readonly host: string; readonly port: number };
  /** How long a claimed job is held for its worker. Must exceed the worker's longest execution time. */
  readonly leaseMs: number;
  /** Most simultaneously held jobs (each holds one broker connection). */
  readonly maxLeases: number;
  readonly log?: (message: string) => void;
}

export interface Claimed {
  readonly job: JobPayload & { readonly messageId: string };
  readonly receipt: string;
  readonly leaseExpiresAt: number;
  readonly redelivered: boolean;
}

interface Lease {
  readonly client: BrokerClient;
  readonly deliveryId: string;
  readonly jobId: string;
  readonly messageId: string;
  expiresAt: number;
  timer: NodeJS.Timeout;
  acknowledging: boolean;
}

const RECENT_ACKS_KEPT = 1024;
const digest = (receipt: string) => createHash("sha256").update(receipt).digest("base64url");

/** Parses what this gateway published. Anything else is not a job of ours. */
export function parseJobPayload(bytes: Uint8Array): JobPayload | undefined {
  try {
    const value: unknown = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
    if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
    const v = value as Record<string, unknown>;
    if (v["v"] !== 1 || !JOB_TYPES.includes(v["type"] as JobType) || typeof v["interviewId"] !== "string" || typeof v["jobId"] !== "string") return undefined;
    return { type: v["type"] as JobType, interviewId: v["interviewId"], jobId: v["jobId"] };
  } catch {
    return undefined;
  }
}

export class JobGateway {
  readonly #options: GatewayOptions;
  readonly #log: (message: string) => void;
  readonly #leases = new Map<string, Lease>(); // keyed by receipt digest
  /** Receipts whose acknowledgement was confirmed (digest to job ID), bounded: lets a retried ack succeed instead of looking stale. */
  readonly #recentAcks = new Map<string, string>();
  /** A connection that holds nothing, kept for the next claim so an empty poll does not open a socket. */
  #idle: BrokerClient | undefined;
  #producer: BrokerClient | undefined;
  /** Claims are serialized: one claim at a time keeps the lease bound exact. */
  #claimChain: Promise<unknown> = Promise.resolve();
  #closed = false;
  expired = 0;

  constructor(options: GatewayOptions) {
    this.#options = options;
    this.#log = options.log ?? (() => {});
  }

  get outstandingLeases(): number {
    return this.#leases.size;
  }

  /** Declares the queue and its binding (idempotent, durable). */
  async provision(): Promise<void> {
    const client = await this.#producerClient();
    await client.declareQueue(INTERVIEWER_QUEUE);
    await client.bind({ queue: INTERVIEWER_QUEUE, routingKey: INTERVIEWER_QUEUE });
  }

  async #producerClient(): Promise<BrokerClient> {
    if (this.#closed) throw new GatewayError(503, "shutting_down", "The service is shutting down.");
    if (this.#producer === undefined) {
      const client = await BrokerClient.connect(this.#options.tcp);
      void client.closed.then(() => {
        if (this.#producer === client) this.#producer = undefined;
      });
      this.#producer = client;
    }
    return this.#producer;
  }

  /** Publishes one job. Returns only once the broker has made the message durable. */
  async publish(job: JobPayload): Promise<{ messageId: string }> {
    const body = new TextEncoder().encode(JSON.stringify({ v: 1, type: job.type, interviewId: job.interviewId, jobId: job.jobId }));
    let client: BrokerClient;
    try {
      client = await this.#producerClient();
    } catch (err) {
      if (err instanceof GatewayError) throw err;
      throw new GatewayError(503, "broker_unavailable", "The job queue is not reachable. Nothing was queued; retry later.", 5);
    }
    let result;
    try {
      result = await client.publish({ routingKey: INTERVIEWER_QUEUE, payload: body });
    } catch (err) {
      if (err instanceof ConnectionClosedError && err.outcome === "unknown") {
        throw new GatewayError(502, "publish_outcome_unknown", "The queue connection dropped before confirming. The job may or may not have been queued; retrying is safe because workers deduplicate on jobId.");
      }
      throw new GatewayError(503, "broker_unavailable", "The job queue is not reachable. Nothing was queued; retry later.", 5);
    }
    switch (result.kind) {
      case "confirmed":
        return { messageId: result.messageId };
      case "rejected":
        if (result.reason === "copy_budget" || result.reason === "byte_budget") throw new GatewayError(429, "queue_full", "The queue is full. Nothing was queued; retry later.", 30);
        throw new GatewayError(503, "queue_unavailable", `The broker refused the job (${result.reason}). Nothing was queued; retry later.`, 30);
      case "unroutable":
        throw new GatewayError(503, "queue_unavailable", "The job queue is not set up. Nothing was queued.");
      case "enqueued":
        throw new GatewayError(503, "queue_not_durable", "The broker is not running in durable mode, so it cannot confirm durability. Nothing is promised.");
    }
  }

  /** Claims the next job for a worker and holds it under a lease, or returns undefined when the queue is empty. */
  claim(): Promise<Claimed | undefined> {
    const run = this.#claimChain.then(() => this.#claimOne());
    this.#claimChain = run.catch(() => undefined);
    return run;
  }

  async #claimOne(): Promise<Claimed | undefined> {
    if (this.#closed) throw new GatewayError(503, "shutting_down", "The service is shutting down.");
    if (this.#leases.size >= this.#options.maxLeases) {
      throw new GatewayError(429, "too_many_leases", `${this.#options.maxLeases} jobs are already leased. Acknowledge one or wait for a lease to expire.`, 5);
    }
    const client = this.#idle ?? (await BrokerClient.connect(this.#options.tcp).catch(() => undefined));
    this.#idle = undefined;
    if (client === undefined) throw new GatewayError(503, "broker_unavailable", "The job queue is not reachable.", 5);
    let claimed;
    try {
      claimed = await client.claim({ queue: INTERVIEWER_QUEUE });
    } catch {
      // A claim whose outcome is unknown can leave a delivery with this connection; closing it hands that back to the broker.
      await client.close().catch(() => {});
      throw new GatewayError(503, "broker_unavailable", "The job queue is not reachable.", 5);
    }
    if (claimed.kind === "empty") {
      this.#idle = client;
      return undefined;
    }
    if (claimed.kind === "at_limit") {
      await client.close().catch(() => {});
      throw new GatewayError(503, "broker_unavailable", "The broker connection was unexpectedly at its delivery limit.", 5);
    }
    const job = parseJobPayload(claimed.payload);
    if (job === undefined) {
      this.#log(`interviewer: message ${claimed.messageId} is not a job this service published; releasing it untouched`);
      await client.close().catch(() => {});
      throw new GatewayError(500, "invalid_job", "The next job in the queue is malformed. It was released untouched; an operator must look at it.");
    }

    const receipt = randomBytes(32).toString("base64url");
    const key = digest(receipt);
    const expiresAt = Date.now() + this.#options.leaseMs;
    const timer = setTimeout(() => void this.#expire(key), this.#options.leaseMs);
    timer.unref();
    this.#leases.set(key, { client, deliveryId: claimed.deliveryId, jobId: job.jobId, messageId: claimed.messageId, expiresAt, timer, acknowledging: false });
    // The broker closed the connection under us (for example it is shutting down): the lease is gone, and so is the broker's claim.
    void client.closed.then(() => {
      const lease = this.#leases.get(key);
      if (lease !== undefined && lease.client === client && !lease.acknowledging) this.#drop(key, "connection lost");
    });
    return { job: { ...job, messageId: claimed.messageId }, receipt, leaseExpiresAt: expiresAt, redelivered: claimed.redelivered };
  }

  #drop(key: string, why: string): Lease | undefined {
    const lease = this.#leases.get(key);
    if (lease === undefined) return undefined;
    this.#leases.delete(key);
    clearTimeout(lease.timer);
    this.#log(`interviewer: lease for job ${lease.jobId} ended (${why}); the broker returns it to ready`);
    return lease;
  }

  async #expire(key: string): Promise<void> {
    const lease = this.#leases.get(key);
    if (lease === undefined || lease.acknowledging) return;
    this.#drop(key, "expired");
    this.expired++;
    await lease.client.close().catch(() => {}); // the broker observes the close and requeues the copy
  }

  /** Acknowledges the job held under `receipt`. Resolves once the broker made the queue copy's completion durable. */
  async acknowledge(receipt: string): Promise<{ jobId: string; alreadyAcknowledged: boolean }> {
    const key = digest(receipt);
    const lease = this.#leases.get(key);
    if (lease === undefined) {
      const done = this.#recentAcks.get(key);
      if (done !== undefined) return { jobId: done, alreadyAcknowledged: true };
      throw new GatewayError(409, "stale_receipt", "This receipt does not name a current lease. It expired, was already used, or belongs to an earlier attempt. Nothing changed.");
    }
    if (lease.acknowledging) throw new GatewayError(409, "ack_in_progress", "An acknowledgement for this receipt is already in progress.");
    lease.acknowledging = true;
    clearTimeout(lease.timer);
    let result;
    try {
      result = await lease.client.acknowledge({ queue: INTERVIEWER_QUEUE, deliveryId: lease.deliveryId });
    } catch (err) {
      this.#leases.delete(key);
      await lease.client.close().catch(() => {});
      if (err instanceof ConnectionClosedError) {
        throw new GatewayError(502, "ack_outcome_unknown", "The connection to the queue dropped before the acknowledgement was confirmed. The job may or may not be complete; it may be delivered again, so deduplicate on jobId.");
      }
      throw new GatewayError(502, "ack_failed", "The broker did not accept the acknowledgement. The job may be delivered again.");
    }
    this.#leases.delete(key);
    if (result.kind === "stale") {
      await lease.client.close().catch(() => {});
      throw new GatewayError(409, "stale_receipt", "The broker no longer considers this the current attempt. Nothing changed.");
    }
    this.#recentAcks.set(key, lease.jobId);
    if (this.#recentAcks.size > RECENT_ACKS_KEPT) this.#recentAcks.delete(this.#recentAcks.keys().next().value as string);
    // This connection now holds nothing: keep it for the next claim, or close it.
    if (this.#idle === undefined && !this.#closed) this.#idle = lease.client;
    else await lease.client.close().catch(() => {});
    return { jobId: lease.jobId, alreadyAcknowledged: false };
  }

  async close(): Promise<void> {
    this.#closed = true;
    const clients: BrokerClient[] = [];
    for (const [key, lease] of this.#leases) {
      clearTimeout(lease.timer);
      clients.push(lease.client);
      this.#leases.delete(key);
    }
    for (const c of [this.#idle, this.#producer]) if (c !== undefined) clients.push(c);
    this.#idle = this.#producer = undefined;
    await Promise.allSettled(clients.map((c) => c.close()));
  }
}
