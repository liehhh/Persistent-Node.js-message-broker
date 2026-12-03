// Visitor runs for the "Trace your message" walkthrough.
//
// Isolation: a run owns one lane for its whole life. A lane is one durable queue (demo.echo.laneN) bound
// to its own routing key, so only that run's message can ever be claimed by that run's two workers, and
// nobody else's job can be touched by what the run does. Lanes are a fixed small set: that bounds both
// simultaneous runs and the number of queues the broker ever declares.
//
// The two "workers" are real broker connections made through the public SDK (worker A, then worker B,
// which only connects to claim after A is gone). "Simulate disconnect" closes A's socket; the broker
// sees the connection close and requeues the copy itself. Nothing here fakes a broker event: the trace
// the visitor sees is the broker's own timeline.
//
// Vocabulary (CLAUDE.md): the handler producing a result is the worker's own work. Only the broker's
// `ack_confirmed` means the queue copy is complete.
import { randomBytes } from "node:crypto";
import { BrokerClient, ConnectionClosedError } from "@broker/sdk";
import { runHandler, parseRunJob, HANDLER_NAME, type HandlerResult, type JobEnvelope } from "./handlers.ts";

export type RunState = "ready" | "held" | "requeueing" | "completed" | "failed" | "expired" | "ended";

export interface RunView {
  readonly runId: string;
  readonly state: RunState;
  readonly handler: typeof HANDLER_NAME;
  /** The visitor's own JSON text, shown back to them only. */
  readonly payloadText: string | null;
  readonly jobId: string | null;
  readonly messageId: string | null;
  readonly queue: string;
  /** Delivery attempts in order, each with the worker that held it. */
  readonly deliveries: ReadonlyArray<{ readonly deliveryId: string; readonly worker: "A" | "B" }>;
  readonly result: HandlerResult | null;
  readonly acknowledged: boolean;
  readonly error: string | null;
  readonly createdAt: number;
  readonly expiresAt: number;
  readonly limits: { readonly maxPayloadBytes: number; readonly idleSeconds: number };
}

export class RunError extends Error {
  readonly status: number;
  readonly retryAfterSeconds: number | undefined;
  constructor(status: number, message: string, retryAfterSeconds?: number) {
    super(message);
    this.status = status;
    this.retryAfterSeconds = retryAfterSeconds;
  }
}

export interface RunManagerOptions {
  readonly tcp: { readonly host: string; readonly port: number };
  /** Simultaneous runs (and queues). Default 4. */
  readonly lanes?: number;
  readonly maxPayloadBytes?: number;
  /** A run with no visitor action for this long is ended. Default 120 s. */
  readonly idleMs?: number;
  /** Hard limit on a run's life, whatever the visitor does. Default 10 min. */
  readonly maxLifetimeMs?: number;
  /** Finished and expired runs stay readable (result, trace) until their idle time passes; at most this many are kept. */
  readonly maxRetainedRuns?: number;
  readonly log?: (message: string) => void;
}

const SURVIVOR_CLAIM_ATTEMPTS = 100;
const SURVIVOR_CLAIM_EVERY_MS = 50;
const LANE_CHECK_LIMIT = 50;
const REQUEUE_SETTLE_MS = 150;

const laneQueue = (lane: number) => `demo.echo.lane${lane}`;

class Run {
  readonly token = randomBytes(24).toString("base64url");
  readonly id = randomBytes(6).toString("hex");
  readonly createdAt = Date.now();
  readonly #manager: RunManager;
  readonly lane: number;
  state: RunState = "ready";
  payloadText: string | null = null;
  jobId: string | null = null;
  messageId: string | null = null;
  deliveries: Array<{ deliveryId: string; worker: "A" | "B" }> = [];
  result: HandlerResult | null = null;
  acknowledged = false;
  error: string | null = null;
  expiresAt = 0;
  #idleTimer: NodeJS.Timeout | undefined;
  #lifeTimer: NodeJS.Timeout | undefined;
  #workerA: BrokerClient | undefined;
  #workerB: BrokerClient | undefined;
  /** Serializes visitor actions so a double click cannot run the same step twice. */
  #busy = false;
  #ended = false;

  constructor(manager: RunManager, lane: number) {
    this.#manager = manager;
    this.lane = lane;
    this.touch();
    this.#lifeTimer = setTimeout(() => void this.#end("expired", "This run reached its maximum lifetime."), manager.maxLifetimeMs);
    this.#lifeTimer.unref();
  }

  get queue(): string {
    return laneQueue(this.lane);
  }

  get active(): boolean {
    return this.state === "ready" || this.state === "held" || this.state === "requeueing";
  }

  /** Any visitor action keeps the run alive for another idle period. */
  touch(): void {
    clearTimeout(this.#idleTimer);
    this.expiresAt = Date.now() + this.#manager.idleMs;
    this.#idleTimer = setTimeout(() => void this.#end("expired", `This run was idle for ${Math.round(this.#manager.idleMs / 1000)} s and was ended.`), this.#manager.idleMs);
    this.#idleTimer.unref();
  }

  view(): RunView {
    return {
      runId: this.id,
      state: this.state,
      handler: HANDLER_NAME,
      payloadText: this.payloadText,
      jobId: this.jobId,
      messageId: this.messageId,
      queue: this.queue,
      deliveries: this.deliveries.map((d) => ({ ...d })),
      result: this.result,
      acknowledged: this.acknowledged,
      error: this.error,
      createdAt: this.createdAt,
      expiresAt: this.expiresAt,
      limits: { maxPayloadBytes: this.#manager.maxPayloadBytes, idleSeconds: Math.round(this.#manager.idleMs / 1000) },
    };
  }

  async #exclusive<T>(action: () => Promise<T>): Promise<T> {
    if (this.#busy) throw new RunError(409, "Another step of this run is still in progress.");
    this.#busy = true;
    try {
      this.touch();
      return await action();
    } finally {
      this.#busy = false;
    }
  }

  /** Publishes the visitor's JSON and has worker A claim it and pause before running the handler. */
  send(payloadText: string): Promise<void> {
    return this.#exclusive(async () => {
      if (this.state !== "ready") throw new RunError(409, this.state === "held" ? "A message was already sent in this run." : `This run is ${this.state}.`);
      const bytes = Buffer.byteLength(payloadText, "utf8");
      if (bytes > this.#manager.maxPayloadBytes) throw new RunError(413, `Payload is ${bytes} bytes; the limit is ${this.#manager.maxPayloadBytes}.`);
      let input: unknown;
      try {
        input = JSON.parse(payloadText);
      } catch (err) {
        throw new RunError(400, `Payload is not valid JSON: ${err instanceof Error ? err.message : String(err)}`);
      }
      const jobId = `visit-${this.id}`;
      const envelope: JobEnvelope = { handler: HANDLER_NAME, jobId, input };
      const published = await this.#manager.publish(this.lane, envelope).catch((err: unknown) => {
        if (err instanceof ConnectionClosedError && err.outcome === "unknown") {
          this.#fail("The broker connection dropped before confirming the publish, so its outcome is unknown. This run was stopped.");
        }
        throw err instanceof RunError ? err : new RunError(502, err instanceof Error ? err.message : String(err));
      });
      this.payloadText = payloadText;
      this.jobId = jobId;
      this.messageId = published.messageId;

      try {
        const worker = await BrokerClient.connect(this.#manager.tcp);
        this.#workerA = worker;
        const claimed = await worker.claim({ queue: this.queue });
        if (claimed.kind !== "delivery") throw new RunError(502, `Worker A could not claim the confirmed message (${claimed.kind}).`);
        // Ownership check: the lane should hold only this run's message. If it does not, take nothing from it
        // (closing this connection returns the copy to ready untouched) and stop without showing its payload.
        if (claimed.messageId !== this.messageId) throw new RunError(500, "The lane held a message that does not belong to this run.");
        this.deliveries.push({ deliveryId: claimed.deliveryId, worker: "A" });
        this.state = "held";
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.#fail(`The message was published, but worker A could not take it: ${message}`);
        throw new RunError(502, this.error!);
      }
    });
  }

  /** Worker A runs the handler and acknowledges. */
  finish(): Promise<void> {
    return this.#exclusive(async () => {
      if (this.state !== "held" || this.#workerA === undefined) throw new RunError(409, "There is no held job to finish.");
      const delivery = this.deliveries.at(-1)!;
      this.result = runHandler(this.#envelope(), "worker A");
      const ack = await this.#workerA.acknowledge({ queue: this.queue, deliveryId: delivery.deliveryId }).catch((err: unknown) => {
        this.#fail(`The acknowledgement did not complete: ${err instanceof Error ? err.message : String(err)}`);
        throw new RunError(502, this.error!);
      });
      this.acknowledged = ack.kind === "ack_confirmed";
      if (!this.acknowledged) this.#fail(`The broker answered ${ack.kind} to the acknowledgement.`);
      else await this.#end("completed");
    });
  }

  /** Closes worker A's socket while it holds the delivery; worker B claims the requeued copy and completes it. */
  disconnect(): Promise<void> {
    return this.#exclusive(async () => {
      if (this.state !== "held" || this.#workerA === undefined) throw new RunError(409, "There is no held job to interrupt.");
      this.state = "requeueing";
      try {
        const survivor = await BrokerClient.connect(this.#manager.tcp);
        this.#workerB = survivor;
        await this.#workerA.close(); // abrupt: the broker observes the connection closing and requeues the copy itself
        this.#workerA = undefined;

        for (let attempt = 0; attempt < SURVIVOR_CLAIM_ATTEMPTS; attempt++) {
          const claimed = await survivor.claim({ queue: this.queue });
          if (claimed.kind === "delivery") {
            if (claimed.messageId !== this.messageId) throw new RunError(500, "Worker B received a different message than the one sent.");
            this.deliveries.push({ deliveryId: claimed.deliveryId, worker: "B" });
            this.result = runHandler(this.#envelope(), "worker B");
            const ack = await survivor.acknowledge({ queue: this.queue, deliveryId: claimed.deliveryId });
            this.acknowledged = ack.kind === "ack_confirmed";
            if (!this.acknowledged) throw new RunError(502, `The broker answered ${ack.kind} to worker B's acknowledgement.`);
            await this.#end("completed");
            return;
          }
          await new Promise((resolve) => setTimeout(resolve, SURVIVOR_CLAIM_EVERY_MS)); // the requeue is applied when the broker notices the close
        }
        throw new RunError(504, "Worker B did not receive the requeued message in time.");
      } catch (err) {
        this.#fail(err instanceof Error ? err.message : String(err));
        throw new RunError(err instanceof RunError ? err.status : 502, this.error!);
      }
    });
  }

  /** Ends the run now (visitor leaving, or shutdown). Safe to repeat. */
  end(): Promise<void> {
    return this.#end("ended");
  }

  #envelope(): JobEnvelope {
    return { handler: HANDLER_NAME, jobId: this.jobId!, input: JSON.parse(this.payloadText!) };
  }

  #fail(message: string): void {
    this.error = message;
    void this.#end("failed");
  }

  async #end(state: RunState, reason?: string): Promise<void> {
    if (this.#ended) return;
    this.#ended = true;
    if (reason !== undefined && this.error === null) this.error = reason;
    if (this.active) this.state = state;
    clearTimeout(this.#lifeTimer);
    clearTimeout(this.#idleTimer);
    // Keep the record readable for one more idle period, then forget it.
    this.expiresAt = Date.now() + this.#manager.idleMs;
    const forget = setTimeout(() => this.#manager.forget(this), this.#manager.idleMs);
    forget.unref();
    const workers = [this.#workerA, this.#workerB].filter((w): w is BrokerClient => w !== undefined);
    this.#workerA = this.#workerB = undefined;
    await Promise.allSettled(workers.map((w) => w.close()));
    await this.#manager.releaseLane(this.lane);
  }
}

export class RunManager {
  readonly tcp: { readonly host: string; readonly port: number };
  readonly maxPayloadBytes: number;
  readonly idleMs: number;
  readonly maxLifetimeMs: number;
  readonly #laneCount: number;
  readonly #maxRetained: number;
  readonly #log: (message: string) => void;
  readonly #busyLanes = new Set<number>();
  readonly #runs = new Map<string, Run>();
  #admin: BrokerClient | undefined;
  #closed = false;
  /** Jobs found without a live owner and acknowledged unrun (see #prepareLane). Counted since this process started. */
  abandoned = 0;

  constructor(options: RunManagerOptions) {
    this.tcp = options.tcp;
    this.#laneCount = options.lanes ?? 4;
    this.maxPayloadBytes = options.maxPayloadBytes ?? 2048;
    this.idleMs = options.idleMs ?? 120_000;
    this.maxLifetimeMs = options.maxLifetimeMs ?? 10 * 60_000;
    this.#maxRetained = options.maxRetainedRuns ?? 64;
    this.#log = options.log ?? (() => {});
  }

  get activeRuns(): number {
    return this.#busyLanes.size;
  }

  get limits() {
    return { lanes: this.#laneCount, maxPayloadBytes: this.maxPayloadBytes, idleSeconds: Math.round(this.idleMs / 1000) };
  }

  get status() {
    return { ...this.limits, activeRuns: this.activeRuns, abandonedJobs: this.abandoned };
  }

  async #adminClient(): Promise<BrokerClient> {
    if (this.#admin === undefined) {
      const client = await BrokerClient.connect(this.tcp);
      void client.closed.then(() => {
        if (this.#admin === client) this.#admin = undefined;
      });
      this.#admin = client;
    }
    return this.#admin;
  }

  /**
   * Lane hygiene, run when a lane is taken and again when its run ends. A lane belongs to at most one run, so
   * at those moments any demo-run job still in it is abandoned: its owner (a visitor session that ended, or
   * that died with a previous process) can no longer receive a result. The explicit outcome for such a job is:
   * it is acknowledged WITHOUT running the handler and the fact is logged (job ID and message ID only, never
   * the payload). The broker records an ordinary completion; nothing is purged.
   *
   * Anything that is not recognizably a demo-run job is left exactly as it is: the lane is quarantined and not
   * used. Inspection uses its own short-lived connection, so a message claimed and not acknowledged goes back
   * to ready when that connection closes.
   */
  async #prepareLane(lane: number, settle: boolean): Promise<"clean" | "quarantined"> {
    const queue = laneQueue(lane);
    const inspector = await BrokerClient.connect(this.tcp);
    try {
      for (let i = 0; i < LANE_CHECK_LIMIT; i++) {
        let claimed = await inspector.claim({ queue });
        if (claimed.kind === "empty" && settle) {
          // A closed connection's copy is requeued when the broker notices the close; look once more shortly.
          await new Promise((resolve) => setTimeout(resolve, REQUEUE_SETTLE_MS));
          claimed = await inspector.claim({ queue });
        }
        if (claimed.kind !== "delivery") return "clean";
        const owned = parseRunJob(claimed.payload);
        if (owned === undefined) {
          this.#log(`visitor demo: lane ${lane} holds a message that is not a demo-run job (message ${claimed.messageId}); leaving it untouched and not using this lane`);
          return "quarantined";
        }
        const ack = await inspector.acknowledge({ queue, deliveryId: claimed.deliveryId });
        if (ack.kind === "ack_confirmed") {
          this.abandoned++;
          this.#log(`visitor demo: abandoned job ${owned.jobId} (message ${claimed.messageId}) found in lane ${lane}; its visitor run is gone, so it was acknowledged without running the handler`);
        }
      }
      this.#log(`visitor demo: lane ${lane} still held jobs after ${LANE_CHECK_LIMIT} checks; not using this lane`);
      return "quarantined";
    } finally {
      await inspector.close().catch(() => {});
    }
  }

  /** Starts a run on a free lane, or throws a 409 with a retry hint. */
  async create(): Promise<Run> {
    if (this.#closed) throw new RunError(503, "The demo is shutting down.");
    let lane = 0;
    let quarantined = 0;
    for (let i = 1; i <= this.#laneCount && lane === 0; i++) {
      if (this.#busyLanes.has(i)) continue;
      this.#busyLanes.add(i); // claimed before any await, so concurrent creates cannot take the same lane
      try {
        const admin = await this.#adminClient();
        await admin.declareQueue(laneQueue(i));
        await admin.bind({ queue: laneQueue(i), routingKey: laneQueue(i) });
        // Whatever a previous run or process left here (for example recovered from the journal after a restart) is classified.
        if ((await this.#prepareLane(i, false)) === "clean") {
          lane = i;
          break;
        }
        quarantined++;
        this.#busyLanes.delete(i);
      } catch (err) {
        this.#busyLanes.delete(i);
        throw new RunError(502, `Could not prepare a lane: ${err instanceof Error ? err.message : String(err)}`);
      }
    }
    if (lane === 0) {
      if (quarantined > 0) throw new RunError(503, "The demo lane holds a message that is not demo work, so it is not being used. The operator needs to look at it.");
      throw new RunError(409, `All ${this.#laneCount} demo lanes are in use. Try again shortly.`, 15);
    }
    const run = new Run(this, lane);
    this.#runs.set(run.token, run);
    this.#evict();
    this.#log(`visitor run ${run.id} started on lane ${lane}`);
    return run;
  }

  get(token: string | undefined): Run | undefined {
    return token === undefined ? undefined : this.#runs.get(token);
  }

  async publish(lane: number, envelope: JobEnvelope): Promise<{ messageId: string }> {
    const admin = await this.#adminClient();
    const result = await admin.publish({ routingKey: laneQueue(lane), payload: new TextEncoder().encode(JSON.stringify(envelope)) });
    if (result.kind === "confirmed") return { messageId: result.messageId };
    if (result.kind === "rejected") throw new RunError(503, `The broker refused the message (${result.reason}). Nothing was recorded; try again later.`);
    throw new RunError(502, `Unexpected publish outcome: ${result.kind}.`);
  }

  async releaseLane(lane: number): Promise<void> {
    try {
      await this.#prepareLane(lane, true);
    } catch (err) {
      this.#log(`lane ${lane} drain failed: ${err instanceof Error ? err.message : String(err)}`);
    } finally {
      this.#busyLanes.delete(lane);
    }
  }

  forget(run: Run): void {
    if (this.#runs.get(run.token) === run && !run.active) this.#runs.delete(run.token);
  }

  #evict(): void {
    if (this.#runs.size <= this.#maxRetained) return;
    for (const [token, run] of this.#runs) {
      if (this.#runs.size <= this.#maxRetained) break;
      if (!run.active) this.#runs.delete(token);
    }
  }

  async close(): Promise<void> {
    this.#closed = true;
    await Promise.allSettled([...this.#runs.values()].map((run) => run.end()));
    await this.#admin?.close().catch(() => {});
  }
}

export type { Run };
