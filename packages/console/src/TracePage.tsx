// "Trace your message": the visitor edits a small JSON payload, sends it to the demo.echo handler, and
// watches the broker's own events for that one message. Every row of the trace is an event the broker
// observed (publish confirmed, claim, requeue, completion); the only rows that are not are labelled as
// the worker's own work. The visitor's payload and result come from their own run only (secret token kept
// in this tab's sessionStorage), never from the shared feed.
import { useCallback, useEffect, useMemo, useState } from "react";
import type { TimelineEvent } from "./api.ts";
import { useTimeline } from "./api.ts";
import { FlowDiagram } from "./FlowDiagram.tsx";
import { formatClock, shortId } from "./format.ts";

interface RunView {
  runId: string;
  state: "ready" | "held" | "requeueing" | "completed" | "failed" | "expired" | "ended";
  handler: string;
  payloadText: string | null;
  jobId: string | null;
  messageId: string | null;
  queue: string;
  deliveries: Array<{ deliveryId: string; worker: "A" | "B" }>;
  result: { handler: string; jobId: string; handledBy: string; echo: unknown; inputBytes: number; handledAt: string } | null;
  acknowledged: boolean;
  error: string | null;
  expiresAt: number;
  limits: { maxPayloadBytes: number; idleSeconds: number };
}

const TOKEN_KEY = "broker-demo-run-token";
const DEFAULT_PAYLOAD = '{\n  "greeting": "hello",\n  "n": 1\n}';
const FALLBACK_MAX_BYTES = 2048;

class ApiError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

async function api<T>(method: string, path: string, token: string | null, body?: unknown): Promise<T> {
  const response = await fetch(path, {
    method,
    headers: { ...(body !== undefined || method === "POST" ? { "Content-Type": "application/json" } : {}), ...(token ? { "X-Run-Token": token } : {}) },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const data = (await response.json().catch(() => ({}))) as Record<string, unknown>;
  if (!response.ok) throw new ApiError(response.status, typeof data["error"] === "string" ? data["error"] : `HTTP ${response.status}`);
  return data as T;
}

const textBytes = (text: string) => new TextEncoder().encode(text).length;

function validate(text: string, maxBytes: number): string | undefined {
  const bytes = textBytes(text);
  if (bytes > maxBytes) return `${bytes} bytes is over the ${maxBytes}-byte limit.`;
  try {
    JSON.parse(text);
  } catch (err) {
    return `Not valid JSON: ${err instanceof Error ? err.message : String(err)}`;
  }
  return undefined;
}

export function TracePage({ latestSeq }: { latestSeq: number | undefined }) {
  const [token, setToken] = useState<string | null>(() => sessionStorage.getItem(TOKEN_KEY));
  const [run, setRun] = useState<RunView>();
  const [payload, setPayload] = useState(DEFAULT_PAYLOAD);
  const [busy, setBusy] = useState<string>();
  const [problem, setProblem] = useState<string>();
  const [now, setNow] = useState(Date.now());
  const [bump, setBump] = useState(0);

  const forget = useCallback(() => {
    sessionStorage.removeItem(TOKEN_KEY);
    setToken(null);
    setRun(undefined);
  }, []);

  // Resume this tab's run after a reload, and notice expiry.
  const refresh = useCallback(async () => {
    if (token === null) return;
    try {
      setRun(await api<RunView>("GET", "/visit/runs/current", token));
    } catch (err) {
      if (err instanceof ApiError && err.status === 404) forget();
    }
  }, [token, forget]);
  useEffect(() => void refresh(), [refresh]);
  useEffect(() => {
    const active = run !== undefined && (run.state === "ready" || run.state === "held" || run.state === "requeueing");
    const timer = window.setInterval(() => {
      setNow(Date.now());
      if (active) void refresh();
    }, 1000);
    return () => window.clearInterval(timer);
  }, [run, refresh]);

  const maxBytes = run?.limits.maxPayloadBytes ?? FALLBACK_MAX_BYTES;
  const invalid = useMemo(() => validate(payload, maxBytes), [payload, maxBytes]);
  const { data: trace, error: traceError } = useTimeline(run?.messageId ? { messageId: run.messageId, limit: 100 } : undefined, latestSeq, bump);

  const act = async (label: string, action: () => Promise<void>) => {
    setBusy(label);
    setProblem(undefined);
    try {
      await action();
      setBump((n) => n + 1); // fetch the events this action just caused without waiting for the next live snapshot
    } catch (err) {
      setProblem(err instanceof Error ? err.message : String(err));
      await refresh();
    } finally {
      setBusy(undefined);
    }
  };

  const send = () =>
    act("send", async () => {
      let current = token;
      if (current === null || run === undefined || run.state !== "ready") {
        const created = await api<{ token: string; run: RunView }>("POST", "/visit/runs", null);
        current = created.token;
        sessionStorage.setItem(TOKEN_KEY, current);
        setToken(current);
        setRun(created.run);
      }
      setRun(await api<RunView>("POST", "/visit/runs/current/send", current, { payload }));
    });
  const step = (label: string, path: string) => act(label, async () => setRun(await api<RunView>("POST", path, token)));
  const startOver = () =>
    act("reset", async () => {
      if (token !== null) await api<RunView>("DELETE", "/visit/runs/current", token).catch(() => undefined);
      forget();
    });

  const sent = run?.messageId != null;
  const events = trace?.events ?? [];
  // Mount the diagram once the run (and its events) are known, so a reload shows the current state instead of replaying it.
  const flowReady = token === null || (run !== undefined && (run.messageId === null || trace !== undefined));
  const workerOf = (deliveryId: string | null) => run?.deliveries.find((d) => d.deliveryId === deliveryId)?.worker;

  return (
    <div className="trace">
      <section className="panel intro">
        <h2>Trace your message</h2>
        <p>
          Send a small JSON message to a durable queue handled by <code>demo.echo</code>. You will see the broker record it on disk, hand it to a worker, and, if you wish, lose that worker and hand the <em>same message</em> to another.
          Every line of the trace below is an event the broker itself observed.
        </p>
      </section>

      <section className="panel" aria-labelledby="payload-title">
        <h3 id="payload-title">1. Your message</h3>
        <label htmlFor="payload" className="muted small">Handler <code>demo.echo</code> returns your JSON unchanged. Keep it under {maxBytes} bytes.</label>
        <textarea
          id="payload"
          spellCheck={false}
          value={sent ? (run?.payloadText ?? payload) : payload}
          readOnly={sent}
          onChange={(e) => setPayload(e.target.value)}
          aria-invalid={!sent && invalid !== undefined}
          aria-describedby="payload-help"
          rows={5}
        />
        <div id="payload-help" className="row between">
          <span className={!sent && invalid ? "note-inline error" : "muted small"}>{sent ? "Sent." : invalid ?? "Valid JSON."}</span>
          <span className="muted small">{textBytes(sent ? (run?.payloadText ?? "") : payload)} / {maxBytes} bytes</span>
        </div>
        {!sent && (
          <div className="actions">
            <button className="primary" onClick={send} disabled={busy !== undefined || invalid !== undefined}>{busy === "send" ? "Sending…" : "Send message"}</button>
          </div>
        )}
        {problem !== undefined && <p className="note error" role="alert">{problem}</p>}
      </section>

      {flowReady && (
        <section className="panel flow-panel" aria-labelledby="flow-title">
          <h3 id="flow-title">2. Follow your message</h3>
          <FlowDiagram
            facts={{ queue: run?.queue ?? "demo.echo", deliveries: run?.deliveries ?? [], result: run?.result ?? null, submitted: sent || busy === "send" }}
            events={events}
            messageId={run?.messageId ?? null}
            runKey={run?.messageId ?? null}
            controls={run !== undefined && sent ? <Controls run={run} busy={busy} onFinish={() => step("finish", "/visit/runs/current/finish")} onDisconnect={() => step("disconnect", "/visit/runs/current/disconnect")} /> : null}
          />
        </section>
      )}

      {sent && run !== undefined && (
        <>
          <details className="panel timeline">
            <summary><h3 id="trace-title">What the broker observed (detailed timeline)</h3></summary>
            <p className="muted small">
              Message <span className="mono" title={run.messageId ?? ""}>{run.messageId}</span> on queue <span className="mono">{run.queue}</span>
            </p>
            <ol className="steps" aria-live="polite">
              {rows(run, events, workerOf).map((row) => (
                <li key={row.key} className={`step ${row.tone}`}>
                  <time>{row.at === null ? "" : formatClock(row.at)}</time>
                  <div>
                    <strong>{row.title}</strong>
                    {row.detail !== undefined && <div className="muted small">{row.detail}</div>}
                  </div>
                  <span className="origin">{row.origin}</span>
                </li>
              ))}
              {run.state === "held" && (
                <li className="step pending"><time /><div><strong>Waiting for you</strong><div className="muted small">Finish the job, or simulate a disconnect.</div></div><span className="origin" /></li>
              )}
            </ol>
            {traceError !== undefined && <p className="note error" role="alert">Could not load the trace: {traceError}</p>}
          </details>

          {run.result !== null && (
            <section className="panel" aria-labelledby="result-title">
              <h3 id="result-title">3. Handler result</h3>
              <p className="muted small">
                Produced by {run.result.handledBy} running <code>{run.result.handler}</code>. That is the worker's own work. The queue copy is complete only once the broker's durable acknowledgement appears in the diagram and timeline above{run.acknowledged ? " (it did)" : ""}.
              </p>
              <pre className="result">{JSON.stringify(run.result, null, 2)}</pre>
            </section>
          )}
        </>
      )}

      {run !== undefined && (run.state === "failed" || run.state === "expired" || run.state === "ended") && (
        <p className="note error" role="alert">This run {run.state === "ended" ? "ended" : run.state}. {run.error ?? ""}</p>
      )}

      {run !== undefined && (
        <footer className="row between muted small">
          <span>
            {run.state === "ready" || run.state === "held" || run.state === "requeueing"
              ? `This run ends after ${run.limits.idleSeconds} s without activity (in ${Math.max(0, Math.round((run.expiresAt - now) / 1000))} s). Only this browser tab can control it.`
              : "This run is finished."}
          </span>
          <button onClick={startOver} disabled={busy !== undefined}>Start over</button>
        </footer>
      )}
    </div>
  );
}

function Controls({ run, busy, onFinish, onDisconnect }: { run: RunView; busy: string | undefined; onFinish: () => void; onDisconnect: () => void }) {
  if (run.state !== "held" && run.state !== "requeueing") return null;
  return (
    <div className="flow-controls">
      <div className="actions">
        <button className="primary" onClick={onFinish} disabled={busy !== undefined || run.state !== "held"}>{busy === "finish" ? "Finishing…" : "Finish job"}</button>
        <button className="danger" onClick={onDisconnect} disabled={busy !== undefined || run.state !== "held"}>{busy === "disconnect" ? "Disconnecting…" : "Simulate disconnect"}</button>
      </div>
      <p className="muted small">
        Worker A is <strong>paused before running the handler</strong> (a deliberate demo hold point); the broker still owes this message. Simulate disconnect closes worker A's real TCP connection, so the broker returns the message to ready and worker B claims it.
      </p>
    </div>
  );
}

interface Row {
  key: string;
  at: number | null;
  title: string;
  detail?: string;
  tone: "event" | "own" | "pending";
  origin: string;
}

/** Observed broker events, plus the worker's own handler result labelled as such, in time order. */
function rows(run: RunView, events: readonly TimelineEvent[], workerOf: (id: string | null) => "A" | "B" | undefined): Row[] {
  const out: Row[] = events.map((e) => {
    const worker = workerOf(e.deliveryId);
    const delivery = e.deliveryId === null ? "" : `delivery ${shortId(e.deliveryId)}`;
    switch (e.kind) {
      case "publish":
        return { key: `e${e.seq}`, at: e.at, tone: "event", origin: "broker", title: "Broker recorded your message on disk and confirmed it", detail: `Queue ${e.queues.join(", ")}. A worker can only receive it after this point.` };
      case "claim":
        return {
          key: `e${e.seq}`, at: e.at, tone: "event", origin: "broker",
          title: e.redelivered ? `Worker ${worker ?? "?"} claimed the same message again (attempt ${e.attempt})` : `Worker ${worker ?? "?"} claimed it (attempt ${e.attempt})`,
          detail: `${delivery}${e.redelivered ? ", a new delivery ID for the same message ID" : ""}. Connection ${e.connection}.`,
        };
      case "requeue":
        return { key: `e${e.seq}`, at: e.at, tone: "event", origin: "broker", title: `Worker ${worker ?? "?"}'s connection closed: the broker returned the message to ready`, detail: `${delivery} is dead; it can never be acknowledged.` };
      case "complete":
        return { key: `e${e.seq}`, at: e.at, tone: "event", origin: "broker", title: `Worker ${worker ?? "?"}'s acknowledgement is durable: the queue copy is complete`, detail: delivery };
      case "disconnect":
        return { key: `e${e.seq}`, at: e.at, tone: "event", origin: "broker", title: "Connection closed" };
    }
  });
  if (run.result !== null) {
    out.push({ key: "result", at: Date.parse(run.result.handledAt), tone: "own", origin: "worker", title: `${run.result.handledBy} ran ${run.result.handler} and produced a result`, detail: "The worker's own work. Not an acknowledgement." });
  }
  return out.sort((a, b) => (a.at ?? 0) - (b.at ?? 0));
}
