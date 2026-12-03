// Controls for the local demo only. They talk to the demo launcher (another loopback port, advertised by the
// broker as demoControlsUrl) and can only affect the two worker processes and the sample jobs that launcher
// created. The broker's management API itself stays read-only; this panel does not render without that URL.
import { useCallback, useEffect, useState } from "react";
import { shortId } from "./format.ts";

interface DemoWorker {
  id: string;
  state: "starting" | "running" | "holding" | "stopped";
  pid: number | null;
  holding: { jobId: string; messageId: string; deliveryId: string } | null;
  current: { jobId: string } | null;
  acknowledged: number;
}
interface DemoState {
  workers: DemoWorker[];
  jobsPublished: number;
  jobsLimit: number;
  scenarioRuns: number;
  scenarioLimit: number;
  busy: boolean;
  lastScenario: { jobId: string; messageId: string; firstDeliveryId: string; secondDeliveryId: string; acknowledgeResult: string } | null;
}

export function DemoPanel(props: { controlsUrl: string; onShowMessage: (messageId: string) => void }) {
  const { controlsUrl, onShowMessage } = props;
  const [state, setState] = useState<DemoState>();
  const [pending, setPending] = useState<string>();
  const [note, setNote] = useState<{ tone: "ok" | "error"; text: string }>();

  const refresh = useCallback(async () => {
    try {
      const response = await fetch(`${controlsUrl}/demo/state`);
      if (response.ok) setState((await response.json()) as DemoState);
    } catch {
      /* the launcher is gone; the panel keeps its last state and the controls fail visibly when used */
    }
  }, [controlsUrl]);

  useEffect(() => {
    void refresh();
    const timer = window.setInterval(() => void refresh(), 1000);
    return () => window.clearInterval(timer);
  }, [refresh]);

  const act = async (label: string, path: string, body: object = {}) => {
    setPending(label);
    setNote(undefined);
    try {
      const response = await fetch(`${controlsUrl}${path}`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
      const result = (await response.json()) as Record<string, any>;
      if (!response.ok) throw new Error(result["error"] ?? `HTTP ${response.status}`);
      if (path === "/demo/scenario") {
        setNote({
          tone: "ok",
          text: `Done: ${result["jobId"]} was held by worker-1, which was then stopped. worker-2 claimed the same message again with a new delivery ID and the broker answered ${result["acknowledgeResult"]}.`,
        });
        onShowMessage(result["messageId"]);
      } else setNote({ tone: "ok", text: `${label}: done.` });
    } catch (err) {
      setNote({ tone: "error", text: `${label} failed: ${err instanceof Error ? err.message : String(err)}` });
    } finally {
      setPending(undefined);
      void refresh();
    }
  };

  if (state === undefined) return <section className="panel"><h2>Demo controls</h2><p className="muted">Connecting to the demo launcher…</p></section>;
  const disabled = pending !== undefined || state.busy;

  return (
    <section className="panel" aria-labelledby="demo-title">
      <h2 id="demo-title">Demo controls <span className="tag">local demo only</span></h2>
      <p className="muted">
        These act only on the two demo workers and the sample jobs this demo started ({state.jobsPublished}/{state.jobsLimit} jobs, {state.scenarioRuns}/{state.scenarioLimit} scenario runs used).
      </p>
      <div className="actions">
        <button disabled={disabled} onClick={() => act("Enqueue 5 sample jobs", "/demo/enqueue", { count: 5 })}>Enqueue 5 sample jobs</button>
        <button className="primary" disabled={disabled} onClick={() => act("Run failure scenario", "/demo/scenario")}>
          {pending === "Run failure scenario" ? "Running…" : "Run failure scenario"}
        </button>
      </div>
      <p className="muted small">
        Failure scenario: worker-1 claims a job and is made to hold it; worker-1 is then stopped while it holds the delivery; the broker sees the connection close and returns the job to ready; worker-2 claims the same message with a fresh delivery ID and completes it.
      </p>
      <table className="grid compact">
        <thead>
          <tr><th>Worker</th><th>State</th><th>Holding</th><th className="num">Completed</th><th>Controls</th></tr>
        </thead>
        <tbody>
          {state.workers.map((w) => (
            <tr key={w.id}>
              <td>{w.id}</td>
              <td>{w.state === "holding" ? "Holding (demo hold point)" : w.state === "running" ? (w.current ? "Working" : "Idle") : w.state === "stopped" ? "Stopped" : "Starting"}</td>
              <td className="mono">{w.holding ? `${w.holding.jobId} · delivery ${shortId(w.holding.deliveryId)}` : "—"}</td>
              <td className="num">{w.acknowledged}</td>
              <td className="row-actions">
                <button disabled={disabled || w.state === "stopped"} onClick={() => act(`Hold ${w.id}'s next job`, "/demo/hold", { worker: w.id })}>Hold next job</button>
                <button disabled={disabled || w.state !== "holding"} onClick={() => act(`Release ${w.id}`, "/demo/release", { worker: w.id })}>Release</button>
                <button className={w.state === "holding" ? "danger" : ""} disabled={disabled || w.state === "stopped"} onClick={() => act(`Stop ${w.id}`, "/demo/stop", { worker: w.id })}>Stop</button>
                <button disabled={disabled || w.state !== "stopped"} onClick={() => act(`Restart ${w.id}`, "/demo/restart", { worker: w.id })}>Restart</button>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      <div role="status" aria-live="polite">
        {note && <p className={note.tone === "ok" ? "note ok" : "note error"}>{note.text}</p>}
        {state.lastScenario && (
          <p className="muted small">
            Last scenario: message <button className="link mono" onClick={() => onShowMessage(state.lastScenario!.messageId)}>{shortId(state.lastScenario.messageId)}</button> — first delivery {shortId(state.lastScenario.firstDeliveryId)}, then {shortId(state.lastScenario.secondDeliveryId)}.
          </p>
        )}
      </div>
    </section>
  );
}
