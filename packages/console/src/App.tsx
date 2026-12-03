import { useEffect, useMemo, useState } from "react";
import { useSnapshot, useTimeline, type ConnectionView, type QueueView, type Snapshot, type StreamStatus, type TimelineEvent, type TimelineResponse } from "./api.ts";
import { DemoPanel } from "./DemoPanel.tsx";
import { TracePage } from "./TracePage.tsx";
import { formatAge, formatBytes, formatClock, formatRate, number, shortId } from "./format.ts";

interface Selection {
  readonly queue: string | undefined;
  readonly messageId: string | undefined;
}

type View = "trace" | "operations";
const viewFromHash = (): View => (window.location.hash === "#/operations" ? "operations" : "trace");

export function App() {
  const { snapshot, status } = useSnapshot();
  const [view, setView] = useState<View>(viewFromHash);
  useEffect(() => {
    const onHash = () => setView(viewFromHash());
    window.addEventListener("hashchange", onHash);
    return () => window.removeEventListener("hashchange", onHash);
  }, []);

  return (
    <div className="app">
      <Header snapshot={snapshot} status={status} view={view} />
      <main>
        {view === "trace" ? (
          <TracePage latestSeq={snapshot?.timeline.latestSeq} />
        ) : snapshot === undefined ? (
          <Placeholder status={status} />
        ) : (
          <Operations snapshot={snapshot} />
        )}
      </main>
    </div>
  );
}

function Operations({ snapshot }: { snapshot: Snapshot }) {
  const [selection, setSelection] = useState<Selection>({ queue: undefined, messageId: undefined });
  // Keep the selection when updates arrive; only the user (or the demo) changes it.
  const select = (next: Partial<Selection>) => setSelection((current) => ({ ...current, ...next }));
  return (
    <>
      <Summary snapshot={snapshot} />
      {snapshot.broker.demoControlsUrl !== null && (
        <DemoPanel controlsUrl={snapshot.broker.demoControlsUrl} onShowMessage={(messageId) => select({ queue: "report-requests", messageId })} />
      )}
      <div className="split">
        <QueueTable snapshot={snapshot} selected={selection.queue} onSelect={(queue) => select({ queue, messageId: undefined })} />
        <Activity snapshot={snapshot} selection={selection} onSelectMessage={(messageId) => select({ messageId })} onClearMessage={() => select({ messageId: undefined })} />
      </div>
      <Connections snapshot={snapshot} />
    </>
  );
}

function Header({ snapshot, status, view }: { snapshot: Snapshot | undefined; status: StreamStatus; view: View }) {
  const mode = snapshot?.broker.mode;
  return (
    <header className="topbar">
      <h1>Broker console</h1>
      <nav className="tabs" aria-label="Views">
        <a href="#/trace" aria-current={view === "trace" ? "page" : undefined}>Trace your message</a>
        <a href="#/operations" aria-current={view === "operations" ? "page" : undefined}>Operations</a>
      </nav>
      <div className="badges">
        {mode !== undefined && (
          <span className={`badge ${mode === "durable" ? "durable" : "memory"}`} title={mode === "durable" ? "Confirmations mean the record is synced to disk." : "Everything is lost when the broker exits; responses never mean durable."}>
            {mode === "durable" ? "Durable mode" : "Memory only (not durable)"}
          </span>
        )}
        <StatusBadge status={status} snapshot={snapshot} />
      </div>
    </header>
  );
}

function StatusBadge({ status, snapshot }: { status: StreamStatus; snapshot: Snapshot | undefined }) {
  const text = { connecting: "Connecting…", live: "Live", reconnecting: "Reconnecting…", error: "Connection error" }[status.kind];
  const detail = status.kind === "reconnecting" || status.kind === "error" ? status.reason : snapshot ? `Updated ${new Date(snapshot.generatedAt).toLocaleTimeString()}` : "";
  return (
    <span className={`badge status-${status.kind}`} role="status" title={detail}>
      {text}
    </span>
  );
}

function Placeholder({ status }: { status: StreamStatus }) {
  if (status.kind === "error") return <p className="state error" role="alert">Cannot reach the broker's management API. {status.reason} Retrying every few seconds.</p>;
  if (status.kind === "reconnecting") return <p className="state" role="status">Reconnecting to the broker…</p>;
  return <p className="state" role="status">Loading broker state…</p>;
}

function Summary({ snapshot }: { snapshot: Snapshot }) {
  const { gauges, rates, totals, broker, confirmLatency } = snapshot;
  const rejected = Object.values(totals.rejected).reduce((a, b) => a + b, 0);
  const meanConfirmMs = confirmLatency !== null && confirmLatency.count > 0 ? (confirmLatency.sumSeconds / confirmLatency.count) * 1000 : null;
  return (
    <section className="summary" aria-label="Broker summary">
      <dl>
        <div><dt>Publish rate</dt><dd>{formatRate(rates.publishesPerSecond)} <small>messages/s, broker-wide</small></dd></div>
        <div><dt>Completion rate</dt><dd>{formatRate(rates.completedCopiesPerSecond)} <small>copies/s, broker-wide</small></dd></div>
        <div><dt>Ready</dt><dd>{number.format(gauges.readyCopies)} <small>copies</small></dd></div>
        <div><dt>In flight</dt><dd>{number.format(gauges.inFlightCopies)} <small>+ {gauges.completingCopies} completing</small></dd></div>
        <div><dt>Retained payload</dt><dd>{formatBytes(gauges.retainedPayloadBytes)} <small>of {formatBytes(broker.limits.maxRetainedPayloadBytes)}</small></dd></div>
        <div><dt>Rejected publishes</dt><dd>{number.format(rejected)} <small>since start</small></dd></div>
        <div><dt>Redeliveries seen</dt><dd>{number.format(totals.redeliveries)} <small>since start</small></dd></div>
        {meanConfirmMs !== null && <div><dt>Mean durable confirm</dt><dd>{meanConfirmMs.toFixed(2)} <small>ms (broker-side)</small></dd></div>}
      </dl>
      {snapshot.queues.some((q) => q.private) && (
        <p className="muted small">
          Ready and In flight are broker-wide: they include the private integration queue{snapshot.queues.filter((q) => q.private).length > 1 ? "s" : ""} <span className="mono">{snapshot.queues.filter((q) => q.private).map((q) => q.name).join(", ")}</span>, listed in the table below with the same definitions. Only counts, ages and event types of that queue are sent to this page, never its payloads or identifiers.
        </p>
      )}
      {broker.recovered !== null && (
        <p className="muted small">
          Recovered at start (generation {broker.recovered.generation}): {number.format(broker.recovered.copies)} queue copies from {number.format(broker.recovered.messages)} messages still owed. Activity below is process-local: the journal cannot say who held what before the restart.
        </p>
      )}
    </section>
  );
}

function queueStatus(q: QueueView): string {
  if (q.outstanding === 0) return "Idle";
  if (q.ready > 0 && q.workersHoldingDeliveries === 0) return "Waiting for a worker";
  if (q.workersHoldingDeliveries > 0 && q.ready > 0) return "Working, backlog";
  return "Working";
}

function oldestReadyText(q: QueueView): { text: string; title: string } {
  switch (q.oldestReady.state) {
    case "none":
      return { text: "—", title: "Nothing is ready." };
    case "known":
      return { text: formatAge(q.oldestReady.ageMs), title: "Time since the oldest ready copy became claimable in this process." };
    case "unavailable":
      return { text: "unavailable", title: "The oldest ready copy was restored from the journal, which records no timestamps." };
  }
}

function QueueTable({ snapshot, selected, onSelect }: { snapshot: Snapshot; selected: string | undefined; onSelect: (queue: string) => void }) {
  const { queues } = snapshot;
  return (
    <section className="panel queues" aria-labelledby="queues-title">
      <h2 id="queues-title">Queues</h2>
      {queues.length === 0 ? (
        <p className="state">No queues declared yet. The broker is idle until a client declares one.</p>
      ) : (
        <div className="scroll">
          <table className="grid">
            <thead>
              <tr>
                <th>Queue</th>
                <th>Status</th>
                <th className="num" title="Claimable now">Ready</th>
                <th className="num" title="Claimed and not yet acknowledged. Acknowledgements waiting to become durable are shown as completing.">In flight</th>
                <th className="num" title="Copies not yet complete: ready + in flight + completing">Outstanding</th>
                <th className="num" title="Distinct TCP connections holding at least one delivery of this queue. The protocol has no subscriptions.">Workers holding deliveries</th>
                <th className="num" title="Age of the oldest ready copy in this process">Oldest ready</th>
              </tr>
            </thead>
            <tbody>
              {queues.map((q) => {
                const age = oldestReadyText(q);
                return (
                  <tr key={q.name} className={q.name === selected ? "selected" : ""}>
                    <td>
                      <button className="link queue-name" aria-pressed={q.name === selected} onClick={() => onSelect(q.name)}>{q.name}</button>
                      {q.private === true && <small className="tag" title="A private integration queue. This page receives only its counts, ages and event types."> private</small>}
                    </td>
                    <td>{queueStatus(q)}</td>
                    <td className="num">{number.format(q.ready)}</td>
                    <td className="num">
                      {number.format(q.inFlight)}
                      {q.completing > 0 && <small title="Acknowledged by a worker; the completion is not yet durable"> +{q.completing} completing</small>}
                    </td>
                    <td className="num">{number.format(q.outstanding)}</td>
                    <td className="num">{q.workersHoldingDeliveries}</td>
                    <td className="num" title={age.title}>{age.text}</td>
                  </tr>
                );
              })}
              {selected !== undefined && !queues.some((q) => q.name === selected) && (
                <tr><td colSpan={7} className="muted">“{selected}” is no longer listed.</td></tr>
              )}
            </tbody>
          </table>
        </div>
      )}
      <p className="muted small">
        Outstanding = ready + in flight + completing: queue copies not yet complete. Copies are per queue: a message routed to two queues is two copies.
      </p>
    </section>
  );
}

function eventText(event: TimelineEvent, mode: "durable" | "memory", isPrivate = false): string {
  if (isPrivate) {
    // The broker can say a connection closed, not why: a lease expiry closes the connection, so does a crash.
    const attempt = event.attempt === null ? "" : `, attempt ${event.attempt}`;
    switch (event.kind) {
      case "publish":
        return mode === "durable" ? "Published (durably confirmed)" : "Published (in memory only)";
      case "claim":
        return event.redelivered ? `Claimed again${attempt} (redelivery)` : `Claimed${attempt}`;
      case "requeue":
        return `Returned to ready${attempt}: lease expired or its connection closed`;
      case "complete":
        return `Broker acknowledged${attempt}${mode === "durable" ? "" : " (in memory only)"}`;
      case "disconnect":
        return "Connection closed";
    }
  }
  switch (event.kind) {
    case "publish":
      return `${mode === "durable" ? "Published (confirmed)" : "Published"} to ${event.queues.join(", ")}`;
    case "claim":
      return event.redelivered ? `Claimed again, attempt ${event.attempt} (redelivery)` : `Claimed, attempt ${event.attempt}`;
    case "requeue":
      return "Returned to ready: its connection closed";
    case "complete":
      return mode === "durable" ? "Completed (acknowledgement durable)" : "Completed (acknowledged, in memory only)";
    case "disconnect":
      return "Connection closed";
  }
}

function Retention({ timeline }: { timeline: TimelineResponse["timeline"] }) {
  return (
    <p className="muted small">
      Process-local activity, kept up to {number.format(timeline.maxEvents)} events or {formatAge(timeline.maxAgeMs)}.{" "}
      {timeline.oldestRetainedAt === null ? "Nothing recorded yet." : `Oldest retained event: ${new Date(timeline.oldestRetainedAt).toLocaleTimeString()}.`}{" "}
      {timeline.discardedEvents > 0 && `${number.format(timeline.discardedEvents)} older events were discarded. `}
      Earlier history (including anything before a restart) is not available.
    </p>
  );
}

function Activity({ snapshot, selection, onSelectMessage, onClearMessage }: { snapshot: Snapshot; selection: Selection; onSelectMessage: (id: string) => void; onClearMessage: () => void }) {
  const { queue, messageId } = selection;
  const latestSeq = snapshot.timeline.latestSeq;
  const query = useMemo(() => (messageId !== undefined ? { messageId, limit: 200 } : queue !== undefined ? { queue, limit: 60 } : undefined), [messageId, queue]);
  const { data, error } = useTimeline(query, latestSeq);
  const mode = snapshot.broker.mode;
  const privateNames = new Set(snapshot.queues.filter((q) => q.private).map((q) => q.name));
  const selectedPrivate = queue !== undefined && privateNames.has(queue);

  if (queue === undefined && messageId === undefined) {
    return (
      <section className="panel activity">
        <h2>Recent activity</h2>
        <p className="state">Select a queue to see what happened in it recently, then select a message to follow its attempts.</p>
      </section>
    );
  }

  // Discard results that belong to a previous selection until the new one arrives.
  const events = data?.events ?? [];
  return (
    <section className="panel activity" aria-labelledby="activity-title" aria-live="polite">
      {messageId !== undefined ? (
        <>
          <h2 id="activity-title">Message <span className="mono" title={messageId}>{shortId(messageId)}</span></h2>
          <p><button className="link" onClick={onClearMessage}>← Back to {queue ?? "queues"}</button></p>
          <MessageTrace events={events} mode={mode} />
        </>
      ) : (
        <>
          <h2 id="activity-title">Recent activity in {queue}</h2>
          <ol className="timeline">
            {[...events].reverse().map((event) => (
              <li key={event.seq}>
                <time>{formatClock(event.at)}</time>
                <span className={`kind kind-${event.kind}`}>{eventText(event, mode, event.queues.some((n) => privateNames.has(n)))}</span>
                {event.messageId !== null && <button className="link mono" title={event.messageId} onClick={() => onSelectMessage(event.messageId!)}>{shortId(event.messageId)}</button>}
                {event.connection !== null && <span className="muted">{event.connection}</span>}
              </li>
            ))}
          </ol>
          {data !== undefined && events.length === 0 && <p className="state">No activity in this queue since this process started.</p>}
          {selectedPrivate && (
            <p className="muted small">
              This is a private integration queue: only the time, event type and attempt number are shown, never payloads or identifiers. “Broker acknowledged” means the broker durably recorded the queue copy as complete. It does not say whether the job's work, such as generating a report, succeeded.
            </p>
          )}
        </>
      )}
      {data === undefined && error === undefined && <p className="muted">Loading…</p>}
      {error !== undefined && <p className="note error" role="alert">Could not load activity: {error}</p>}
      {data !== undefined && <Retention timeline={data.timeline} />}
    </section>
  );
}

function MessageTrace({ events, mode }: { events: readonly TimelineEvent[]; mode: "durable" | "memory" }) {
  if (events.length === 0) return <p className="state">No recorded events for this message. It may predate this process or have aged out of the retained window.</p>;
  return (
    <div className="scroll">
      <table className="grid compact">
        <thead>
          <tr><th>Time</th><th>What happened</th><th>Queue</th><th>Attempt</th><th>Delivery</th><th>Connection</th></tr>
        </thead>
        <tbody>
          {events.map((event) => (
            <tr key={event.seq}>
              <td className="mono">{formatClock(event.at)}</td>
              <td><span className={`kind kind-${event.kind}`}>{eventText(event, mode)}</span></td>
              <td>{event.queues.join(", ")}</td>
              <td className="num">{event.attempt ?? "—"}</td>
              <td className="mono" title={event.deliveryId ?? ""}>{event.deliveryId === null ? "—" : shortId(event.deliveryId)}</td>
              <td>{event.connection ?? "—"}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Connections({ snapshot }: { snapshot: Snapshot }) {
  const { connections } = snapshot;
  const disconnects = useTimeline({ kind: "disconnect", limit: 5 }, snapshot.timeline.latestSeq);
  return (
    <section className="panel" aria-labelledby="conn-title">
      <h2 id="conn-title">Connections</h2>
      {connections.length === 0 ? (
        <p className="state">No clients connected.</p>
      ) : (
        <div className="scroll">
          <table className="grid compact">
            <thead>
              <tr>
                <th>Connection</th><th>Peer</th><th className="num">Holding</th><th className="num" title="Age of the oldest delivery this connection holds">Oldest held</th><th className="num">Claims</th><th className="num">Last claim</th><th className="num">Connected</th>
              </tr>
            </thead>
            <tbody>
              {connections.map((c: ConnectionView) => (
                <tr key={c.id}>
                  <td>{c.id}</td>
                  <td className="mono">{c.peer}</td>
                  <td className="num">{c.held}{c.completing > 0 && <small> ({c.completing} completing)</small>}</td>
                  <td className="num">{formatAge(c.oldestHeldMs)}</td>
                  <td className="num">{number.format(c.claims)}</td>
                  <td className="num">{c.lastClaimAgoMs === null ? "never" : `${formatAge(c.lastClaimAgoMs)} ago`}</td>
                  <td className="num">{formatAge(c.connectedMs)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {disconnects.data !== undefined && disconnects.data.events.length > 0 && (
        <p className="muted small">
          Recent disconnects: {[...disconnects.data.events].reverse().map((e) => `${e.connection} at ${formatClock(e.at)}`).join("; ")}.
        </p>
      )}
      <p className="muted small">A connection that holds a delivery for a long time is slow or stuck; one that vanished shows up under disconnects, and its deliveries return to ready. Connections are not subscriptions: the protocol is pull-based and does not distinguish workers from producers.</p>
    </section>
  );
}
