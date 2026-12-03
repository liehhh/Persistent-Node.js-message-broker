// Live message-flow diagram for the Trace page. Nodes are React-rendered HTML placed over a simple SVG layer
// that draws the connectors. What it shows comes only from `flowState.ts` (observed broker events, plus the
// worker's own result/ACK, labelled as such). The stage cursor below only paces how those already-observed
// states are shown; it never decides what is true, and the action buttons depend on the real run state.
import { useEffect, useRef, useState, type ReactNode } from "react";
import type { TimelineEvent } from "./api.ts";
import { shortId } from "./format.ts";
import { buildStages, visualAt, type Edge, type EdgeState, type Place, type RunFacts, type Visual } from "./flowState.ts";

const STAGE_MS = 550;

type NodeId = "producer" | "broker" | "queue" | "workerA" | "workerB";
interface Point { readonly x: number; readonly y: number }
interface Layout {
  readonly w: number;
  readonly h: number;
  readonly nodeW: number;
  readonly nodeH: number;
  readonly nodes: Readonly<Record<NodeId, Point>>; // centres
  readonly edges: Readonly<Record<Edge, string>>;
  /** Where the ACK badge sits while it is travelling to the broker, and where it lands. */
  readonly ackMid: Readonly<Record<"A" | "B", Point>>;
  readonly ackEnd: Readonly<Record<"A" | "B", Point>>;
  readonly ackStart: Readonly<Record<"A" | "B", Point>>;
}

const DESKTOP: Layout = {
  w: 920, h: 360, nodeW: 150, nodeH: 100,
  nodes: { producer: { x: 85, y: 180 }, broker: { x: 300, y: 180 }, queue: { x: 515, y: 180 }, workerA: { x: 820, y: 80 }, workerB: { x: 820, y: 280 } },
  edges: {
    "producer-broker": "M160 180 L222 180",
    "broker-queue": "M375 180 L437 180",
    "queue-workerA": "M590 180 C 670 180, 670 80, 742 80",
    "queue-workerB": "M590 180 C 670 180, 670 280, 742 280",
    "ack-workerA": "M745 54 C 640 10, 330 20, 300 127",
    "ack-workerB": "M745 306 C 640 350, 330 340, 300 233",
  },
  ackStart: { A: { x: 745, y: 54 }, B: { x: 745, y: 306 } },
  ackMid: { A: { x: 494, y: 35 }, B: { x: 494, y: 325 } },
  ackEnd: { A: { x: 300, y: 130 }, B: { x: 300, y: 230 } },
};

const MOBILE: Layout = {
  w: 340, h: 500, nodeW: 156, nodeH: 88,
  nodes: { producer: { x: 170, y: 46 }, broker: { x: 170, y: 154 }, queue: { x: 170, y: 262 }, workerA: { x: 85, y: 440 }, workerB: { x: 255, y: 440 } },
  edges: {
    "producer-broker": "M170 90 L170 108",
    "broker-queue": "M170 198 L170 216",
    "queue-workerA": "M140 306 C 140 350, 85 350, 85 394",
    "queue-workerB": "M200 306 C 200 350, 255 350, 255 394",
    "ack-workerA": "M30 396 C 0 330, 10 170, 92 154",
    "ack-workerB": "M310 396 C 340 330, 330 170, 248 154",
  },
  ackStart: { A: { x: 30, y: 396 }, B: { x: 310, y: 396 } },
  ackMid: { A: { x: 19, y: 256 }, B: { x: 321, y: 256 } },
  ackEnd: { A: { x: 92, y: 154 }, B: { x: 248, y: 154 } },
};

function useNarrow(): boolean {
  const query = "(max-width: 700px)";
  const [narrow, setNarrow] = useState(() => window.matchMedia(query).matches);
  useEffect(() => {
    const list = window.matchMedia(query);
    const on = () => setNarrow(list.matches);
    list.addEventListener("change", on);
    return () => list.removeEventListener("change", on);
  }, []);
  return narrow;
}

function useReducedMotion(): boolean {
  const query = "(prefers-reduced-motion: reduce)";
  const [reduced, setReduced] = useState(() => window.matchMedia(query).matches);
  useEffect(() => {
    const list = window.matchMedia(query);
    const on = () => setReduced(list.matches);
    list.addEventListener("change", on);
    return () => list.removeEventListener("change", on);
  }, []);
  return reduced;
}

/**
 * How many stages are currently shown. A page that opens on an existing run shows its current state at once;
 * stages that arrive later (even several in one update) are shown one by one, in order. Returning to the tab or
 * under reduced motion the cursor jumps to the latest state.
 */
function useStageCursor(total: number, runKey: string | null): number {
  const reduced = useReducedMotion();
  const [count, setCount] = useState(total);
  const lastKey = useRef(runKey);

  useEffect(() => {
    if (lastKey.current !== null && runKey !== lastKey.current) setCount(0); // a different message: start from its beginning
    lastKey.current = runKey ?? lastKey.current;
  }, [runKey]);

  useEffect(() => {
    if (count > total) {
      setCount(total);
      return;
    }
    if (count === total) return;
    if (reduced) {
      setCount(total);
      return;
    }
    const timer = window.setTimeout(() => setCount((c) => Math.min(c + 1, total)), STAGE_MS);
    return () => window.clearTimeout(timer);
  }, [count, total, reduced]);

  useEffect(() => {
    const catchUp = () => {
      if (document.visibilityState === "visible") setCount(total);
    };
    document.addEventListener("visibilitychange", catchUp);
    window.addEventListener("online", catchUp);
    return () => {
      document.removeEventListener("visibilitychange", catchUp);
      window.removeEventListener("online", catchUp);
    };
  }, [total]);

  return Math.min(count, total);
}

const pct = (value: number, of: number) => `${(value / of) * 100}%`;
const placeNode = (place: Place): NodeId => (place === "producer" ? "producer" : place);

const MARKER: Record<EdgeState, string> = { idle: "idle", traveled: "traveled", active: "active", lost: "lost" };

interface Props {
  readonly facts: RunFacts;
  readonly events: readonly TimelineEvent[];
  readonly messageId: string | null;
  readonly runKey: string | null;
  readonly controls: ReactNode;
}

export function FlowDiagram({ facts, events, messageId, runKey, controls }: Props) {
  const narrow = useNarrow();
  const layout = narrow ? MOBILE : DESKTOP;
  const stages = buildStages(facts, events);
  const shown = useStageCursor(stages.length, runKey);
  const v = visualAt(stages, shown);

  const nodeText = (id: NodeId): { label: string; detail: string; status: string } => {
    switch (id) {
      case "producer": return { label: "Producer", detail: "this page", status: v.status.producer };
      case "broker": return { label: "Broker", detail: "durable journal", status: v.status.broker };
      case "queue": return { label: "Queue", detail: facts.queue, status: v.status.queue };
      case "workerA": return { label: "Worker A", detail: v.deliveryIds.A === null ? "demo.echo" : `delivery ${shortId(v.deliveryIds.A)}`, status: v.status.workerA };
      case "workerB": return { label: "Worker B", detail: v.deliveryIds.B === null ? "demo.echo" : `delivery ${shortId(v.deliveryIds.B)}`, status: v.status.workerB };
    }
  };
  const order: NodeId[] = ["producer", "broker", "queue", "workerA", "workerB"];

  const tokenAt = (place: Place): Point => {
    const c = layout.nodes[placeNode(place)];
    return { x: c.x, y: c.y + layout.nodeH / 2 };
  };
  const token = v.token === null ? null : tokenAt(v.token);
  const ackPoint: Point | null =
    v.ack.worker === null || v.ack.at === "none" ? null : v.ack.at === "traveling" ? layout.ackMid[v.ack.worker] : layout.ackEnd[v.ack.worker];

  return (
    <div className="flow" role="group" aria-label="Message flow diagram">
      <div className={`flow-canvas ${narrow ? "narrow" : "wide"}`} style={{ aspectRatio: `${layout.w} / ${layout.h}` }}>
        <svg className="flow-wires" viewBox={`0 0 ${layout.w} ${layout.h}`} aria-hidden="true" preserveAspectRatio="none">
          <defs>
            {(["idle", "traveled", "active", "lost", "ack"] as const).map((name) => (
              <marker key={name} id={`arrow-${name}`} viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse" markerUnits="userSpaceOnUse">
                <path d="M0 1 L10 5 L0 9 z" className={`marker ${name}`} />
              </marker>
            ))}
          </defs>
          {(Object.keys(layout.edges) as Edge[]).map((edge) => {
            const state = v.edges[edge];
            const isAck = edge.startsWith("ack");
            return <path key={edge} d={layout.edges[edge]} className={`wire ${state} ${isAck ? "ack" : ""}`} markerEnd={`url(#arrow-${isAck && state !== "idle" && state !== "lost" ? "ack" : MARKER[state]})`} />;
          })}
        </svg>

        {order.map((id) => {
          const c = layout.nodes[id];
          const text = nodeText(id);
          const tone = v.active === id ? "active" : "";
          const done = v.complete && ((id === "broker") || (id === "queue") || (id === "workerA" && v.ack.worker === "A") || (id === "workerB" && v.ack.worker === "B"));
          const lost = text.status === "Disconnected";
          return (
            <div
              key={id}
              className={`flow-node ${id.startsWith("worker") ? "worker" : id} ${tone} ${done ? "done" : ""} ${lost ? "lost" : ""}`}
              style={{ left: pct(c.x, layout.w), top: pct(c.y, layout.h), width: pct(layout.nodeW, layout.w), height: pct(layout.nodeH, layout.h) }}
            >
              <span className="flow-label">{text.label}</span>
              <span className="flow-detail mono" title={text.detail}>{text.detail}</span>
              <span className="flow-status">{text.status}</span>
            </div>
          );
        })}

        {ackPoint !== null && (
          <div
            className={`flow-ack ${v.ack.at === "broker" ? "recorded" : ""}`}
            style={{ left: pct(ackPoint.x, layout.w), top: pct(ackPoint.y, layout.h) }}
            title={v.ack.at === "broker" ? "The broker recorded this ACK durably" : "ACK sent by the worker; not yet confirmed by the broker"}
          >
            {v.ack.at === "broker" ? "ACK ✓" : "ACK"}
          </div>
        )}

        {token !== null && (
          <div className={`flow-token ${v.complete ? "done" : ""}`} style={{ left: pct(token.x, layout.w), top: pct(token.y, layout.h) }} title={messageId ?? "message"}>
            <span aria-hidden="true">✉</span> {messageId === null ? "message" : shortId(messageId)}
          </div>
        )}
      </div>

      <p className="flow-caption" aria-live="polite">{v.caption}</p>
      {controls}
      <ul className="flow-legend muted small" aria-label="Legend">
        <li><span className="swatch token" /> the message (same ID on every attempt)</li>
        <li><span className="swatch ack" /> ACK: the worker's reply, complete only when the broker records it</li>
      </ul>
    </div>
  );
}

export type { Visual };
