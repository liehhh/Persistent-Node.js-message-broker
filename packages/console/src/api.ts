// Data access for the console: one SSE stream of snapshots (the same model /metrics reads) and on-demand
// timeline fetches. Everything shown comes from these; nothing is guessed on the client.
import { useEffect, useRef, useState } from "react";
import type { Snapshot, TimelineResponse } from "@broker/broker/model";

export type { Snapshot, TimelineResponse, TimelineEvent, QueueView, ConnectionView } from "@broker/broker/model";

export type StreamStatus =
  | { readonly kind: "connecting" }
  | { readonly kind: "live" }
  | { readonly kind: "reconnecting"; readonly reason: string }
  | { readonly kind: "error"; readonly reason: string };

/** The snapshot stream is silent for longer than this (the server sends at least one every 5 s): treat it as stale. */
const STALE_AFTER_MS = 12_000;
const RETRY_AFTER_MS = 3_000;

export function useSnapshot(): { snapshot: Snapshot | undefined; status: StreamStatus } {
  const [snapshot, setSnapshot] = useState<Snapshot>();
  const [status, setStatus] = useState<StreamStatus>({ kind: "connecting" });

  useEffect(() => {
    let source: EventSource | undefined;
    let retry: number | undefined;
    let lastMessage = 0;
    let closed = false;

    const open = () => {
      source = new EventSource("/api/events");
      source.addEventListener("snapshot", (event) => {
        lastMessage = Date.now();
        setSnapshot(JSON.parse((event as MessageEvent<string>).data) as Snapshot);
        setStatus({ kind: "live" });
      });
      source.onerror = () => {
        if (closed || source === undefined) return;
        if (source.readyState === EventSource.CLOSED) {
          // The browser gave up (for example the server refused the stream). Try again ourselves.
          setStatus({ kind: "error", reason: "The live feed was refused or closed by the broker." });
          source = undefined;
          retry = window.setTimeout(open, RETRY_AFTER_MS);
        } else {
          // The browser is reconnecting on its own. The server sends a fresh snapshot first when it does.
          setStatus({ kind: "reconnecting", reason: "Connection to the broker's management API was lost." });
        }
      };
    };
    open();

    const watchdog = window.setInterval(() => {
      if (lastMessage !== 0 && Date.now() - lastMessage > STALE_AFTER_MS) {
        setStatus((current) => (current.kind === "live" ? { kind: "reconnecting", reason: "No update received recently." } : current));
      }
    }, 3_000);

    return () => {
      closed = true;
      source?.close();
      window.clearTimeout(retry);
      window.clearInterval(watchdog);
    };
  }, []);

  return { snapshot, status };
}

export interface TimelineQuery {
  readonly queue?: string;
  readonly messageId?: string;
  readonly kind?: string;
  readonly limit?: number;
}

/** Fetches the timeline when the query changes or the broker reports newer events (`latestSeq`). Keeps the previous result meanwhile. */
export function useTimeline(query: TimelineQuery | undefined, latestSeq: number | undefined, refresh = 0): { data: TimelineResponse | undefined; error: string | undefined } {
  const [data, setData] = useState<TimelineResponse>();
  const [error, setError] = useState<string>();
  const request = useRef(0);
  const key = query === undefined ? undefined : JSON.stringify(query);

  useEffect(() => {
    if (query === undefined) {
      setData(undefined);
      return;
    }
    const mine = ++request.current;
    const params = new URLSearchParams();
    for (const [name, value] of Object.entries(query)) if (value !== undefined) params.set(name, String(value));
    fetch(`/api/timeline?${params}`)
      .then((response) => (response.ok ? (response.json() as Promise<TimelineResponse>) : Promise.reject(new Error(`HTTP ${response.status}`))))
      .then((result) => {
        if (mine !== request.current) return; // a newer request owns the screen
        setData(result);
        setError(undefined);
      })
      .catch((err: unknown) => {
        if (mine === request.current) setError(err instanceof Error ? err.message : String(err));
      });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key, latestSeq, refresh]);

  return { data, error };
}
