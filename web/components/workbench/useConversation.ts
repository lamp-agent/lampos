import { useEffect, useRef, useState } from "react";
import { api, errorMessage, request, type Session, type HistoryEvent, type QueuedTurn, type Run, type StreamEvent } from "../../lib/gateway";
import { readStream } from "../../lib/stream";
import { applyView, type Transcript } from "../../lib/view";
import { canvasID,type CanvasLink } from "../../lib/canvas";

export type Activity = { id: string; label: string; computer: boolean; runID?: string };
export function useConversation(id: string, onChange: () => void, revision: number | undefined, onSession: (s: Session) => void) {
  const [events, setEvents] = useState<HistoryEvent[]>([]);
  const [turns, setTurns] = useState<Transcript>(new Map());
  const [queue, setQueue] = useState<QueuedTurn[]>([]);
  const [runs, setRuns] = useState<Run[]>([]);
  const [canvases,setCanvases]=useState<Map<string,CanvasLink>>(new Map());
  const [recovery, setRecovery] = useState<{ run: string; epoch: number } | null>(null);
  const [connection, setConnection] = useState("Connecting");
  const [error, setError] = useState("");
  const reload = useRef<() => void>(() => {});
  const sessionChanged = useRef(onSession);
  useEffect(() => { sessionChanged.current = onSession; }, [onSession]);
  useEffect(() => {
    const abort = new AbortController();
    const { signal } = abort;
    const path = "/sessions/" + encodeURIComponent(id);
    let cursor = 0, historySeq = 0, syncing = false, again = false, superseded = false;
    let backoff = 500;
    let retry: ReturnType<typeof setTimeout>;
    let syncTimer: ReturnType<typeof setTimeout>;
    function scheduleSync(delay = 150) {
      clearTimeout(syncTimer);
      syncTimer = setTimeout(sync, delay);
    }
    function sync() {
      again = true;
      if (syncing || signal.aborted || superseded) return;
      syncing = true;
      void (async () => {
        while (again && !signal.aborted) {
          again = false;
          for (;;) {
            const response = await request(path + "/events?after_seq=" + historySeq + "&limit=200", { signal });
            const wireRevision = response.headers.get("X-Lineage-Revision");
            if (wireRevision !== null && revision != null && wireRevision !== String(revision)) {
              await response.body?.cancel();
              if (signal.aborted) return;
              superseded = true; setEvents([]); setTurns(new Map()); setCanvases(new Map()); setRuns([]); setQueue([]);
              const fresh = await api<Session>(path, {signal});
              if (fresh.id !== id || fresh.lineage_revision === revision) throw new Error("Timeline changed. Refreshing session.");
              if (!signal.aborted) sessionChanged.current(fresh);
              return;
            }
            const page = await response.json() as HistoryEvent[];
            if (signal.aborted) return;
            if (page.some(e => e.session_id !== id)) throw new Error("Unexpected session in conversation history.");
            if (page.length) {
              const latest = page[page.length - 1].seq_no;
              if (latest <= historySeq) throw new Error("Invalid conversation history cursor.");
              historySeq = latest; setEvents(previous => [...previous, ...page]);
            }
            if (page.length < 200) break;
          }
          const [recent, approvals, questions, pending] = await Promise.all([
            api<Run[]>(path + "/runs?limit=200", { signal }),
            api<Run[]>(path + "/runs?status=WAITING_APPROVAL&limit=1", { signal }),
            api<Run[]>(path + "/runs?status=WAITING_USER_INPUT&limit=1", { signal }),
            api<QueuedTurn[]>(path + "/queue", { signal }),
          ]);
          if (signal.aborted) return;
          const resolved = new Map([...recent, ...approvals, ...questions].map(r => [r.id, r]));
          if ([...resolved.values(), ...pending].some(item => item.session_id !== id)) throw new Error("Unexpected session in conversation data.");
          setRuns([...resolved.values()]); setQueue(pending);
        }
      })().catch(e => {
        if (!signal.aborted) { setError(errorMessage(e)); scheduleSync(5000); }
      }).finally(() => { syncing = false; });
    }
    function lifecycle(e: StreamEvent) {
      if (e.type === "ui.run.resuming" && typeof e.data.lease_epoch === "number") {
        setRecovery({ run: e.run_id, epoch: e.data.lease_epoch });
      }
      if (e.type.startsWith("ui.run.") || e.type.startsWith("ui.session.") || e.type.startsWith("ui.interaction.") ||
          e.type === "ui.steer.applied" || e.type === "ui.queue.updated") scheduleSync();
      if (e.type === "ui.tool.completed" && e.data.tool_name === "spawn_subagent") onChange();
    }
    function observeCanvas(e:StreamEvent) {
      if(!["ui.canvas.created","ui.canvas.patched","ui.canvas.user_updated"].includes(e.type))return;
      const {canvas_id:id,current_revision:revision,title}=e.data;
      if(!id || !canvasID.test(id) || typeof revision!=="number" || !Number.isSafeInteger(revision) || revision<1)return;
      setCanvases(previous=>(previous.get(id)?.revision||0)>=revision ? previous : new Map(previous).set(id,{id,revision,title:typeof title==="string"?title:"Canvas"}));
    }
    function accept(e: StreamEvent) {
      if (signal.aborted || superseded || e.seq_no <= cursor) return;
      if (e.session_id !== id || e.seq_no !== cursor + 1) throw new Error("Conversation event gap.");
      cursor = e.seq_no;
      observeCanvas(e);
      setTurns(previous => applyView(previous, e));
      lifecycle(e);
    }
    async function connect() {
      if (signal.aborted) return;
      try {
        for (;;) {
          const page = await api<{ after_seq: number; cursor: number; events: StreamEvent[]; more: boolean }>(path + "/snapshot?after_seq=" + cursor + "&limit=200", { signal });
          if (signal.aborted || superseded) return;
          // A compacted delta has the final sequence of the range it covers.
          let last = cursor;
          if (page.after_seq !== cursor) throw new Error("Unexpected view snapshot.");
          for (const e of page.events) {
            if (e.session_id !== id || !Number.isSafeInteger(e.seq_no) || e.seq_no <= last) throw new Error("Invalid view snapshot range.");
            last = e.seq_no;
          }
          if (page.cursor !== last || page.more && cursor === last) throw new Error("Invalid view snapshot cursor.");
          if (page.events.length) {
            page.events.forEach(observeCanvas);
            setTurns(previous => page.events.reduce(applyView, previous));
            // Durable run, queue and history are refreshed once at the end of replay.
            for (const e of page.events) if (e.type === "ui.run.resuming" && typeof e.data.lease_epoch === "number")
              setRecovery({ run: e.run_id, epoch: e.data.lease_epoch });
          }
          cursor = last;
          if (!page.more) break;
        }
        scheduleSync(0);
        await readStream(id, cursor, signal, accept, () => { backoff = 500; setConnection("Live"); setError(""); });
      } catch (e) { if (!signal.aborted) setError(errorMessage(e)); }
      if (!signal.aborted) {
        setConnection("Reconnecting");
        retry = setTimeout(() => void connect(), backoff);
        backoff = Math.min(8000, backoff * 2);
      }
    }
    reload.current = sync;
    void connect();
    return () => { abort.abort(); clearTimeout(syncTimer); clearTimeout(retry); };
  }, [id, onChange, revision]);
  const activity: Activity[] = [];
  for (const turn of turns.values()) for (const step of turn.steps) for (const block of step.blocks) {
    if (block.type === "tool") activity.push({ id: turn.id + "/" + block.id, runID: turn.id, label: block.name.replace(/[_.]/g, " ") + " · " + block.status.toLowerCase(), computer: /computer|terminal|browser|sandbox|desktop/i.test(block.name) });
  }
  return { events, turns, queue, activity, runs, canvases, recovery, connection, error, refresh: () => reload.current() };
}
