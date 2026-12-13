import { useEffect, useRef, useState } from "react";
import { api, errorMessage, GatewayError, type Session, type QueuedTurn, type Run, type StreamEvent } from "../../lib/gateway";
import { MessageReader, TimelineChanged, type ConversationEvent } from "../../lib/im";
import { readStream } from "../../lib/stream";
import { applyView, type Transcript } from "../../lib/view";
import { canvasID,type CanvasLink } from "../../lib/canvas";

export type { Activity } from "../../lib/im";
export function useConversation(id: string, onChange: () => void, revision: number | undefined, onSession: (s: Session) => void, head?: number) {
  const [events, setEvents] = useState<ConversationEvent[]>([]);
  const [turns, setTurns] = useState<Transcript>(new Map());
  const [queue, setQueue] = useState<QueuedTurn[]>([]);
  const [runs, setRuns] = useState<Run[]>([]);
  const [canvases,setCanvases]=useState<Map<string,CanvasLink>>(new Map());
  const [recovery, setRecovery] = useState<{ run: string; epoch: number } | null>(null);
  const [connection, setConnection] = useState("Connecting");
  const [syncError, setSyncError] = useState("");
  const [streamError, setStreamError] = useState("");
  const [blocked, setBlocked] = useState(false);
  const [attempt, setAttempt] = useState(0);
  const reload = useRef<() => void>(() => {});
  const sessionChanged = useRef(onSession);
  const changed = useRef(onChange);
  useEffect(() => { sessionChanged.current = onSession; changed.current = onChange; }, [onSession, onChange]);
  // A call or another client can advance the canonical head without a
  // matching run lifecycle event. The head is a wake-up, never an IM cursor.
  useEffect(() => { reload.current(); }, [head]);
  useEffect(() => {
    const abort = new AbortController();
    const handoff = new AbortController();
    const { signal } = abort;
    const path = "/sessions/" + encodeURIComponent(id);
    const history = new MessageReader(id, revision);
    let cursor = 0, syncing = false, again = false, streaming = false;
    let view: Transcript = new Map();
    setConnection("Connecting"); setSyncError(""); setStreamError("");
    let backoff = 500;
    let retry: ReturnType<typeof setTimeout>;
    let syncTimer: ReturnType<typeof setTimeout>;
    function stop() {
      abort.abort();
      clearTimeout(syncTimer); clearTimeout(retry);
    }
    function closeIfUnavailable(error: unknown) {
      if (signal.aborted) return true;
      if (!(error instanceof TimelineChanged) &&
          !(error instanceof GatewayError && [401, 403, 404].includes(error.status))) return false;
      stop();
      setBlocked(true); setConnection("Offline");
      setEvents([]); setTurns(new Map()); setCanvases(new Map()); setRuns([]); setQueue([]); setRecovery(null);
      if (error instanceof TimelineChanged) {
        setSyncError("The timeline changed. Loading the current conversation…");
        void api<Session>(path, { signal: handoff.signal }).then(fresh => {
          if (handoff.signal.aborted) return;
          if (fresh.id !== id || fresh.lineage_revision === revision) throw new Error("Could not load the current timeline.");
          sessionChanged.current(fresh);
        }).catch(e => { if (!handoff.signal.aborted) setSyncError(errorMessage(e)); });
      } else setSyncError("This conversation is no longer available to this account.");
      return true;
    }
    function scheduleSync(delay = 150) {
      if (signal.aborted) return;
      clearTimeout(syncTimer);
      syncTimer = setTimeout(sync, delay);
    }
    function sync() {
      again = true;
      if (syncing || signal.aborted) return;
      syncing = true;
      void (async () => {
        while (again && !signal.aborted) {
          again = false;
          for (;;) {
            const page = await history.next(signal);
            if (signal.aborted) return;
            if (page.replace || page.rows.length) setEvents(previous => page.replace ? page.rows : [...previous, ...page.rows]);
            if (!page.more) break;
          }
          // Published messages remain readable even if the rich view
          // snapshot is rebuilding. Start that stream only after authorization.
          if (!streaming) { streaming = true; setBlocked(false); void connect(); }
          const [recent, approvals, questions, pending] = await Promise.all([
            api<Run[]>(path + "/runs?limit=200", { signal }),
            api<Run[]>(path + "/runs?status=WAITING_APPROVAL&limit=1", { signal }),
            api<Run[]>(path + "/runs?status=WAITING_USER_INPUT&limit=1", { signal }),
            api<QueuedTurn[]>(path + "/queue", { signal }),
          ]);
          if (signal.aborted) return;
          const resolved = new Map([...recent, ...approvals, ...questions].map(r => [r.id, r]));
          if ([...resolved.values(), ...pending].some(item => item.session_id !== id)) throw new Error("Unexpected session in conversation data.");
          setRuns([...resolved.values()]); setQueue(pending); setSyncError("");
        }
      })().catch(e => {
        if (!closeIfUnavailable(e)) { setSyncError(errorMessage(e)); scheduleSync(5000); }
      }).finally(() => { syncing = false; });
    }
    function lifecycle(e: StreamEvent) {
      if (e.type === "ui.run.resuming" && typeof e.data.lease_epoch === "number") {
        setRecovery({ run: e.run_id, epoch: e.data.lease_epoch });
      }
      if (e.type.startsWith("ui.run.") || e.type.startsWith("ui.session.") || e.type.startsWith("ui.interaction.") ||
          e.type === "ui.steer.applied" || e.type === "ui.queue.updated") scheduleSync();
      if (e.type === "ui.tool.completed" && e.data.tool_name === "spawn_subagent") changed.current();
    }
    function observeCanvas(e:StreamEvent) {
      if(!["ui.canvas.created","ui.canvas.patched","ui.canvas.user_updated"].includes(e.type))return;
      const {canvas_id:id,current_revision:revision,title}=e.data;
      if(!id || !canvasID.test(id) || typeof revision!=="number" || !Number.isSafeInteger(revision) || revision<1)return;
      setCanvases(previous=>(previous.get(id)?.revision||0)>=revision ? previous : new Map(previous).set(id,{id,revision,title:typeof title==="string"?title:"Canvas"}));
    }
    function accept(e: StreamEvent) {
      if (signal.aborted || e.seq_no <= cursor) return;
      if (e.session_id !== id || e.seq_no !== cursor + 1) throw new Error("Conversation event gap.");
      cursor = e.seq_no;
      observeCanvas(e);
      view = applyView(view, e);
      setTurns(view);
      lifecycle(e);
    }
    async function connect() {
      if (signal.aborted) return;
      try {
        for (;;) {
          const page = await api<{ after_seq: number; cursor: number; events: StreamEvent[]; more: boolean }>(path + "/snapshot?after_seq=" + cursor + "&limit=200", { signal });
          if (signal.aborted) return;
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
            view = page.events.reduce(applyView, view);
            // Durable run, queue and history are refreshed once at the end of replay.
            for (const e of page.events) if (e.type === "ui.run.resuming" && typeof e.data.lease_epoch === "number")
              setRecovery({ run: e.run_id, epoch: e.data.lease_epoch });
          }
          cursor = last;
          if (!page.more) break;
        }
        // Publish the replay as a unit so a partial page cannot render a
        // second draft alongside the same committed answer from /im.
        setTurns(view);
        scheduleSync(0);
        await readStream(id, cursor, signal, accept, () => {
          if (!signal.aborted) { backoff = 500; setConnection("Live"); setStreamError(""); }
        });
      } catch (e) {
        if (closeIfUnavailable(e)) return;
        if (e instanceof GatewayError && e.status === 409 && e.code === "invalid_view_cursor" && cursor > 0) {
          // A fresh projection lost its journal. Preserve the IM messages
          // while the new view replays with its own sequence space.
          cursor = 0; view = new Map(); setTurns(view); setCanvases(new Map()); setRecovery(null);
        } else setStreamError(errorMessage(e));
        scheduleSync(0);
      }
      if (!signal.aborted) {
        setConnection("Reconnecting");
        retry = setTimeout(() => void connect(), backoff);
        backoff = Math.min(8000, backoff * 2);
      }
    }
    reload.current = sync;
    sync();
    return () => { stop(); handoff.abort(); reload.current = () => {}; };
  }, [id, revision, attempt]);
  return { events, turns, queue, runs, canvases, recovery, connection, blocked,
    error: syncError || streamError, refresh: () => reload.current(), retry: () => setAttempt(n => n + 1) };
}
