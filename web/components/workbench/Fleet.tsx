import { useEffect, useRef, useState } from "react";
import { api, request, errorMessage, type Interaction, type Run, type Session } from "../../lib/gateway";
import { readFrames } from "../../lib/stream";
import { interactionKey, InteractionCard, RecoveryWarning, SecurityWarning } from "./InteractionCard";
import { Icon } from "./Symbol";
import { TraceButton, TraceDialog } from "./TraceTree";

interface FleetRun {
  run_id: string; session_id: string; agent_id: string; title?: string; topology?: string; status: string;
  plan?: { completed: number; total: number }; swarm?: { status?: string; completed: number; total: number; members?: { task_key: string; target_agent_id: string; status: string }[] };
  hands?: { target: string; device_name?: string; state?: string }; tokens_used?: number; token_quota?: number;
  workspace_diff?: { files_changed_count: number; lines_added: number; lines_deleted: number };
}
interface Item { run_id: string; session_id: string; agent_id: string; interaction: Interaction; args_omitted?: boolean }
interface Snapshot { cursor: string; active_fleet: FleetRun[]; recent_runs: FleetRun[]; action_inbox: Item[]; next_page?: string }

function parseSnapshot(raw: Snapshot) {
  if (typeof raw.cursor !== "string" || !raw.cursor || !Array.isArray(raw.active_fleet) || !Array.isArray(raw.recent_runs) || !Array.isArray(raw.action_inbox)) throw new Error("Unable to parse fleet update.");
  return raw;
}

function InboxAction({ item, changed }: {item: Item; changed: () => void}) {
  const [detail, setDetail] = useState<Interaction | null>(null);
  const [error, setError] = useState("");
  const controller = useRef<AbortController | null>(null);
  useEffect(() => () => controller.current?.abort(), []);
  const prompt = !item.args_omitted ? item.interaction : detail;
  if (prompt?.interaction_id && prompt.call_id && (prompt.kind === "ask_user" || prompt.kind === "hitl_required" && prompt.proposed_args != null))
    return <InteractionCard run={item.run_id} prompt={prompt} onChange={changed}/>;
  async function review() {
    controller.current?.abort(); const c = new AbortController(); controller.current = c;
    try {
      const run = await api<Run>("/runs/" + encodeURIComponent(item.run_id), {signal:c.signal});
      if (run.id !== item.run_id || run.session_id !== item.session_id || run.status !== "WAITING_APPROVAL" ||
        run.interaction?.kind !== "hitl_required" || run.interaction.proposed_args == null ||
        run.interaction.tool_name !== item.interaction.tool_name || run.interaction.risk_reason !== item.interaction.risk_reason ||
        run.interaction.interaction_id !== item.interaction?.interaction_id || run.interaction.call_id !== item.interaction?.call_id) throw new Error("This request has changed.");
      if (!c.signal.aborted) setDetail(run.interaction);
    } catch (e) { if (!c.signal.aborted) { setError(errorMessage(e)); changed(); } }
  }
  return <>{item.interaction && <SecurityWarning prompt={item.interaction}/>}
    {item.interaction && <RecoveryWarning prompt={item.interaction}/>}
    <button className="secondary" onClick={()=>void review()}>Review request</button>{error && <p role="alert">{error}</p>}</>;
}

export function Fleet({ onSession, onDock }: { onSession: (s: Session) => void; onDock: () => void }) {
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null);
  const [status, setStatus] = useState("Connecting");
  const [error, setError] = useState("");
  const [pages, setPages] = useState<string[]>([""]);
  const [selectedRun, selectRun] = useState("");
  const target = snapshot?.active_fleet.find(r => r.run_id === selectedRun) ?? snapshot?.recent_runs.find(r => r.run_id === selectedRun);
  useEffect(() => { if (!target) selectRun(""); }, [target]);
  const pageKey = pages[pages.length - 1];
  const refresh = useRef<() => void>(() => {});
  const navigation = useRef<AbortController | null>(null);
  useEffect(() => {
    setSnapshot(null); setStatus("Connecting"); setError("");
    let cursor = "", retry: ReturnType<typeof setTimeout>, connection: AbortController | undefined;
    async function connect(reset = false) {
      connection?.abort(); clearTimeout(retry);
      const req = new AbortController(); connection = req;
      try {
        if (!cursor || reset) {
          const first = parseSnapshot(await api<Snapshot>("/mission-control" + (pageKey ? "?page=" + encodeURIComponent(pageKey) : ""), { signal: req.signal }));
          if (req.signal.aborted) return;
          cursor = first.cursor; setSnapshot(first);
        }
        const res = await request("/mission-control/stream?after_cursor=" + encodeURIComponent(cursor) + (pageKey ? "&page=" + encodeURIComponent(pageKey) : ""), {
          headers: { Accept: "text/event-stream", "Last-Event-ID": cursor }, signal: req.signal });
        await readFrames(res, () => { if (!req.signal.aborted) { setStatus("Live"); setError(""); } }, (id, name, raw) => {
          if (req.signal.aborted || !["mission.snapshot", "mission.reset"].includes(name)) return;
          const next = parseSnapshot(JSON.parse(raw));
          if (id !== next.cursor) throw new Error("Fleet stream cursor mismatch.");
          if (id !== cursor || name === "mission.reset") { cursor = id; setSnapshot(next); }
        });
      } catch (e) { if (!req.signal.aborted) setError(errorMessage(e)); }
      if (!req.signal.aborted) { setStatus("Reconnecting"); retry = setTimeout(() => void connect(true), 1500); }
    }
    refresh.current = () => void connect(true); void connect();
    return () => { connection?.abort(); navigation.current?.abort(); clearTimeout(retry); };
  }, [pageKey]);
  async function jump(id: string) {
    navigation.current?.abort(); const req = new AbortController(); navigation.current = req;
    try {
      const session = await api<Session>("/sessions/" + encodeURIComponent(id), { signal: req.signal });
      if (session.id !== id) throw new Error("Unexpected session.");
      if (!req.signal.aborted) onSession(session);
    } catch (e) { if (!req.signal.aborted) setError(errorMessage(e)); }
  }
  function card(r: FleetRun) {
    return <article key={r.run_id} className="fleet-card"><div><small>{r.agent_id}{r.topology && " · " + r.topology}</small><h3>{r.title || r.session_id}</h3></div>
      <p>{r.status.replaceAll("_", " ").toLowerCase()}</p><dl>
      {r.plan && r.plan.total > 0 && <><dt>Plan</dt><dd>{r.plan.completed}/{r.plan.total} steps</dd></>}
      {r.swarm && r.swarm.total > 0 && <><dt>Specialists</dt><dd>{r.swarm.completed}/{r.swarm.total} · {r.swarm.status}</dd></>}
      {r.hands?.target && <><dt>Workspace</dt><dd>{[r.hands.target, r.hands.device_name, r.hands.state].filter(Boolean).join(" · ")}</dd></>}
      {r.tokens_used != null && <><dt>Tokens</dt><dd>{r.tokens_used.toLocaleString()}{!!r.token_quota && " / " + r.token_quota.toLocaleString()}</dd></>}
      {r.workspace_diff && <><dt>Changes</dt><dd>{r.workspace_diff.files_changed_count} files · +{r.workspace_diff.lines_added} / −{r.workspace_diff.lines_deleted}</dd></>}
      </dl>{!!r.swarm?.members?.length && <details><summary>Specialist activity</summary><ul>{r.swarm.members.map(m=><li key={m.task_key}>{m.task_key} · {m.target_agent_id} · {m.status}</li>)}</ul></details>}
      <button className="text-btn" onClick={() => void jump(r.session_id)}>Open session</button>
      <TraceButton open={() => selectRun(r.run_id)}/></article>;
  }
  return <main className="fleet"><header className="stage-header"><button className="icon-btn mobile-only" aria-label="Open sessions" onClick={onDock}><Icon name="panes"/></button><Icon name="wave" size={18}/><div className="stage-title"><h1>Mission Control</h1><span className={"connection" + (status === "Live" ? " online" : "")}>{status}</span></div></header>
    <div className="fleet-content">{error && <p role="alert" className="error">{error} <button className="text-btn" onClick={() => refresh.current()}>Retry</button></p>}
      {snapshot && <><div className="fleet-kpis" aria-label="Fleet summary">
        <div className="fleet-kpi"><span>Pending decisions</span><strong>{snapshot.action_inbox.length}</strong></div>
        <div className="fleet-kpi"><span>Active fleet runs</span><strong>{snapshot.active_fleet.length}</strong></div>
        <div className="fleet-kpi"><span>Recent runs</span><strong>{snapshot.recent_runs.length}</strong></div>
        <div className="fleet-kpi"><span>Telemetry stream</span><strong>{status}</strong></div>
      </div><section aria-label="Action required inbox"><h2>Action required</h2>{!snapshot.action_inbox.length && <p>No pending decisions.</p>}
      {snapshot.action_inbox.map(i => <article key={interactionKey(i.run_id, i.interaction)} className="fleet-inbox"><div className="edge-row"><strong>{i.agent_id}</strong><button className="text-btn" onClick={() => void jump(i.session_id)}>Open session</button></div>
        <InboxAction item={i} changed={() => refresh.current()}/></article>)}</section>
      <section aria-label="Active fleet"><h2>Active fleet</h2>{!snapshot.active_fleet.length && <p>No active runs.</p>}<div className="fleet-grid">{snapshot.active_fleet.map(card)}</div></section>
      {!!snapshot.recent_runs.length && <section><h2>Recent runs</h2><div className="fleet-grid">{snapshot.recent_runs.map(card)}</div></section>}
      {snapshot.next_page && <button className="secondary" onClick={() => setPages([...pages,snapshot.next_page!])}>Next page</button>}</>}
      {pages.length > 1 && <button className="text-btn" onClick={() => setPages(pages.slice(0,-1))}>Previous page</button>}
      {target && <TraceDialog key={JSON.stringify([target.run_id, target.session_id, target.agent_id])}
        target={target} close={() => selectRun("")}/>}
    </div></main>;
}
