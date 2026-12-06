import { useEffect, useId, useRef, useState, type ReactNode } from "react";
import { api, errorMessage, type Plan, type PortPreview, type Swarm } from "../../lib/gateway";
import type { AssistantTurn } from "../../lib/view";
import { TraceButton, TraceDialog } from "./TraceTree";

function readable(value: string) {
  const text = value.replaceAll("_", " ").toLowerCase();
  return text.charAt(0).toUpperCase() + text.slice(1);
}

function Checklist({ plan }: { plan: Plan }) {
  const done = plan.items.filter(item => item.status === "completed").length;
  return <section aria-label="Live plan checklist">
    <div className="mission-heading"><h3>{plan.goal}</h3><small>Revision {plan.revision}</small></div>
    <div className="mission-progress"><progress value={done} max={plan.items.length || 1} aria-label="Plan progress"/><span>{done} of {plan.items.length} complete</span></div>
    <ol className="mission-items">{plan.items.map(item => <li key={item.item_id} data-state={item.status}>
      <span className="item-state" aria-hidden="true">{item.status === "completed" ? "✓" : item.status === "in_progress" ? "●" : item.status === "blocked" ? "!" : item.status === "skipped" ? "–" : "○"}</span>
      <div><h4>{item.title}</h4><small>{readable(item.status)}{item.assigned_agent_id && " · " + item.assigned_agent_id}{item.required === false && " · Optional"}</small>
        {item.acceptance_criteria && <p>{item.acceptance_criteria}</p>}{item.outcome_note && <p className="item-outcome">{item.outcome_note}</p>}</div>
    </li>)}</ol>
  </section>;
}

type ReportCard = (id: string, title: string) => ReactNode;

function SwarmInspector({ groups, report }: { groups: Swarm[]; report: ReportCard }) {
  const [opened, setOpened] = useState("");
  return <section aria-label="Swarm fan-out inspector">{groups.map(group => <div key={group.swarm_group_id} className="swarm-group">
    <div className="mission-heading"><h3>{group.members.length} specialist{group.members.length !== 1 && "s"}</h3><small>{readable(group.status)}</small></div>
    <p className="mission-meta">{group.join_policy === "QUORUM" ? "Quorum · " + group.quorum_count + " required" : "Join after all specialists finish"}
      {group.timeout_at && <> · Deadline <time dateTime={group.timeout_at}>{new Date(group.timeout_at).toLocaleTimeString()}</time></>}</p>
    <ul className="mission-items">{group.members.map(member => <li key={member.task_key}><div>
      <h4>{member.task_key}</h4><small>{member.target_agent_id} · {readable(member.status)}
        {member.max_token_budget != null && " · " + member.max_token_budget.toLocaleString() + " token budget"}</small>
      {member.summary_text && <p>{member.summary_text}</p>}
      {member.detail_artifact_uri?.startsWith("artifact://") && (opened === member.detail_artifact_uri ?
        report(member.detail_artifact_uri.slice("artifact://".length), member.task_key) :
        <button type="button" className="text-btn" onClick={() => setOpened(member.detail_artifact_uri!)}>View full report</button>)}
    </div></li>)}</ul>
  </div>)}</section>;
}

// The stream contains only a receipt. Independently pin the returned address
// to the operator's dedicated wildcard host before creating a browsing context.
function previewAddress(raw: string) {
  const base = new URL(process.env.NEXT_PUBLIC_LAMP_PREVIEW_BASE_URL || "http://preview.localhost:8080");
  const u = new URL(raw);
  const suffix = "." + base.hostname;
  if ((base.protocol !== "https:" && !(base.protocol === "http:" && base.hostname === "preview.localhost")) ||
      u.protocol !== base.protocol || u.port !== base.port || !u.hostname.endsWith(suffix) ||
      !/^[a-z2-7]{52}$/.test(u.hostname.slice(0, -suffix.length)) || u.origin === window.location.origin ||
      u.username || u.password || u.search || u.hash || u.pathname !== "/") {
    throw new Error("The gateway returned an invalid preview address.");
  }
  return u.origin + "/";
}

function LivePort({ session, run, preview }: { session: string; run: string; preview: PortPreview }) {
  const request = useRef<AbortController | null>(null);
  const [grant, setGrant] = useState<{ url: string; expires: number } | null>(null);
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState("");
  useEffect(() => () => request.current?.abort(), []);
  useEffect(() => {
    if (!grant) return;
    const timer = setTimeout(() => { setGrant(null); setMessage("Preview access expired."); }, Math.max(0, grant.expires - Date.now()));
    return () => clearTimeout(timer);
  }, [grant]);
  async function open() {
    if (request.current) return;
    const controller = new AbortController(); request.current = controller;
    setBusy(true); setMessage("");
    try {
      const result = await api<{ url: string; expires_at: string }>("/sessions/" + encodeURIComponent(session) +
        "/runs/" + encodeURIComponent(run) + "/previews/" + encodeURIComponent(preview.preview_id) + "/open", { method: "POST", signal: controller.signal });
      const url = previewAddress(result.url);
      const expires = Date.parse(result.expires_at);
      if (!(expires > Date.now())) throw new Error("Preview access expired.");
      if (!controller.signal.aborted) setGrant({ url, expires });
    } catch (err) {
      if (!controller.signal.aborted) setMessage(errorMessage(err));
    } finally { request.current = null; if (!controller.signal.aborted) setBusy(false); }
  }
  return <section className="preview-port">
    <div className="mission-heading"><h3>{preview.label || "Port " + preview.port}</h3><small>localhost:{preview.port}</small></div>
    {grant && <iframe title={preview.label || "Live port preview"} src={grant.url} sandbox="allow-scripts allow-same-origin allow-forms" referrerPolicy="no-referrer"/>}
    {message && <p role="status">{message}</p>}
    {grant ? <button type="button" className="secondary" onClick={() => setGrant(null)}>Close preview</button> :
      <button type="button" className="secondary" disabled={busy} onClick={() => void open()}>{busy ? "Opening…" : "Open live preview"}</button>}
  </section>;
}

export function MissionControl({ turn, session, report }: { turn: AssistantTurn; session: string; report: ReportCard }) {
  const id = useId();
  const tabs = [turn.plan && "Plan", turn.swarms?.length && "Specialists", turn.previews?.length && "Live preview"].filter((x): x is string => typeof x === "string");
  const [selected, select] = useState("");
  const [traceOpen, setTraceOpen] = useState(false);
  const current = tabs.includes(selected) ? selected : tabs[0];
  if (!current) return null;
  return <div className="mission-control">
    <div role="tablist" aria-label="Run progress" className="mission-tabs">{tabs.map((tab, i) =>
      <button key={tab} type="button" role="tab" id={id + "-" + i} aria-selected={tab === current} aria-controls={id + "-panel"}
        tabIndex={current === tab ? 0 : -1} onClick={() => select(tab)} onKeyDown={e => {
          const next = { ArrowRight: (i + 1) % tabs.length, ArrowLeft: (i + tabs.length - 1) % tabs.length, Home: 0, End: tabs.length - 1 }[e.key];
          if (next != null) { e.preventDefault(); select(tabs[next]); document.getElementById(id + "-" + next)?.focus(); }
        }}>{tab}</button>)}</div>
    <div className="mission-panel" id={id + "-panel"} role="tabpanel" aria-labelledby={id + "-" + tabs.indexOf(current)}>
      {current === "Plan" && turn.plan && <Checklist plan={turn.plan}/>}
      {current === "Specialists" && <>
        <TraceButton open={() => setTraceOpen(true)}/>
        {traceOpen && <TraceDialog key={turn.id} target={{ run_id: turn.id, session_id: session }} close={() => setTraceOpen(false)}/>}
        <SwarmInspector groups={turn.swarms || []} report={report}/>
      </>}
      {current === "Live preview" && turn.previews?.map(p => <LivePort key={p.preview_id} run={turn.id} session={session} preview={p}/>)}
    </div>
  </div>;
}
