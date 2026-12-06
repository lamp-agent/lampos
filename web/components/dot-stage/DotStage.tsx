"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { api, errorMessage, hasLogin, sessionList, type Me, type Session } from "../../lib/gateway";
import { agentName, defaultAgent, openAgentSession, type AgentBinding, type AgentDefinition } from "../../lib/agents";
import { AgentHub } from "../agent-hub/AgentHub";
import { SessionDock } from "../subsession-dock/SessionDock";
import { Brand } from "../workbench/Symbol";
import { Login } from "../workbench/Login";
import { Thread } from "../workbench/Thread";
import { Fleet } from "../workbench/Fleet";

export function DotStage() {
  const [me, setMe] = useState<Me | null>(null);
  const [selected, setSelected] = useState<Session | null>(null);
  const [tasks, setTasks] = useState<Session[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [dock, setDock] = useState(false);
  const [hub, setHub] = useState<string | null>(null);
  const [mission, setMission] = useState(false);
  const [opening, setOpening] = useState("");
  const [agents, setAgents] = useState<AgentDefinition[]>([]);
  const [bindings, setBindings] = useState<AgentBinding[]>([]);
  const [catalogError, setCatalogError] = useState("");
  const navigation = useRef<AbortController | null>(null);
  const catalogRequest = useRef(0);
  const dirtyCanvas = useRef(false);
  const setCanvasDirty = useCallback((value:boolean)=>{dirtyCanvas.current=value;},[]);
  function leaveEditor(){return !dirtyCanvas.current || window.confirm("Discard unsaved canvas changes?");}
  const pending = useRef<AbortController | null>(null);
  const boot = useRef<AbortController | null>(null);
  const load = useCallback(async () => {
    boot.current?.abort(); const abort = new AbortController(); boot.current = abort;
    setLoading(true); setError("");
    try {
      if (hasLogin()) {
        const owner = await api<Me>("/me", { signal: abort.signal });
        if (!abort.signal.aborted) { setMe(owner); setSelected(owner.primary_session); }
      }
    } catch (e) { if (!abort.signal.aborted) setError(errorMessage(e)); }
    finally { if (!abort.signal.aborted) setLoading(false); }
  }, []);
  const refresh = useCallback(() => {
    pending.current?.abort(); const abort = new AbortController(); pending.current = abort;
    void sessionList(abort.signal).then(result => { if (!abort.signal.aborted) { setTasks(result); setError(""); } })
      .catch(e => { if (!abort.signal.aborted) setError(errorMessage(e)); });
  }, []);
  const refreshAgents = useCallback(async (signal: AbortSignal) => {
    const request = ++catalogRequest.current;
    try {
      const [catalog, installed] = await Promise.all([api<AgentDefinition[]>("/agents", { signal }), api<AgentBinding[]>("/me/agents", { signal })]);
      if (!signal.aborted && request === catalogRequest.current) {
        // Platform specialists can only be delegated to by another agent.
        setAgents(catalog.filter(d => d.visibility !== "PUBLIC_PLATFORM" && !d.agent_id.startsWith("sys.")));
        setBindings(installed.filter(b => !b.agent_id.startsWith("sys.")));
        setCatalogError("");
      }
    } catch (e) { if (!signal.aborted && request === catalogRequest.current) setCatalogError(errorMessage(e)); }
  }, []);
  function activate(session: Session) {
    navigation.current?.abort(); setMission(false); setOpening(""); setHub(null); setSelected(session); setDock(false);
  }
  function choose(session: Session) {
    if (session.id === selected?.id || leaveEditor()) activate(session);
  }
  function showHub() {
    if(!leaveEditor())return;
    navigation.current?.abort(); setMission(false); setOpening(""); setHub(selected?.agent_id || defaultAgent); setDock(false);
  }
  async function openKnown(session: Session) {
    if (session.id !== selected?.id && !leaveEditor()) return;
    if (session.lineage_revision == null) { activate(session); return; }
    navigation.current?.abort(); const c = new AbortController(); navigation.current = c;
    setOpening(session.id === selected?.id ? "" : session.title || agentName(session.agent_id || defaultAgent));
    setDock(false);
    try {
      const fresh = await api<Session>("/sessions/" + encodeURIComponent(session.id), {signal:c.signal});
      if (fresh.id !== session.id) throw new Error("Unexpected session.");
      if (!c.signal.aborted) activate(fresh);
    } catch(e) { if (!c.signal.aborted) { setOpening(""); setError(errorMessage(e)); } }
  }
  async function switchAgent(agent: string) {
    if (!me) return;
    if (agent === defaultAgent) { void openKnown(me.primary_session); return; }
    if (selected?.agent_id === agent && selected.status !== "ARCHIVED") { void openKnown(selected); return; }
    const specialist = agents.some(d => d.agent_id === agent && d.archetype === "TASK_SPECIALIST");
    const existing = specialist ? tasks.find(s => s.agent_id === agent && s.status !== "ARCHIVED") : undefined;
    if (existing) { void openKnown(existing); return; }
    if(!leaveEditor())return;
    navigation.current?.abort(); const c = new AbortController(); navigation.current = c;
    setOpening(agentName(agent)); setMission(false); setHub(null); setDock(false);
    try {
      const session = await openAgentSession(agent, "", c.signal);
      if (!c.signal.aborted) { activate(session); refresh(); }
    } catch (e) { if (!c.signal.aborted) { setOpening(""); setHub(agent); setCatalogError(errorMessage(e)); } }
  }
  useEffect(() => {
    const end = () => { pending.current?.abort(); boot.current?.abort(); navigation.current?.abort(); ++catalogRequest.current;
      setMission(false); setAgents([]); setBindings([]); setCatalogError(""); setOpening(""); setHub(null); setMe(null); setSelected(null); setTasks([]); setError(""); setDock(false); setLoading(false); };
    window.addEventListener("lamp:signed-out", end); void load();
    return () => { pending.current?.abort(); boot.current?.abort(); navigation.current?.abort(); window.removeEventListener("lamp:signed-out", end); };
  }, [load]);
  useEffect(() => {
    if (!me || mission) return;
    refresh(); const timer = setInterval(refresh, 6000);
    return () => { clearInterval(timer); pending.current?.abort(); };
  }, [me, mission, refresh]);
  const watchedID = !opening && !mission && hub === null && selected?.lineage_revision != null ? selected.id : "";
  useEffect(() => {
    if (!watchedID) return;
    const abort = new AbortController(); let loading = false;
    async function check() {
      if (loading) return; loading = true;
      try {
        const current = await api<Session>("/sessions/" + encodeURIComponent(watchedID), { signal: abort.signal });
        if (!abort.signal.aborted && current.id === watchedID) setSelected(prior => prior?.id === watchedID &&
          (current.lineage_revision ?? 0) >= (prior.lineage_revision ?? 0) ? current : prior);
      } catch (e) { if (!abort.signal.aborted) setError(errorMessage(e)); }
      finally { loading = false; }
    }
    const timer = setInterval(() => void check(), 5000);
    return () => { abort.abort(); clearInterval(timer); };
  }, [watchedID]);
  useEffect(() => {
    if (!me) return;
    const c = new AbortController(); void refreshAgents(c.signal); return () => c.abort();
  }, [me, refreshAgents]);
  if (loading) return <main className="loading"><Brand/><p>Opening workspace…</p></main>;
  if (!me || !selected) return <>{error && <div className="boot-error" role="alert">{error} <button onClick={() => void load()}>Retry</button></div>}<Login onLogin={load}/></>;
  const pendingReviews = tasks.filter(task => {
    const run = task.pending_approval_run || task.latest_run;
    return task.status !== "ARCHIVED" && run?.session_id === task.id && (run.status === "WAITING_APPROVAL" || run.status === "WAITING_USER_INPUT");
  });
  return <div className="workbench">
    {dock && <button className="scrim" aria-label="Dismiss sessions" onClick={() => setDock(false)}/>}
    <SessionDock key={hub === null ? selected.id : "hub"} me={me} tasks={tasks} selected={!mission && hub === null && !opening ? selected : null} open={dock} onClose={() => setDock(false)}
      mission={mission} onMission={() => { if(!leaveEditor())return; navigation.current?.abort(); setOpening(""); setMission(true); setHub(null); setDock(false); }}
      bindings={bindings} definitions={agents} hub={hub !== null} onHub={showHub} onAgent={switchAgent} onSelect={s=>void openKnown(s)} onRefresh={refresh}/>
    <div className="work-area">{error && <p className="error" role="alert">{error} <button className="text-btn" onClick={refresh}>Retry</button></p>}
      {hub !== null && catalogError && <p className="boot-error" role="alert">{catalogError} <button onClick={() => {
        navigation.current?.abort(); const c = new AbortController(); navigation.current = c; void refreshAgents(c.signal);
      }}>Retry catalog</button></p>}
      {mission ? <Fleet onSession={choose} onDock={() => setDock(true)}/> : hub !== null ? <AgentHub key={hub} definitions={agents} bindings={bindings} initialID={hub} user={me.user.id}
        refresh={refreshAgents} onSession={s => { choose(s); refresh(); }} onDock={() => setDock(true)}/> :
        <>
      {opening && <main className="loading" role="status"><p>Opening {opening}…</p></main>}
      <div style={{display: opening ? "none" : "contents"}} inert={!!opening}>
      {selected.id === me.primary_session.id && pendingReviews.length > 0 && <div className="review-notice">
        <span>{pendingReviews.length === 1 ? <><strong>{pendingReviews[0].title || "Delegated task"}</strong> needs your input.</> :
          <><strong>{pendingReviews.length} tasks</strong> need your input.</>}</span>
        <button className="text-btn" onClick={() => void openKnown(pendingReviews[0])}>Review task</button>
      </div>}
      <Thread key={selected.id + "/" + (selected.lineage_revision ?? 0)} session={selected} branches={[me.primary_session, ...tasks]} onCanvasDirty={setCanvasDirty} onSession={s => { if (!opening) { choose(s); refresh(); } }} onDock={() => setDock(true)} onRefresh={refresh}
        onArchive={() => { refresh(); void openKnown(me.primary_session); }}/></div></>}
    </div></div>;
}
