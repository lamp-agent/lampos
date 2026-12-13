import { useEffect, useState } from "react";
import { api, errorMessage, jsonBody, type Session } from "../../lib/gateway";
import { agentName, agentPath, defaultAgent, memoryLabels, openAgentSession, sandboxLabels, type AgentBinding, type AgentDefinition, type AgentSnapshot } from "../../lib/agents";
import { Icon } from "../workbench/Symbol";
import { BlueprintForm } from "./BlueprintForm";
import { BusinessApps } from "./BusinessApps";
import { EvolutionLab } from "./EvolutionLab";
import { QualityStudio } from "./QualityStudio";
import { ParameterSchema } from "./OfflineToolFields";
import type { Suite } from "./quality";
import { InteropConnect } from "./InteropConnect";
import { PluginInspector } from "./PluginInspector";
import { SkillImportDialog, type SkillImportReceipt } from "./SkillImportDialog";
import "./hub.css";
import "./creator.css";

type Props = {
  definitions: AgentDefinition[]; bindings: AgentBinding[]; initialID: string; initialPanel?: "blueprint" | "evolution"; user: string;
  refresh: (signal: AbortSignal) => Promise<void>; onSession: (s: Session) => void; onDock: () => void;
};

export function AgentHub({ definitions, bindings, initialID, initialPanel = "blueprint", user, refresh, onSession, onDock }: Props) {
  const [selection, setSelection] = useState(initialID);
  const [tab, setTab] = useState<"all" | "installed">("all");
  const [creating, setCreating] = useState(false);
  const [importing, setImporting] = useState(false);
  const [importedSkill, setImportedSkill] = useState<SkillImportReceipt | null>(null);
  const [revision, setRevision] = useState(0);
  const visible = definitions.filter(d => tab === "all" || bindings.some(b => b.agent_id === d.agent_id));
  const selected = visible.find(d => d.agent_id === selection) || visible[0];
  return <main className="agent-hub">
    <header className="stage-header"><button className="icon-btn mobile-only" aria-label="Open sessions" onClick={onDock}><Icon name="panes"/></button>
      <div className="stage-title"><h1>Agent Hub</h1></div><div className="spacer"/>
      <div className="hub-actions">
        <button className="secondary" aria-haspopup="dialog" onClick={() => { setImportedSkill(null); setImporting(true); }}>
          <Icon name="upload" size={15}/>Import SKILL.md
        </button>
        <button className="secondary hub-create" onClick={() => setCreating(true)}><Icon name="plus" size={15}/>Create an agent</button>
      </div></header>
    <div role="status" className="skill-import-status">{importedSkill && <><Icon name="check" size={15}/>Imported {importedSkill.name}.</>}</div>
    {importedSkill?.bundle_digest && <label className="skill-import-pin">Mounted skills entry
      <input readOnly value={importedSkill.name + " " + importedSkill.bundle_digest} onFocus={event => event.target.select()}/>
    </label>}
    {importing && <SkillImportDialog onCancel={() => setImporting(false)} onImported={receipt => {
      setImportedSkill(receipt); setImporting(false);
    }}/>}
    <div className="hub-body">
      <section aria-label="Agent catalog" className="agent-catalog">
        <div className="catalog-filters">{(["all", "installed"] as const).map(v => <button key={v} aria-pressed={tab === v} onClick={() => { setTab(v); setCreating(false); }}>{v === "all" ? "All agents" : "Installed"}</button>)}</div>
        {visible.map(item => <button key={item.agent_id} className="agent-card" aria-pressed={!creating && selected?.agent_id === item.agent_id}
          onClick={() => { setSelection(item.agent_id); setCreating(false); }}>
          <span className="agent-symbol"><Icon name={item.archetype === "COMPANION" ? "dot" : "stack"}/></span>
          <span><strong>{agentName(item.agent_id)}</strong><small>{item.archetype === "COMPANION" ? "Companion" : "Task specialist"} · v{item.latest_version}</small></span>
        </button>)}
        {!visible.length && <p className="muted">No agents available.</p>}
      </section>
      <section className="agent-detail" aria-label="Agent details">
      {creating ? <EditorView key="new" refresh={refresh} onCancel={() => setCreating(false)} onSaved={id => {
        setTab("all"); setSelection(id); setCreating(false); setRevision(v => v + 1);
      }}/> : selected && <AgentDetail key={selected.agent_id + "/" + revision + "/" + initialPanel} definition={selected} initialPanel={initialPanel} user={user}
        binding={bindings.find(b => b.agent_id === selected.agent_id)} refresh={refresh} onSession={onSession} onSaved={() => setRevision(v => v + 1)}/>}
      </section>
    </div>
  </main>;
}

function EditorView({ initial, onCancel, onSaved, refresh }: {
  initial?: AgentSnapshot; onCancel: () => void; onSaved: (id: string) => void; refresh: Props["refresh"];
}) {
  const [lifetime, setLifetime] = useState<AbortController | null>(null);
  useEffect(() => { const c = new AbortController(); setLifetime(c); return () => c.abort(); }, []);
  return lifetime && <BlueprintForm initial={initial} signal={lifetime.signal} onCancel={onCancel} onSaved={id => {
    void refresh(lifetime.signal).finally(() => { if (!lifetime.signal.aborted) onSaved(id); });
  }}/>;
}

function AgentDetail({ definition, binding, initialPanel = "blueprint", user, onSession, refresh, onSaved }: {
  definition: AgentDefinition; binding?: AgentBinding; initialPanel?: "blueprint" | "evolution"; user: string; refresh: Props["refresh"];
  onSession: Props["onSession"]; onSaved: () => void;
}) {
  const number = definition.latest_version;
  const [snapshot, setSnapshot] = useState<AgentSnapshot | null>(null);
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [edit, setEdit] = useState(false);
  const [settings, setSettings] = useState(false);
  const canEvolve = definition.owner_user_id === user;
  const [suite, setSuite] = useState<Suite>();
  const [panel, setPanel] = useState<"blueprint" | "quality" | "business" | "evolution" | "connect" | "plugins">(
    initialPanel === "evolution" && canEvolve ? "evolution" : "blueprint",
  );
  const canConnect = definition.owner_user_id === user && definition.visibility !== "SYSTEM" && definition.status === "ACTIVE";
  const [lifetime, setLifetime] = useState<AbortController | null>(null);
  const [attempt, setAttempt] = useState(0);
  const url = agentPath(definition.agent_id);
  useEffect(() => {
    const c = new AbortController(); setLifetime(c); setSnapshot(null); setError(""); setBusy(false);
    void api<AgentSnapshot>(url, { signal: c.signal }).then(data => {
      if (data.definition.agent_id !== definition.agent_id || data.version.agent_id !== definition.agent_id || data.version.version !== data.definition.latest_version) {
        throw new Error("Couldn't load the requested agent version. Please refresh.");
      }
      if (!c.signal.aborted) {
        setSnapshot(data);
        if (data.definition.latest_version !== number) void refresh(c.signal);
      }
    }).catch(e => { if (!c.signal.aborted) setError(errorMessage(e)); });
    return () => c.abort();
  }, [url, definition.agent_id, number, attempt, refresh]);
  const version = snapshot?.version;
  async function install(persona: string) {
    if (!lifetime || !version || busy) return;
    setBusy(true); setError("");
    try {
      await api(url.replace("/agents/", "/me/agents/") + "/install", {
        ...jsonBody({ expected_version: version.version, custom_persona_override: persona }), signal: lifetime.signal,
      });
      if (!lifetime.signal.aborted) await refresh(lifetime.signal);
      if (!lifetime.signal.aborted) setSettings(false);
    } catch (e) { if (!lifetime.signal.aborted) setError(errorMessage(e)); }
    finally { if (!lifetime.signal.aborted) setBusy(false); }
  }
  async function start() {
    if (!lifetime || busy) return;
    setBusy(true); setError("");
    try {
      const session = await openAgentSession(definition.agent_id, "", lifetime.signal);
      if (!lifetime.signal.aborted) onSession(session);
    } catch (e) { if (!lifetime.signal.aborted) setError(errorMessage(e)); }
    finally { if (!lifetime.signal.aborted) setBusy(false); }
  }
  if (edit && snapshot) return <EditorView initial={snapshot} refresh={refresh} onCancel={() => setEdit(false)} onSaved={onSaved}/>;
  const creator = canConnect && snapshot?.definition.owner_user_id === user && snapshot.definition.status === "ACTIVE";
  return <>
    <div className="hub-detail-head"><div><p className="mini-label">{definition.visibility === "SYSTEM" ? "System agent" : definition.visibility === "PUBLIC" ? "Public agent" : "Private agent"}</p>
      <h2>{agentName(definition.agent_id)}</h2><code>{definition.agent_id}</code></div>
      <span className="version-tag">v{version?.version || number}</span></div>
    <nav aria-label="Agent detail panels" className="catalog-filters evolution-tabs">
      <button aria-pressed={panel === "blueprint"} onClick={() => setPanel("blueprint")}>Blueprint</button>
      {creator && <button aria-pressed={panel === "quality"} onClick={() => setPanel("quality")}>Quality Studio</button>}
      {canEvolve && <button aria-pressed={panel === "evolution"} onClick={() => { setSuite(undefined); setPanel("evolution"); }}>Evolution Lab</button>}
      {creator && <button aria-pressed={panel === "business"} onClick={() => setPanel("business")}>Business apps</button>}
      {canConnect && <button aria-pressed={panel === "connect"} onClick={() => setPanel("connect")}>Connect</button>}
      <button aria-pressed={panel === "plugins"} onClick={() => setPanel("plugins")}>Plugins</button>
    </nav>
    {panel === "plugins" ? <PluginInspector agent={canConnect ? definition.agent_id : undefined}/>
      : panel === "connect" && canConnect ? <InteropConnect agent={definition.agent_id}/>
      : panel === "business" && creator ? <BusinessApps agent={definition.agent_id}/>
      : panel === "quality" && creator && version ? <QualityStudio agent={definition.agent_id} version={version.version}
        tools={version.remote_tools?.map(({ name, parameters_schema }) => ({ name, parameters_schema })) || []}
        onEvolve={chosen => { setSuite(chosen); setPanel("evolution"); }} onApps={() => setPanel("business")}/>
      : panel === "evolution" && canEvolve ? <EvolutionLab key={definition.agent_id} agent={definition.agent_id} installed={!!binding}
        onSession={onSession} expectedSuite={suite} onStudio={creator ? () => setPanel("quality") : undefined}/> : <>
    {error && <p role="alert" className="error">{error} {!version && <button className="text-btn" onClick={() => setAttempt(v => v + 1)}>Retry</button>}</p>}
    {!version && !error && <p role="status" className="muted">Loading blueprint…</p>}
    {version && <>
      <p className="agent-prompt">{version.system_prompt}</p>
      <div className="agent-actions">
        {binding || definition.agent_id === defaultAgent ? <button className="primary" disabled={busy} onClick={() => void start()}>{definition.archetype === "COMPANION" ? "Open conversation" : "Start session"}</button> :
          <button className="primary" disabled={busy} onClick={() => void install("")}>Install agent</button>}
        {binding && <button className="secondary" onClick={() => setSettings(!settings)} aria-expanded={settings}>Installation settings</button>}
        {definition.owner_user_id === user && <button className="text-btn" onClick={() => setEdit(true)}>Edit blueprint</button>}
      </div>
      {settings && binding && <form className="binding-settings" onSubmit={e => {
        e.preventDefault(); const data = new FormData(e.currentTarget); void install(String(data.get("persona") || ""));
      }}><label>Personal instructions<textarea aria-label="Personal instructions" rows={2} maxLength={8192} name="persona" defaultValue={binding.custom_persona_override}/></label>
        <button className="secondary" disabled={busy}>Save settings</button></form>}
      <dl className="capability-grid"><div><dt>Sandbox</dt><dd>{sandboxLabels[version.sandbox_policy]}</dd></div>
        <div><dt>Memory</dt><dd>{memoryLabels[version.memory_policy]}</dd></div>
        <div><dt>Recent turns</dt><dd>{version.harness_defaults.max_recent_turns}</dd></div>
        <div><dt>Code mode</dt><dd>{version.harness_defaults.code_mode_enabled ? "Enabled" : "Disabled"}</dd></div></dl>
      <h3>Tools</h3><Tags values={[...new Set([...version.tool_policy.always_loaded_tools, ...version.tool_policy.allowed_tools])]}/>
      {creator && !!version.remote_tools?.length && <section className="studio-published" aria-label="Published business tools">
        <h3>Business tools</h3>
        <p className="muted">Use simulated results in Quality Studio to test calls without contacting these services.</p>
        {version.remote_tools.map(({name, parameters_schema}) => parameters_schema
          ? <ParameterSchema key={name} tool={{name,parameters_schema}}/> : <code key={name}>{name}</code>)}
      </section>}
      <h3>Mounted skills</h3>{version.mounted_skills.length ? <ul className="skill-pins">{version.mounted_skills.map(s => <li key={s.skill_name}><strong>{s.skill_name}</strong><code>{s.bundle_digest}</code></li>)}</ul> : <p className="muted">None</p>}
      {version.tool_policy.allowed_mcp_servers.length > 0 && <><h3>MCP servers</h3><Tags values={version.tool_policy.allowed_mcp_servers}/></>}
      {version.handoff_agent_ids.length > 0 && <><h3>Specialist handoffs</h3><Tags values={version.handoff_agent_ids.map(agentName)}/></>}
    </>}</>}
  </>;
}

function Tags({ values }: { values: string[] }) {
  return values.length ? <ul className="capability-tags">{values.map(v => <li key={v}>{v}</li>)}</ul> : <p className="muted">None</p>;
}
