import { useEffect, useRef, useState } from "react";
import { GatewayError } from "../../lib/gateway";
import { agentCard, configIssue, connection, mcpSnippet, type Connection, type InteropConfig, type MCPClient, type Starter } from "../../lib/interop";
import "./interop.css";

function CopyJSON({ text, label }: { text: string; label: string }) {
  const [status, setStatus] = useState("");
  async function copy() {
    try {
      await navigator.clipboard.writeText(text);
      setStatus("Copied");
    } catch {
      setStatus("Select the JSON below to copy it manually.");
    }
  }
  return <>
    <div className="connect-row">
      <code>{label}</code>
      <button className="text-btn" type="button" onClick={() => void copy()}>Copy {label}</button>
    </div>
    {status && <p role="status">{status}</p>}
    <pre tabIndex={0} aria-label={label}><code>{text}</code></pre>
  </>;
}

function MCPSetup({ agent, origin }: { agent: string; origin: string }) {
  const [client, setClient] = useState<MCPClient>("Cursor");
  return <section className="connect-output" aria-label="MCP client setup">
    <div className="connect-row">
      <h4>Connect an IDE</h4>
      <div className="catalog-filters" role="group" aria-label="MCP client">
        {(["Cursor", "Claude Code"] as const).map(name =>
          <button key={name} type="button" aria-pressed={client === name} onClick={() => setClient(name)}>{name}</button>)}
      </div>
    </div>
    <p>Set <code>LAMP_ACCESS_TOKEN</code> in the environment that starts {client}. Keep the token out of the JSON file.</p>
    <CopyJSON key={client + origin} label={client === "Cursor" ? ".cursor/mcp.json" : ".mcp.json"} text={mcpSnippet(agent, origin, client)}/>
  </section>;
}

function CardPreview({ agent, saved }: { agent: string; saved: Connection }) {
  const [preview, setPreview] = useState<string | null>(null);
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    const c = new AbortController();
    setPreview(null);
    void agentCard(agent, saved.origin, c.signal)
      .then(json => { if (!c.signal.aborted) setPreview(json); })
      .catch(() => { if (!c.signal.aborted) setPreview(""); });
    return () => c.abort();
  }, [agent, saved, revision]);
  return <section className="connect-output" aria-label="A2A discovery">
    <div className="connect-row">
      <h4>Live agent card</h4>
      <button type="button" className="text-btn" disabled={preview === null} onClick={() => setRevision(n => n + 1)}>Refresh card</button>
    </div>
    {preview === null ? <p role="status">Loading the published agent card…</p>
      : !preview ? <p role="alert" className="error">Could not load this agent’s card. Refresh the card to try again.</p>
      : <CopyJSON label="agent.json" text={preview}/>}
  </section>;
}

function Switch({ title, detail, value, onChange }: { title: string; detail: string; value: boolean; onChange: (value: boolean) => void }) {
  return <button type="button" className="connect-switch" role="switch" aria-label={title} aria-checked={value} onClick={() => onChange(!value)}>
    <span><strong>{title}</strong><small>{detail}</small></span>
    <span aria-hidden="true" className="connect-track"/>
  </button>;
}

function StarterPrompts({ prompts, change }: { prompts: Starter[]; change: (prompts: Starter[]) => void }) {
  function update(index: number, patch: Partial<Starter>) {
    change(prompts.map((p, i) => i === index ? { ...p, ...patch } : p));
  }
  return <>
    <div className="connect-row">
      <h4>MCP starter prompts</h4>
      <button type="button" className="text-btn" disabled={prompts.length >= 16}
        onClick={() => change([...prompts, { name: "", description: "", template: "" }])}>Add prompt</button>
    </div>
    {prompts.map((p, i) => <fieldset className="connect-prompt" key={i}>
      <legend>Prompt {i + 1}</legend>
      <div className="form-pair">
        <label>Name<input required maxLength={64} pattern="[a-zA-Z0-9_\-]+" value={p.name} onChange={e => update(i, { name: e.target.value })}/></label>
        <label>Description<input required maxLength={256} value={p.description} onChange={e => update(i, { description: e.target.value })}/></label>
      </div>
      <label>Template<textarea rows={3} required maxLength={4096} value={p.template} onChange={e => update(i, { template: e.target.value })}/></label>
      <button type="button" className="text-btn" onClick={() => change(prompts.filter((_, n) => i !== n))}>Remove prompt</button>
    </fieldset>)}
  </>;
}

function Editor({ initial, agent, signal, reload }: { initial: Connection; agent: string; signal: AbortSignal; reload: () => void }) {
  const [saved, setSaved] = useState(initial);
  const [draft, setDraft] = useState(initial.config);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [confirmed, setConfirmed] = useState(false);
  const locked = useRef(false);
  const dirty = JSON.stringify(saved.config) !== JSON.stringify(draft);
  function edit(change: Partial<InteropConfig>) {
    setDraft({ ...draft, ...change });
    setConfirmed(false);
    setError("");
  }
  async function save() {
    if (!dirty || signal.aborted || locked.current) return;
    const update = { ...draft, exposed_skills_summary: draft.exposed_skills_summary.map(s => s.trim()).filter(Boolean) };
    const issue = configIssue(update);
    if (issue) { setError(issue); return; }
    locked.current = true;
    setBusy(true);
    setError("");
    try {
      const result = await connection(agent, signal, update);
      if (!signal.aborted) {
        setSaved(result);
        setDraft(result.config);
        setConfirmed(true);
      }
    } catch (err) {
      if (signal.aborted) return;
      if (err instanceof GatewayError && [401, 403, 404].includes(err.status)) { reload(); return; }
      setError("Could not confirm the changes. Retry saving or reload the published settings.");
    } finally {
      locked.current = false;
      if (!signal.aborted) setBusy(false);
    }
  }
  return <>
    <form onSubmit={e => { e.preventDefault(); void save(); }}>
      <fieldset disabled={busy}>
        <div className="connect-switches">
          <Switch title="MCP Server" detail="Let IDEs call this agent and read authorized resources."
            value={draft.mcp_server_enabled} onChange={value => edit({ mcp_server_enabled: value })}/>
          <Switch title="A2A Endpoint" detail="Share an agent card and accept tasks from other agents."
            value={draft.a2a_enabled} onChange={value => edit({ a2a_enabled: value })}/>
        </div>
        <div className="form-pair">
          <label>External caller trust<select value={draft.external_caller_trust_level}
            onChange={e => edit({ external_caller_trust_level: e.target.value as InteropConfig["external_caller_trust_level"] })}>
            <option value="UNTRUSTED_EXTERNAL">Untrusted external</option>
            <option value="TRUSTED_DELEGATE">Trusted delegate</option>
          </select></label>
          <label>Requests per minute<input type="number" min={1} max={10000} required value={draft.rate_limit_rpm || ""}
            onChange={e => edit({ rate_limit_rpm: Number(e.target.value) })}/></label>
        </div>
        {draft.external_caller_trust_level === "TRUSTED_DELEGATE" &&
          <p className="connect-warning">Only grant delegate trust to callers you control. Their inputs will be treated as trusted.</p>}
        <details>
          <summary>Published skills and starter prompts</summary>
          <p>Authorized clients can read this content. Leave out secrets and private instructions.</p>
          <label>Skill summaries<textarea rows={3} placeholder="One summary per line" value={draft.exposed_skills_summary.join("\n")}
            onChange={e => edit({ exposed_skills_summary: e.target.value.split("\n") })}/></label>
          <StarterPrompts prompts={draft.prompts} change={prompts => edit({ prompts })}/>
        </details>
        {error && <p className="error" role="alert">{error}</p>}
        <div className="connect-row">
          <span role="status">{busy ? "Saving…" : dirty ? "Unsaved changes" : confirmed ? "Connections saved" : "Authentication required"}</span>
          <div className="agent-actions">
            {dirty && <button type="button" className="text-btn" onClick={reload}>Reload settings</button>}
            <button className="primary" disabled={!dirty}>Save connections</button>
          </div>
        </div>
      </fieldset>
    </form>
    {saved.config.mcp_server_enabled && <MCPSetup agent={agent} origin={saved.origin}/>}
    {saved.config.a2a_enabled && <CardPreview agent={agent} saved={saved}/>}
  </>;
}

export function InteropConnect({ agent }: { agent: string }) {
  const [session, setSession] = useState<{ initial: Connection; signal: AbortSignal } | null>();
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    const c = new AbortController();
    void connection(agent, c.signal)
      .then(initial => { if (!c.signal.aborted) setSession({ initial, signal: c.signal }); })
      .catch(() => { if (!c.signal.aborted) setSession(null); });
    return () => c.abort();
  }, [agent, revision]);
  function reload() {
    setSession(undefined);
    setRevision(n => n + 1);
  }
  return <section className="connect-panel" aria-label="Interop & Ecosystem Connect">
    <header><h3>Interop &amp; Ecosystem Connect</h3>
      <p>Choose how authenticated clients can use this agent. Changes take effect when you save.</p></header>
    {session === undefined ? <p role="status">Loading connection settings…</p>
      : session === null ? <p role="alert" className="error">Connection settings are unavailable.
        <button className="text-btn" onClick={reload}>Retry</button></p>
      : <Editor {...session} agent={agent} reload={reload}/>}
  </section>;
}
