import { useEffect, useRef, useState } from "react";
import { GatewayError } from "../../lib/gateway";
import {
  changeExtension, inventory, manifestLimit, pluginError, slots,
  type Inventory, type Plugin, type PluginScope,
} from "../../lib/plugins";
import { Icon } from "../workbench/Symbol";
import "./plugins.css";

export function PluginInspector({ agent }: { agent?: string }) {
  const [platform, setPlatform] = useState(false);
  const scope: PluginScope = agent && !platform ? { kind: "agent", id: agent } : { kind: "global" };
  return <section className="plugin-panel" aria-label="Plugin & Middleware Inspector">
    <header>
      <h3>Plugin &amp; Middleware Inspector</h3>
      <p>Check plugin health and configuration.{agent && " Install extensions for this agent without restarting lamp."}</p>
    </header>
    {agent && <div className="catalog-filters" role="group" aria-label="Plugin scope">
      <button aria-pressed={!platform} onClick={() => setPlatform(false)}>This agent</button>
      <button aria-pressed={platform} onClick={() => setPlatform(true)}>Platform</button>
    </div>}
    <Inspector key={scope.kind === "global" ? "global" : "agent/" + scope.id} scope={scope}/>
  </section>;
}

function Inspector({ scope }: { scope: PluginScope }) {
  const [data, setData] = useState<Inventory>();
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState(true);
  const [editor, setEditor] = useState(false);
  const [manifest, setManifest] = useState("");
  const [remove, setRemove] = useState("");
  const [filter, setFilter] = useState("");
  const [search, setSearch] = useState("");
  const task = useRef<AbortController | null>(null);
  const destination = scope.kind === "global" ? "Platform" : scope.id;
  const bytes = new TextEncoder().encode(manifest).length;
  async function update(change?: { manifest: string } | { remove: string }) {
    task.current?.abort();
    const controller = new AbortController();
    task.current = controller;
    const signal = controller.signal;
    setBusy(true); setError(""); setNotice(""); setRemove("");
    let committed = false;
    try {
      if (change) {
        await changeExtension(scope, change, signal);
        if (signal.aborted) return;
        committed = true;
        setNotice("manifest" in change ? "Extension installed." : "Extension removed.");
        setEditor(false); setManifest("");
      }
      const result = await inventory(scope, signal);
      if (!signal.aborted) setData(result);
    } catch (e) {
      if (signal.aborted) return;
      if (!change || committed || (e instanceof GatewayError && [401, 403, 404].includes(e.status))) {
        setData(undefined); setEditor(false); setManifest("");
      }
      setError(pluginError(e, !!change && !committed));
    } finally { if (!signal.aborted) setBusy(false); }
  }
  useEffect(() => {
    void update();
    return () => task.current?.abort();
  }, []); // The keyed component owns exactly one scope, including the editor draft.

  const visible = data?.plugins.filter(p => (!filter || p.kind === filter) &&
    p.id.toLowerCase().includes(search.trim().toLowerCase())) || [];
  const unhealthy = data?.plugins.filter(p => p.health === "unhealthy").length || 0;
  return <>
    <div className="plugin-line">
      <div><strong>{destination}</strong>
        {data && <p>{data.plugins.length} {data.plugins.length === 1 ? "plugin" : "plugins"} · {data.extensions.length} {data.extensions.length === 1 ? "extension" : "extensions"}
          {unhealthy > 0 && <span className="error"> · {unhealthy} unhealthy</span>}</p>}
      </div>
      <button className="secondary" disabled={busy} onClick={() => void update()}>Refresh</button>
    </div>
    {error && <p role="alert" className="error">{error}</p>}
    {(busy || notice) && <p role="status">{busy ? "Checking plugins…" : notice}</p>}
    {data && <>
      {scope.kind !== "global" && <section className="plugin-extensions" aria-label="Runtime extensions">
        <div className="plugin-line">
          <h4>Runtime extensions</h4>
          {!editor && <button className="text-btn" disabled={busy} onClick={() => {
            setEditor(true); setError(""); setNotice(""); setRemove("");
          }}><Icon name="plus" size={15}/>Install extension</button>}
        </div>
        {editor && <form onSubmit={e => {
          e.preventDefault();
          if (manifest.trim() && !busy && bytes <= manifestLimit) void update({ manifest });
        }}>
          <label>Extension manifest
            <textarea required disabled={busy} rows={8} spellCheck={false} autoCapitalize="off" autoComplete="off"
              placeholder="Paste lamp-extension.yaml or JSON" value={manifest} onChange={e => setManifest(e.target.value)}/>
          </label>
          <p className={bytes > manifestLimit ? "error" : ""}>Use approved destinations and omit credentials. Limit 256 KiB.
            Installing an existing package ID replaces its entire configuration.</p>
          <div className="agent-actions">
            <button className="primary" disabled={busy || !manifest.trim() || bytes > manifestLimit}>Install on {destination}</button>
            <button type="button" className="secondary" disabled={busy} onClick={() => { setEditor(false); setManifest(""); setError(""); }}>Cancel</button>
          </div>
        </form>}
        {!editor && !data.extensions.length && <p>No packages installed in this scope.</p>}
        {data.extensions.map(ext => <article key={ext.id} className="plugin-extension">
          <div className="plugin-line">
            <strong>{ext.id} <code>v{ext.version}</code></strong>
            {!editor && remove !== ext.id && <button aria-label={"Remove " + ext.id} className="text-btn"
              disabled={busy} onClick={() => { setRemove(ext.id); setNotice(""); setError(""); }}>Remove</button>}
          </div>
          {Object.entries({ Tools: ext.tools, Cards: ext.enrichers, Triggers: ext.triggers }).map(([label, list]) =>
            list && list.length > 0 && <p key={label}>{label} · {list.join(", ")}</p>)}
          {remove === ext.id && <div className="plugin-confirm">
            <p>Remove {ext.id} from {destination}? Its extensions will be unavailable for new requests.</p>
            <div className="agent-actions">
              <button className="secondary" onClick={() => void update({ remove })}>Confirm removal</button>
              <button className="text-btn" onClick={() => setRemove("")}>Cancel</button>
            </div>
          </div>}
        </article>)}
      </section>}
      <div className="plugin-filter">
        <label>Extension slot<select value={filter} onChange={e => setFilter(e.target.value)}>
          <option value="">All slots</option>
          {Object.entries(slots).map(([kind, label]) => <option value={kind} key={kind}>{label}</option>)}
        </select></label>
        <label>Find a plugin<input type="search" placeholder="Plugin ID" value={search} onChange={e => setSearch(e.target.value)}/></label>
      </div>
      {!visible.length && <p>No matching plugins.</p>}
      {Object.entries(slots).map(([kind, label]) => {
        const entries = visible.filter(p => p.kind === kind);
        if (!entries.length) return null;
        return <section className="plugin-group" key={kind} aria-label={label}>
          <h4>{label} <span>{entries.length}</span></h4>
          {kind === "harness_middleware" && <p>Kernel checks are locked. Run overrides can disable optional middleware.</p>}
          {entries.map(p => <PluginRow key={p.id + "@" + p.version} plugin={p}/>)}
        </section>;
      })}
    </>}
  </>;
}

const middleware = new Map([
  ["middleware.taint_ifc", { policy: "Locked", hook: "Before tool execution", purpose: "Enforces information flow policy." }],
  ["middleware.skill_two_phase_barrier", { policy: "Locked", hook: "Before tool execution", purpose: "Defers other calls until the model has read skill guidance." }],
  ["middleware.artifact_offload", { policy: "Locked", hook: "After tool execution", purpose: "Moves large tool results into artifact storage." }],
  ["middleware.memory_recall", { policy: "Optional", hook: "Before context build", purpose: "Recalls authorized memory for the current turn." }],
  ["middleware.tail_pin_plan_and_canvas", { policy: "Optional", hook: "Before context build", purpose: "Places the plan and canvas selection after conversation history." }],
  ["middleware.speculative_cache", { policy: "Optional", hook: "Before context build", purpose: "Prepares eligible cached results for reuse." }],
]);

function PluginRow({ plugin: p }: { plugin: Plugin }) {
  const isMiddleware = p.kind === "harness_middleware";
  const info = isMiddleware ? middleware.get(p.id) : undefined;
  const policy = isMiddleware && (info?.policy ?? (p.failure_policy === "fail_open" ? "Optional" : "Required"));
  return <details className="plugin-row">
    <summary>
      <Icon name="chevron" size={14}/>
      <span><strong>{p.id}</strong> <code>v{p.version}</code>
        {policy && <small>{policy}</small>}</span>
      <span className="plugin-health" data-health={p.health}>{p.health}</span>
    </summary>
    <div className="plugin-info">
      <ul className="capability-tags">
        {info && <li>{info.hook}</li>}
        {p.failure_policy && <li>{p.failure_policy.replaceAll("_", " ")}</li>}
        {typeof p.timeout_ms === "number" && p.timeout_ms > 0 && <li>{p.timeout_ms} ms timeout</li>}
      </ul>
      {info && <p>{info.purpose}</p>}
      {Boolean(p.dependencies?.length) && <p>Depends on {p.dependencies?.join(", ")}</p>}
      {p.health === "installed" && <p>This binding is installed. Remote availability is checked when it runs.</p>}
      <h5>Configuration schema</h5>
      <pre>{JSON.stringify(p.config_schema, null, 2) ?? "No schema supplied."}</pre>
    </div>
  </details>;
}
