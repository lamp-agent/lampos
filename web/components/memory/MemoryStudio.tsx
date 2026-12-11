"use client";

import { useEffect, useState, type FormEvent } from "react";
import { agentName, defaultAgent, type AgentBinding, type AgentDefinition } from "../../lib/agents";
import { api, errorMessage, jsonBody } from "../../lib/gateway";
import { StudioHeader } from "../workbench/StudioHeader";
import { Icon } from "../workbench/Symbol";
import { CoreProfile } from "./CoreProfile";
import { MemoryGraph } from "./MemoryGraph";
import "./memory.css";

type Kind = "SEMANTIC" | "PROCEDURAL";
type Scope = "USER_GLOBAL" | "AGENT_SCOPED";
type AgentOption = { id: string; label: string };

interface MemoryItem {
  id: string;
  kind: Kind;
  scope: Scope;
  agent_id: string;
  fact: string;
  salience: number;
  valid_from: string;
  ingested_at: string | null;
}

const kindLabels: Record<Kind, string> = { SEMANTIC: "Semantic", PROCEDURAL: "Procedural" };
const filters = [["", "All"], ["SEMANTIC", "Semantic"], ["PROCEDURAL", "Procedural"]] as const;

export function MemoryStudio({ bindings, definitions, onDock }: {
  bindings: AgentBinding[];
  definitions: AgentDefinition[];
  onDock: () => void;
}) {
  const [revision, setRevision] = useState(0);
  const [consolidating, setConsolidating] = useState(false);
  const [problem, setProblem] = useState("");
  const [toast, setToast] = useState<{ message: string }>();
  const agents = [...new Set([
    defaultAgent,
    ...bindings.map(binding => binding.agent_id),
    ...definitions.filter(definition => definition.visibility === "PRIVATE" && definition.owner_user_id).map(definition => definition.agent_id),
  ])].map(id => ({ id, label: agentName(id) }));

  useEffect(() => {
    if (!toast) return;
    const timer = window.setTimeout(() => setToast(undefined), 5000);
    return () => window.clearTimeout(timer);
  }, [toast]);

  function notify(message: string) { setToast({ message }); }

  function refreshMemory() { setRevision(value => value + 1); }

  async function consolidate() {
    setConsolidating(true);
    setProblem("");
    try {
      const result = await api<{ consolidated: number }>("/memory/consolidate", jsonBody({}));
      refreshMemory();
      const count = result.consolidated;
      notify(`${count} ${count === 1 ? "memory" : "memories"} consolidated.`);
    } catch (err) {
      setProblem(errorMessage(err));
    } finally {
      setConsolidating(false);
    }
  }

  return (
    <main className="studio-page memory-studio">
      <StudioHeader title="Memory Studio" description="Shape what your agents know and remember." icon="brain" onDock={onDock} />
      <div className="studio-content memory-content">
        <div className="memory-columns">
          <CoreProfile agents={agents} notify={notify} />
          <MemoryBank agents={agents} revision={revision} onChange={refreshMemory} notify={notify} />
        </div>
        <MemoryGraph revision={revision} consolidating={consolidating} onConsolidate={() => void consolidate()} consolidationError={problem} />
      </div>
      <div className="memory-toast-area" role="status" aria-live="polite">
        {toast && <span className="memory-toast"><Icon name="check" size={17} /> {toast.message}</span>}
      </div>
    </main>
  );
}

function MemoryBank({ agents, revision, onChange, notify }: {
  agents: AgentOption[];
  revision: number;
  onChange: () => void;
  notify: (message: string) => void;
}) {
  const [items, setItems] = useState<MemoryItem[]>([]);
  const [query, setQuery] = useState("");
  const [kind, setKind] = useState<Kind | "">("");
  const [loading, setLoading] = useState(true);
  const [loadError, setLoadError] = useState("");
  const [actionError, setActionError] = useState("");
  const [composer, setComposer] = useState(false);
  const [deleting, setDeleting] = useState<string>();
  const [retry, setRetry] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    setLoading(true);
    setLoadError("");
    const params = new URLSearchParams({ q: query.trim(), kind });
    const timer = window.setTimeout(() => {
      api<{ items: MemoryItem[] | null }>("/memory/items?" + params, { signal: controller.signal }).then(result => {
        if (!controller.signal.aborted) setItems(result.items ?? []);
      }).catch(err => {
        if (!controller.signal.aborted) setLoadError(errorMessage(err));
      }).finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });
    }, query ? 250 : 0);
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [query, kind, revision, retry]);

  async function remove(id: string) {
    setDeleting(id);
    setActionError("");
    try {
      await api<void>("/memory/items/" + encodeURIComponent(id), { method: "DELETE" });
      onChange();
      notify("Memory deleted.");
    } catch (err) {
      setActionError(errorMessage(err));
    } finally {
      setDeleting(undefined);
    }
  }

  return (
    <section className="studio-panel memory-panel" aria-labelledby="memory-bank-heading">
      <div className="memory-panel-heading">
        <div><h2 id="memory-bank-heading">Memory Bank</h2><p>Facts and procedures your agents can recall.</p></div>
        {!composer && <button className="studio-button" type="button" onClick={() => setComposer(true)}><Icon name="plus" size={16} /> Add Memory</button>}
      </div>
      {composer && <MemoryComposer agents={agents} onClose={() => setComposer(false)} onCreate={item => {
        setKind(item.kind);
        setQuery("");
        setComposer(false);
        onChange();
        notify("Memory added.");
      }} />}
      <label className="studio-field memory-search">
        <span>Search memories</span>
        <div><Icon name="search" size={16} /><input type="search" value={query} onChange={event => setQuery(event.target.value)} placeholder="Find a fact or procedure" /></div>
      </label>
      <div className="memory-kind-controls" role="group" aria-label="Filter by memory kind">
        {filters.map(([value, label]) => (
          <button key={value} className="studio-button" type="button" aria-pressed={kind === value} onClick={() => setKind(value)}>{label}</button>
        ))}
      </div>
      {actionError && <p className="memory-error" role="alert">{actionError}</p>}
      <div className="memory-bank-list" aria-busy={loading} role="region" aria-label="Memory results" tabIndex={!loading && items.length > 0 ? 0 : undefined}>
        {loading ? <p className="memory-empty" role="status">Loading memories…</p> : loadError ? (
          <div className="memory-empty">
            <p className="memory-error" role="alert">{loadError}</p>
            <button className="studio-button" type="button" onClick={() => setRetry(value => value + 1)}>Retry memories</button>
          </div>
        ) : items.length ? (
          <ul>
            {items.map(item => (
              <li className="memory-card" key={item.id}>
                <div className="memory-card-meta">
                  <span className="studio-badge" data-tone="success">{kindLabels[item.kind]}</span>
                  <span className="studio-badge">{item.scope === "AGENT_SCOPED" ? `${agentName(item.agent_id)} · Agent-Scoped` : "User Global"}</span>
                </div>
                <p>{item.fact}</p>
                <div className="memory-card-footer">
                  <span className="memory-salience"><meter min={0} max={10} value={item.salience} aria-label="Memory salience" /><span>{item.salience}/10</span></span>
                  <time dateTime={item.valid_from}>{new Date(item.valid_from).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" })}</time>
                  <button className="studio-button" data-variant="danger" type="button" disabled={Boolean(deleting)} onClick={() => void remove(item.id)}>
                    <Icon name="trash" size={14} /> {deleting === item.id ? "Deleting…" : "Delete"}
                  </button>
                </div>
              </li>
            ))}
          </ul>
        ) : (
          <div className="memory-empty">
            <Icon name="database" size={24} />
            <strong>{query.trim() || kind ? "No matching memories" : "Your memory bank is empty"}</strong>
            <p>{query.trim() || kind ? "Try a different search or filter." : "Add a fact or procedure you want your agents to remember."}</p>
          </div>
        )}
      </div>
    </section>
  );
}

function MemoryComposer({ agents, onClose, onCreate }: {
  agents: AgentOption[];
  onClose: () => void;
  onCreate: (item: MemoryItem) => void;
}) {
  const [fact, setFact] = useState("");
  const [kind, setKind] = useState<Kind>("SEMANTIC");
  const [scope, setScope] = useState<Scope>("USER_GLOBAL");
  const [agent, setAgent] = useState(defaultAgent);
  const [salience, setSalience] = useState(5);
  const [pending, setPending] = useState(false);
  const [problem, setProblem] = useState("");
  const text = fact.trim();
  const overLimit = new TextEncoder().encode(text).byteLength > 2048;
  const invalidText = text.includes("\0");

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!text || overLimit || invalidText || pending) return;
    setPending(true);
    setProblem("");
    try {
      const item = await api<MemoryItem>("/memory/items", jsonBody({
        fact: text, kind, scope, agent_id: scope === "AGENT_SCOPED" ? agent : "", salience,
      }));
      onCreate(item);
    } catch (err) {
      setProblem(errorMessage(err));
      setPending(false);
    }
  }

  return (
    <form className="memory-composer" onSubmit={submit}>
      <label className="studio-field"><span>Memory text</span>
        <textarea rows={3} autoFocus required value={fact} disabled={pending} onChange={event => setFact(event.target.value)} />
      </label>
      <div className="memory-composer-fields">
        <fieldset className="studio-field">
          <legend>Kind</legend>
          <div className="memory-kind-controls">
            {(Object.keys(kindLabels) as Kind[]).map(value => (
              <button key={value} className="studio-button" type="button" aria-pressed={kind === value} disabled={pending} onClick={() => setKind(value)}>{kindLabels[value]}</button>
            ))}
          </div>
        </fieldset>
        <label className="studio-field"><span>Scope</span>
          <select value={scope} disabled={pending} onChange={event => setScope(event.target.value as Scope)}>
            <option value="USER_GLOBAL">User Global</option><option value="AGENT_SCOPED">Agent-Scoped</option>
          </select>
        </label>
      </div>
      {scope === "AGENT_SCOPED" && <label className="studio-field"><span>Agent</span>
        <select value={agent} disabled={pending} onChange={event => setAgent(event.target.value)}>
          {agents.map(option => <option key={option.id} value={option.id}>{option.label}</option>)}
        </select>
      </label>}
      <label className="studio-field memory-salience-input"><span>Salience</span><output>{salience}/10</output>
        <input type="range" min={1} max={10} value={salience} disabled={pending} onChange={event => setSalience(event.target.valueAsNumber)} />
      </label>
      {(overLimit || invalidText) && <p className="memory-error" role="alert">{overLimit ? "Memory text must be 2 KiB or less." : "Use plain text for this memory."}</p>}
      {problem && <p className="memory-error" role="alert">{problem}</p>}
      <div className="memory-actions">
        <button className="studio-button" type="button" disabled={pending} onClick={onClose}>Cancel</button>
        <button className="studio-button" data-variant="primary" type="submit" disabled={pending || !text || overLimit || invalidText}>{pending ? "Adding…" : "Add Memory"}</button>
      </div>
    </form>
  );
}
