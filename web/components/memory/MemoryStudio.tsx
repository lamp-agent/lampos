"use client";

import { useEffect, useState, type FormEvent } from "react";
import { agentName, defaultAgent, type AgentBinding, type AgentDefinition } from "../../lib/agents";
import { api, errorMessage, GatewayError, jsonBody } from "../../lib/gateway";
import { StudioHeader } from "../workbench/StudioHeader";
import { Icon } from "../workbench/Symbol";
import { CoreProfile } from "./CoreProfile";
import { MemoryGraph } from "./MemoryGraph";
import type { InspectMemory } from "./MemoryUses";
import { applyTime, initialTime, kindLabels, MemoryCard, MemoryTimeline, type Kind, type MemoryItem, type Scope } from "./MemoryTimeline";
import "./memory.css";

type AgentOption = { id: string; label: string };
const filters = [["", "All"], ["SEMANTIC", "Semantic"], ["PROCEDURAL", "Procedural"]] as const;

export function MemoryStudio({ bindings, definitions, onDock, onInspect }: {
  bindings: AgentBinding[];
  definitions: AgentDefinition[];
  onDock: () => void;
  onInspect: InspectMemory;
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
          <MemoryBank agents={agents} revision={revision} onChange={refreshMemory} notify={notify} onInspect={onInspect} />
        </div>
        <MemoryGraph revision={revision} consolidating={consolidating} onConsolidate={() => void consolidate()} consolidationError={problem} />
      </div>
      <div className="memory-toast-area" role="status" aria-live="polite">
        {toast && <span className="memory-toast"><Icon name="check" size={17} /> {toast.message}</span>}
      </div>
    </main>
  );
}

function MemoryBank({ agents, revision, onChange, notify, onInspect }: {
  agents: AgentOption[];
  onInspect: InspectMemory;
  revision: number;
  onChange: () => void;
  notify: (message: string) => void;
}) {
  const [items, setItems] = useState<MemoryItem[]>([]);
  const [query, setQuery] = useState("");
  const [sourceTitle, setSourceTitle] = useState("");
  const [kind, setKind] = useState<Kind | "">("");
  const [time, setTime] = useState(initialTime);
  const [evidenceAvailable, setEvidenceAvailable] = useState(false);
  const [loading, setLoading] = useState(true);
  const [loadError, setLoadError] = useState("");
  const [actionError, setActionError] = useState("");
  const [composer, setComposer] = useState(false);
  const [saving, setSaving] = useState<string>();
  const [retry, setRetry] = useState(0);
  const title = sourceTitle.trim();
  const filtered = !!query.trim() || !!title || !!kind || time.preset !== "any";
  const params = new URLSearchParams({ q: query.trim(), kind });
  if (title) params.set("source_title", title);
  const problem = new TextEncoder().encode(title).length > 256
    ? "Use up to 256 UTF-8 bytes for the source title." : applyTime(params, time);
  const search = params.toString();

  useEffect(() => {
    if (problem) return;
    const controller = new AbortController();
    setLoading(true);
    setLoadError("");
    const timer = window.setTimeout(() => {
      api<{ items: MemoryItem[] | null; evidence_time_available: boolean }>("/memory/items?" + search, { signal: controller.signal }).then(result => {
        if (controller.signal.aborted) return;
        if (typeof result.evidence_time_available !== "boolean" && (time.history || time.preset !== "any")) {
          setLoadError("This server does not support time or history filters.");
          return;
        }
        setEvidenceAvailable(result.evidence_time_available === true);
        setItems(result.items ?? []);
      }).catch(err => {
        if (!controller.signal.aborted) setLoadError(errorMessage(err));
      }).finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });
    }, query || title ? 250 : 0);
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [query, title, search, problem, time.history, time.preset, revision, retry]);

  async function correct(item: MemoryItem, fact: string) {
    if (!item.revision || item.superseded_at || saving) return;
    setSaving(item.id);
    setActionError("");
    try {
      const next = await api<MemoryItem>("/memory/items/" + encodeURIComponent(item.id) + "/correct", {
        ...jsonBody({ expected_revision: item.revision, fact }), redirect: "error",
      });
      if (!next.revision || !next.id || next.id === item.id || next.fact !== fact ||
          next.scope !== item.scope || next.agent_id !== item.agent_id || next.kind !== item.kind || next.superseded_at) {
        throw new Error("Could not verify this correction. Reload your memories.");
      }
      onChange();
      notify("Memory corrected. Previous sources are in history.");
    } catch (err) {
      if (err instanceof GatewayError && [404, 409].includes(err.status)) {
        setActionError("This memory changed elsewhere. Review the updated list before editing.");
        onChange();
      } else {
        setActionError(errorMessage(err));
      }
    } finally {
      setSaving(undefined);
    }
  }

  async function remove(id: string, historical: boolean) {
    if (saving) return;
    setSaving(id);
    setActionError("");
    try {
      const path = "/memory/items/" + encodeURIComponent(id) + (historical ? "?history=true" : "");
      await api<void>(path, { method: "DELETE", redirect: "error" });
      onChange();
      notify(historical ? "Previous version and its merged copies removed." : "Memory and merged copies removed from recall.");
    } catch (err) {
      setActionError(errorMessage(err));
      if (err instanceof GatewayError && err.status === 404) onChange();
    } finally {
      setSaving(undefined);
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
        setTime(initialTime);
        setQuery("");
        setSourceTitle("");
        setComposer(false);
        onChange();
        notify("Memory added.");
      }} />}
      <div className="memory-search-fields">
        <label className="studio-field memory-search">
          <span>Search memories</span>
          <div><Icon name="search" size={16} /><input type="search" value={query} onChange={event => setQuery(event.target.value)} placeholder="Fact, procedure or agent" /></div>
        </label>
        <label className="studio-field">
          <span>Source title</span>
          <input type="search" value={sourceTitle} onChange={event => setSourceTitle(event.target.value)} placeholder="Document or recording" />
        </label>
      </div>
      <div className="memory-kind-controls" role="group" aria-label="Filter by memory kind">
        {filters.map(([value, label]) => (
          <button key={value} className="studio-button" type="button" aria-pressed={kind === value} onClick={() => setKind(value)}>{label}</button>
        ))}
      </div>
      <MemoryTimeline filter={time} evidenceAvailable={evidenceAvailable} onChange={setTime} />
      {actionError && <p className="memory-error" role="alert">{actionError}</p>}
      <div className="memory-bank-list" aria-busy={!problem && loading} role="region" aria-label="Memory results" tabIndex={!problem && !loading && items.length > 0 ? 0 : undefined}>
        {problem ? <p className="memory-error" role="alert">{problem}</p> : loading ? <p className="memory-empty" role="status">Loading memories…</p> : loadError ? (
          <div className="memory-empty">
            <p className="memory-error" role="alert">{loadError}</p>
            <button className="studio-button" type="button" onClick={() => setRetry(value => value + 1)}>Retry memories</button>
          </div>
        ) : items.length ? (
          <ul>
            {items.map(item => (
              <MemoryCard key={item.id} item={item} saving={saving} remove={remove} correct={correct} onInspect={onInspect}
                previousID={items.find(prior => prior.corrected && prior.superseded_by_id === item.id)?.id}
                replacementVisible={!!item.superseded_by_id && items.some(next => next.id === item.superseded_by_id)} />
            ))}
            {items.length >= 50 && <li className="memory-limit">Showing the first 50 results. Narrow the query or date range to find older memories.</li>}
          </ul>
        ) : (
          <div className="memory-empty">
            <Icon name="database" size={24} />
            <strong>{filtered ? "No matching memories" : "Your memory bank is empty"}</strong>
            <p>{filtered ? "Try a different search or filter." : "Add a fact or procedure you want your agents to remember."}</p>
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
