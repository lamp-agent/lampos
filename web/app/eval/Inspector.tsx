"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { api, errorMessage, hasLogin, signOut } from "../../lib/gateway";
import { Login } from "../../components/workbench/Login";
import { Brand, Icon } from "../../components/workbench/Symbol";
import { ThemeToggle } from "../../components/workbench/ThemeToggle";
import { Failures } from "./Failures";
import { agentLabel, Differences, executionLabel, MetricsTable, ModelEvidence, OperationsTable, TrackBreakdown, sameCohort, sourceName, stamp, type Detail, type Row, type Summary } from "./metrics";

const pageSize = 12;
interface Suite { id: string; name: string }

function useReport(id: string) {
  const [report, setReport] = useState<Detail | null>(null);
  const [error, setError] = useState("");
  const [attempt, setAttempt] = useState(0);
  useEffect(() => {
    const req = new AbortController();
    setError(""); setReport(null);
    if (id) void api<Detail>("/eval/runs/" + encodeURIComponent(id), { signal: req.signal })
      .then(report => { if (!req.signal.aborted) setReport(report); })
      .catch(err => { if (!req.signal.aborted) setError(errorMessage(err)); });
    return () => req.abort();
  }, [id, attempt]);
  return { report: report?.id === id ? report : null, error, retry: () => setAttempt(i => i + 1) };
}

function LoadError({ message, retry }: { message: string; retry: () => void }) {
  return <p role="alert" className="error">{message} <button className="text-btn" onClick={retry}>Retry</button></p>;
}

function RunPanel({ run, runs }: { run: Summary; runs: Summary[] }) {
  const [tab, setTab] = useState<"report" | "rank">("report");
  const [reference, setReference] = useState("");
  const current = useReport(run.id);
  const baseline = useReport(reference);
  const cohort = runs.filter(other => !other.incomplete_reason && (other.id === run.id || sameCohort(run, other)));
  const choices = cohort.filter(other => other.id !== run.id);
  const rows: Row[] = run.variants.map(entry => ({ run, entry, tag: reference ? "Selected" : "" }));
  const second = choices.find(r => r.id === reference);
  if (second) rows.push(...second.variants.map(entry => ({ run: second, entry, tag: "Reference" })));

  return <>
    <header className="ev-report-head"><div><span className="ev-source">{sourceName(run.source)}</span><h2>{run.suite}</h2>
      <p>{agentLabel(run)}<span>·</span><time dateTime={run.started_at}>{stamp(run.started_at)}</time><span>·</span>{run.k} {run.k === 1 ? "trial" : "trials"} per case</p>
      <p className="ev-run-mode">{executionLabel(run)}</p>
      {run.incomplete_reason && <p><strong>Incomplete run</strong> · {run.incomplete_reason === "run_interrupted" ? "Execution was interrupted." : "Cassette validation failed."}</p>}</div>
      <details className="ev-ids"><summary>Run details</summary><dl><dt>Run ID</dt><dd>{run.id}</dd><dt>Dataset SHA-256</dt><dd>{run.dataset_sha256 || "Unavailable"}</dd><dt>Finished</dt><dd>{stamp(run.finished_at)}</dd></dl></details></header>
    <div className="ev-tabs" role="group" aria-label="Report view">
      <button aria-pressed={tab === "report"} onClick={() => setTab("report")}>Run report</button>
      <button disabled={!!run.incomplete_reason} aria-pressed={tab === "rank"} onClick={() => setTab("rank")}>Suite leaderboard</button>
    </div>
    {tab === "rank" ? <Leaderboard cohort={cohort}/> : <>
      <section className="ev-section"><div className="ev-section-heading"><div><h2>{run.incomplete_reason ? "Recorded variant metrics" : "Variant comparison"}</h2>
        <p>{run.variants.length} {run.variants.length === 1 ? "variant" : "variants"} · k = {run.k}</p></div>
        {!run.incomplete_reason && <label className="ev-select">Compare with run<select value={reference} onChange={e => setReference(e.target.value)}>
          <option value="">No reference</option>{choices.map(other => <option key={other.id} value={other.id}>{agentLabel(other)} · {stamp(other.started_at)} · {other.id.slice(0, 8)}</option>)}</select></label>}</div>
        {run.incomplete_reason ? <p className="ev-reference-note">Only completed runs qualify for comparison and ranking.</p> : choices.length === 0 && <p className="ev-reference-note">Reference runs must share the suite, dataset fingerprint, k, execution mode, cassette mode and fault settings.</p>}
        <MetricsTable rows={rows}/>
        <OperationsTable rows={rows}/>
        {current.report && <ModelEvidence report={current.report}/>}
        {reference && baseline.error && <LoadError message={baseline.error} retry={baseline.retry}/>}
        {reference && !baseline.report && !baseline.error && <p role="status" className="muted">Loading reference…</p>}
        {current.report && baseline.report && <Differences current={current.report} reference={baseline.report}/>}
      </section>
      <TrackBreakdown rows={rows}/>
      {current.error ? <LoadError message={current.error} retry={current.retry}/> : current.report ? <Failures report={current.report}/> : <p role="status" className="muted">Loading trials…</p>}
    </>}
  </>;
}

function Leaderboard({ cohort }: { cohort: Summary[] }) {
  const [agent, setAgent] = useState("");
  const agents = [...new Set(cohort.map(agentLabel))].sort();
  const rows: Row[] = cohort.filter(run => !agent || agentLabel(run) === agent).flatMap(run => run.variants.map(entry => ({ run, entry })));
  const score = (r: Row) => {
    const m = r.entry.metrics;
    return m.cases > 0 && m.scored_cases === m.cases && m.pass_at_1 != null ? m.pass_at_1 : -1;
  };
  rows.sort((a, b) => score(b) - score(a) || b.run.started_at.localeCompare(a.run.started_at) || a.entry.variant.name.localeCompare(b.entry.variant.name));
  for (let i = 0; i < rows.length && score(rows[i]) >= 0; i++) {
    rows[i].rank = i > 0 && score(rows[i - 1]) === score(rows[i]) ? rows[i - 1].rank : i + 1;
  }
  return <section className="ev-section"><div className="ev-section-heading"><div><h2>Suite leaderboard</h2>
      <p>Pass@1 across {cohort.length} matching loaded {cohort.length === 1 ? "run" : "runs"}. Ranking requires all cases to be scored.</p></div>
      {agents.length > 1 && <label className="ev-select">Agent revision<select value={agent} onChange={e=>setAgent(e.target.value)}>
        <option value="">All Agent revisions</option>{agents.map(name=><option key={name}>{name}</option>)}</select></label>}</div><MetricsTable rows={rows} ranked/><OperationsTable rows={rows}/></section>;
}

function Workspace() {
  const [runs, setRuns] = useState<Summary[]>([]);
  const [suites, setSuites] = useState<Suite[]>([]);
  const [selected, setSelected] = useState("");
  const [filter, setFilter] = useState("");
  const [busy, setBusy] = useState(true);
  const [more, setMore] = useState(false);
  const [error, setError] = useState("");
  const [suiteError, setSuiteError] = useState("");
  const [failedCursor, setFailedCursor] = useState("");
  const pending = useRef<AbortController | null>(null);
  const load = useCallback(async (before = "") => {
    pending.current?.abort();
    const req = new AbortController(); pending.current = req;
    setError(""); setBusy(true);
    try {
      const q = new URLSearchParams({ limit: String(pageSize) });
      if (before) q.set("before", before);
      const items = await api<Summary[]>("/eval/runs?" + q, { signal: req.signal });
      if (req.signal.aborted) return;
      setRuns(prev => before ? [...prev, ...items.filter(r => !prev.some(p => p.id === r.id))] : items);
      setMore(items.length === pageSize);
      if (!before) setSelected(id => items.some(r => r.id === id) ? id : items[0]?.id || "");
    } catch (err) { if (!req.signal.aborted) { setFailedCursor(before); setError(errorMessage(err)); } }
    finally { if (!req.signal.aborted) setBusy(false); }
  }, []);
  useEffect(() => {
    const req = new AbortController();
    void load();
    void api<Suite[]>("/eval/suites", { signal: req.signal }).then(s => { if (!req.signal.aborted) setSuites(s); })
      .catch(err => { if (!req.signal.aborted) setSuiteError(errorMessage(err)); });
    return () => { req.abort(); pending.current?.abort(); };
  }, [load]);
  const filtered = runs.filter(r => !filter || r.suite === filter);
  const active = filtered.find(r => r.id === selected) || filtered[0];
  const options = new Map(suites.map(s => [s.id, s.name]));
  for (const r of runs) if (!options.has(r.suite)) options.set(r.suite, r.suite);

  return <main className="ev-shell"><header className="ev-bar"><Brand/><nav aria-label="Workspace navigation"><a href="/">Workspace</a><a href="/eval" aria-current="page">Evaluations</a></nav>
    <div className="ev-bar-actions"><ThemeToggle compact/><button className="icon-btn" title="Sign out" aria-label="Sign out" onClick={signOut}><Icon name="exit"/></button></div></header>
    <div className="ev-body"><div className="ev-heading"><h1>Evaluation inspector</h1><button className="secondary" disabled={busy} onClick={() => void load()}>Refresh</button></div>
      <div className="ev-grid"><aside className="ev-side" aria-label="Run history"><h2>Run history</h2>
        <label className="ev-select">Suite<select value={filter} onChange={e => setFilter(e.target.value)}><option value="">All suites</option>
          {[...options].map(([id, name]) => <option key={id} value={id}>{name || id}</option>)}</select></label>
        {suiteError && <p className="error" role="alert">{suiteError}</p>}
        <ul>{filtered.map(r => <li key={r.id}><button data-run-id={r.id} aria-current={r.id === active?.id ? "true" : undefined} onClick={() => setSelected(r.id)}>
          <strong>{r.suite}</strong><span>{agentLabel(r)}</span><span>{stamp(r.started_at)}</span><small>{r.id.slice(0, 8)} · {sourceName(r.source)}{r.incomplete_reason && " · Incomplete"}</small></button></li>)}</ul>
        {!filtered.length && !busy && !error && <p className="muted">No {filter ? "loaded " : ""}runs{filter ? " for this suite" : " yet"}.</p>}
        {error && <LoadError message={error} retry={() => void load(failedCursor)}/>}
        {busy && <p className="muted" role="status">Loading runs…</p>}
        {more && <button className="secondary ev-more" disabled={busy} onClick={() => void load(runs[runs.length - 1].id)}>Load older runs</button>}
      </aside><div className="ev-main">{active ? <RunPanel key={active.id} run={active} runs={runs}/> : !busy && !error && <section className="ev-empty">
        <Icon name="stack" size={32}/><h2>No report selected</h2><p>Run a benchmark with <code>lamp-eval run</code> or import a report to inspect its results.</p></section>}</div></div></div>
  </main>;
}

export function Inspector() {
  const [authenticated, setAuthenticated] = useState<boolean | null>(null);
  useEffect(() => {
    const ended = () => setAuthenticated(false);
    window.addEventListener("lamp:signed-out", ended); setAuthenticated(hasLogin());
    return () => window.removeEventListener("lamp:signed-out", ended);
  }, []);
  if (authenticated === null) return <main className="loading"><Brand/><p>Opening evaluations…</p></main>;
  if (!authenticated) return <Login onLogin={async () => { setAuthenticated(hasLogin()); }}/>;
  return <Workspace/>;
}
