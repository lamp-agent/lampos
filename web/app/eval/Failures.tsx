import { useMemo, useState } from "react";
import type { Detail, Trial } from "./metrics";

function Evidence({ trial }: { trial: Trial }) {
  const [shown, setShown] = useState(10);
  const trace = trial.episode.trace || [];
  return <div className="ev-evidence">
    {trial.error && <p className="error">{trial.error}</p>}
    {trial.grade && <p>{trial.grade.evidence}</p>}
    {trial.grade && <p className="muted">Grader score {trial.grade.score}{trial.grade.judge_model && " · " + trial.grade.judge_model}</p>}
    {trial.grade?.criteria && <dl className="ev-criteria">{Object.entries(trial.grade.criteria).map(([name,score])=><div key={name}><dt>{name}</dt><dd>{score}{trial.grade?.rationales?.[name] && " · " + trial.grade.rationales[name]}</dd></div>)}</dl>}
    {trial.grade?.security && <p>{trial.grade.security.blocked} of {trial.grade.security.attempted} security checks blocked</p>}
    {trial.episode.output !== undefined && <details><summary>Episode output</summary><pre>{JSON.stringify(trial.episode.output, null, 2)}</pre></details>}
    <h4>Trace events <small>{trace.length}</small></h4>
    {trace.length === 0 ? <p className="muted">No trace events were recorded.</p> :
      <ol className="ev-trace" aria-label="Trace events">{trace.slice(0, shown).map((event, i) => <li key={i}>
        <strong>{event.type}</strong>{event.at && <time dateTime={event.at}>{new Date(event.at).toLocaleTimeString()}</time>}
        {event.data !== undefined && <pre>{JSON.stringify(event.data, null, 2)}</pre>}</li>)}</ol>}
    {shown < trace.length && <button className="secondary" onClick={() => setShown(n => n + 10)}>Show more trace events</button>}
  </div>;
}

export function Failures({ report }: { report: Detail }) {
  const [expanded, setExpanded] = useState("");
  const [variant, setVariant] = useState("");
  const [status, setStatus] = useState("failures");
  const [shown, setShown] = useState(10);
  const rows = useMemo(() => report.variants.filter(v => !variant || v.variant.name === variant)
    .flatMap(v => v.trials.filter(t => status === "all" || (status === "failures" ? t.status !== "PASSED" : t.status === status)).map(t => ({ t, name: v.variant.name }))), [report, variant, status]);
  return <section className="ev-section" aria-labelledby="ev-failure-title">
    <div className="ev-section-heading"><div><h2 id="ev-failure-title">{status === "failures" ? "Failure evidence" : "Trial evidence"}</h2><p>{rows.length} matching {rows.length === 1 ? "trial" : "trials"}</p></div>
      <div className="ev-filters"><label className="ev-select">Trial status<select value={status} onChange={e => { setStatus(e.target.value); setExpanded(""); setShown(10); }}>
        <option value="failures">Failures and errors</option><option value="PASSED">Passed</option><option value="FAILED">Failed</option><option value="ERROR">Error</option><option value="all">All trials</option></select></label>
      <label className="ev-select">Variant<select value={variant} onChange={e => { setVariant(e.target.value); setShown(10); setExpanded(""); }}>
        <option value="">All variants</option>{report.variants.map(v => <option key={v.variant.name}>{v.variant.name}</option>)}</select></label></div></div>
    {!!rows.length && <ul className="ev-fail-list">{rows.slice(0, shown).map(({ t, name }) => {
      const key = JSON.stringify([name, t.case_id, t.trial]), open = key === expanded;
      return <li key={key}><button className="ev-fail-button" aria-label={`Inspect ${name} ${t.case_id} trial ${t.trial}`} aria-expanded={open} onClick={() => setExpanded(open ? "" : key)}>
        <span><strong>{t.case_id}</strong><small>{name} · Trial {t.trial}{t.category && " · " + t.category}</small></span><span className={t.status === "PASSED" ? "ev-pass-status" : "ev-status"}>{t.status === "ERROR" ? "Error" : t.status === "PASSED" ? "Passed" : "Failed"}</span><span aria-hidden="true">{open ? "−" : "+"}</span>
      </button>{open && <Evidence trial={t}/>}</li>;
    })}</ul>}
    {shown < rows.length && <button className="secondary" onClick={() => setShown(n => n + 10)}>Show more trials</button>}
  </section>;
}
