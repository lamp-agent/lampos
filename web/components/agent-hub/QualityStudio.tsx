import { useCallback, useEffect, useRef, useState } from "react";
import { ArrowUpRight, Beaker, ChevronRight, Play, RefreshCw } from "lucide-react";
import { agentPath } from "../../lib/agents";
import { api, jsonBody } from "../../lib/gateway";
import { active, creatorError, dateLabel, fingerprint, listSuites, loadSuite, suiteLabel, withOperation, type Job, type PublishedSuite, type Suite } from "./quality";
import { RunEvidence } from "./RunEvidence";
import { SuiteEditor } from "./SuiteEditor";
import type { OfflineTool } from "./offlineTools";
import { diagnosticOnly, distinctConversationHelp } from "./creatorSignals";

function validJob(job: Job, agent: string) {
  return job?.agent_id === agent && !!job.job_id && !!job.suite_sha256 && job.agent_version > 0 && job.suite_version > 0 &&
    job.total > 0 && job.total <= 32 && job.completed >= 0 && job.completed <= job.total;
}

// Job detail and the history list are fetched independently. Preserve the
// monotonic committed prefix when one request finishes after a newer one.
function newer(previous: Job | undefined, next: Job): Job {
  return previous && (!active(previous) || previous.completed > next.completed ||
    (previous.status === "RUNNING" && next.status === "QUEUED")) ? previous : next;
}

export function QualityStudio({ agent, version, tools, onEvolve, onApps }: {
  agent: string; version: number; tools: OfflineTool[]; onEvolve: (suite: Suite) => void; onApps: () => void;
}) {
  const path = agentPath(agent);
  const [signal, setSignal] = useState<AbortSignal>();
  const [suites, setSuites] = useState<Suite[]>();
  const [jobs, setJobs] = useState<Job[]>([]);
  const [selectedId, selectJob] = useState("");
  const [selectedSet, selectSet] = useState(0);
  const [draft, setDraft] = useState<PublishedSuite>();
  const [edit, setEdit] = useState(false);
  const [loading, setLoading] = useState(false);
  const [cancelID, setCancelID] = useState("");
  const [error, setError] = useState("");
  const [jobError, setJobError] = useState("");
  const [refresh, setRefresh] = useState(0);
  const [poll, setPoll] = useState(0);
  const pending = useRef(null);
  const submitting = useRef(false);
  const latest = suites?.[0];
  const chosen = suites?.find(s => s.version === selectedSet) || latest;
  const selected = jobs.find(j => j.job_id === selectedId) || jobs[0];
  const running = jobs.find(active);
  const mergeProgress = useCallback((report: Job) => {
    const { cases: _cases, ...summary } = report;
    setJobs(previous => previous.map(item => item.job_id === report.job_id ? newer(item,summary) : item));
  }, []);

  useEffect(() => {
    const c = new AbortController(); setSignal(c.signal);
    return () => c.abort();
  }, []);
  useEffect(() => {
    const c = new AbortController();
    setError(""); setSuites(undefined);
    void listSuites(path,c.signal).then(rows => { if (!c.signal.aborted) setSuites(rows); })
      .catch(e => { if (!c.signal.aborted) setError(creatorError(e)); });
    return () => c.abort();
  }, [path, refresh]);
  useEffect(() => {
    const c = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    const read = async () => {
      try {
        const { items } = await api<{ items: Job[] | null }>(path + "/eval-jobs", { signal: c.signal });
        if (c.signal.aborted) return;
        const rows = items === null ? [] : items;
        if (!Array.isArray(rows) || rows.some(job => !validJob(job,agent))) throw new Error("Could not verify the evaluation history.");
        setJobs(previous => rows.map(row => newer(previous.find(old => old.job_id === row.job_id),row))
          .sort((a,b) => b.created_at.localeCompare(a.created_at))); setJobError("");
        if (rows.some(active)) timer = setTimeout(() => void read(), 2500);
      } catch (e) {
        if (!c.signal.aborted) { setJobError(creatorError(e)); setJobs([]); }
      }
    };
    void read();
    return () => { c.abort(); clearTimeout(timer); };
  }, [agent, path, refresh, poll]);

  async function openEditor() {
    if (!signal || loading || signal.aborted) return;
    setLoading(true); setError("");
    try {
      const value = chosen ? await loadSuite(path,chosen,signal) : undefined;
      if (!signal.aborted) { setDraft(value); setEdit(true); }
    } catch (e) { if (!signal.aborted) setError(creatorError(e)); }
    finally { if (!signal.aborted) setLoading(false); }
  }

  async function mutate(cancelID?: string) {
    if (!signal || signal.aborted || submitting.current || !chosen || (!cancelID && running)) return;
    submitting.current = true; setLoading(true); setError("");
    try {
      if (cancelID) {
        await api(path + "/eval-jobs/" + encodeURIComponent(cancelID), { method:"DELETE", signal });
      } else {
        const body = withOperation(pending, { agent_version: version, suite_version: chosen.version, suite_sha256: chosen.sha256 });
        const job = await api<Job>(path + "/eval-jobs", { ...jsonBody(body), signal });
        if (!validJob(job,agent) || job.agent_version !== version || job.suite_version !== chosen.version || job.suite_sha256 !== chosen.sha256) {
          throw new Error("The returned evaluation does not match your selection. Refresh to verify before retrying.");
        }
        if (!signal.aborted) {
          pending.current = null; selectJob(job.job_id);
          setJobs(prev => [job,...prev.filter(other => other.job_id !== job.job_id)]);
        }
      }
      if (!signal.aborted) { setCancelID(""); setPoll(i => i+1); }
    } catch (e) { if (!signal.aborted) setError(creatorError(e)); }
    finally { submitting.current = false; if (!signal.aborted) setLoading(false); }
  }

  if (edit && signal) return <section className="creator-studio" aria-label="Quality Studio">
    <SuiteEditor path={path} initial={draft?.cases || []} tools={tools} latest={latest?.version || 0} locked={!!running} signal={signal}
      onCancel={() => {setEdit(false);setRefresh(n=>n+1);}}
      onSaved={value => {setEdit(false);selectSet(value.version);setRefresh(n=>n+1);}}/>
  </section>;
  return <section className="creator-studio" aria-label="Quality Studio">
    <div className="studio-line"><h3>Quality Studio</h3>
      <button className="text-btn" disabled={loading} onClick={() => setRefresh(n=>n+1)}><RefreshCw size={14}/> Refresh tests</button></div>
    {error && <p role="alert" className="error">{error}</p>}
    {!suites && !error && <p role="status">Checking test sets…</p>}
    {suites && (!chosen ? <div className="studio-intro">
      <Beaker size={23}/>
      <h3>What does a good answer look like?</h3>
      <p>Check replies, tool calls and when your agent should send a briefing or stay silent. Rerun the same cases after a change to see what improved.</p>
      <button className="primary" disabled={loading} onClick={() => void openEditor()}>Create test set<ChevronRight size={15}/></button>
    </div> : <div className="studio-config">
      <div className="studio-line">
        <label>Test set<select aria-label="Test set" value={chosen.version} disabled={loading} onChange={e => selectSet(Number(e.target.value))}>
          {suites.map(s => <option key={s.version} value={s.version}>{suiteLabel(s)}{s === latest ? " · Latest" : ""}</option>)}
        </select></label>
        <button className="secondary" disabled={loading} onClick={() => void openEditor()}>{chosen === latest ? "Review and edit" : "Copy to draft"}</button>
      </div>
      <small>{dateLabel(chosen.created_at)} · {fingerprint(chosen.sha256)}</small>
      {diagnosticOnly(chosen) && <div className="studio-signal" role="note" aria-label="Diagnostic only">
        <strong>One distinct conversation</strong>
        <p>You can evaluate this version. Evolution Lab can only check the baseline with this set. {distinctConversationHelp}</p>
      </div>}
      <p>Run {chosen.case_count} {chosen.case_count === 1 ? "case" : "cases"} against agent v{version} in isolated sessions. Business tools use simulated results. Event briefings never send real notifications. All turns count toward billing.</p>
      <div className="studio-line">
        <button className="primary" disabled={loading || !!running || !!jobError} onClick={() => void mutate()}><Play size={14}/> Run evaluation</button>
        {running && running.job_id !== cancelID && <button disabled={loading} className="text-btn" onClick={() => setCancelID(running.job_id)}>Cancel evaluation</button>}
      </div>
      {running && running.job_id === cancelID && <div className="studio-confirm">
        <p>Stop the active run on agent v{running.agent_version}, set v{running.suite_version}? Completed calls may still be billed.</p>
        <button disabled={loading} className="secondary" onClick={() => void mutate(running.job_id)}>Stop run</button>
        <button disabled={loading} className="text-btn" onClick={() => setCancelID("")}>Keep running</button>
      </div>}
      {running?.status === "QUEUED" && <p role="status">Queued. An evaluation worker must be online to start this run.</p>}
    </div>)}
    {jobError && <p role="alert" className="error">Evaluation runs · {jobError}</p>}
    {selected && <RunEvidence key={selected.job_id} path={path} jobs={jobs} job={selected} select={selectJob} onProgress={mergeProgress}/>}
    {latest && <div className="studio-next">
      <div><strong>Next steps</strong><p>Evolution Lab uses the latest published set, v{latest.version}.
        {diagnosticOnly(latest) && " Automatic campaigns from business feedback need at least two distinct conversations."}</p></div>
      <div className="agent-actions">
        <button className="secondary" onClick={() => onEvolve(latest)}>Review in Evolution Lab <ArrowUpRight size={14}/></button>
        <button className="text-btn" onClick={onApps}>Manage business apps <ArrowUpRight size={14}/></button>
      </div>
    </div>}
  </section>;
}
