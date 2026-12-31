import { useEffect, useRef, useState } from "react";
import { agentPath } from "../../lib/agents";
import { api, errorMessage, GatewayError, jsonBody, type Session } from "../../lib/gateway";
import { fingerprint, listSuites, suiteLabel, type Suite } from "./quality";
import { CanaryBriefings } from "./CanaryBriefings";
import { outcomeLabels, outcomeProgress, type BusinessOutcomes } from "./businessState";
import type { BriefingTrial } from "./eventMetrics";
import { diagnosticOnly, diagnosisReason, distinctConversationHelp, explainOutcome, feedbackBreakdown, feedbackDiagnosis, feedbackLabel, liveFeedbackRows, type FeedbackReasons, type FeedbackTrial } from "./creatorSignals";

type Mode = "DISABLED" | "SUGGEST_ONLY" | "AUTO_CANARY";
type Policy = {
  enabled: boolean; mode: Mode; allowed_targets: string[];
  canary_traffic_pct: number; min_canary_runs: number; max_friction_rate_delta: number;
  statistical_gate?: boolean; max_generations?: number; max_canary_days?: number;
  signal_threshold?: number;
};
type Diff = {
  prompt_append?: string; prompt_guidance?: string; tool_guidance?: Record<string,string>; max_steps?: number; max_recent_turns?: number;
  tool_guidance_sections?: Record<string,string>;
  skill?: { name: string; description: string; guidance: string; reference?: string; transform?: string };
  browser_workflow?: { skill_name: string; target_domains: string[]; replaces_digest?: string };
};
type Workflow = {
  agent_id: string; candidate_version: number; lifecycle_state: string;
  skill_name: string; skill_digest: string; target_domains: string[];
  fast_success: number; dom_drift_fallback: number; fast_path_hit_rate: number | null;
};
type Score = {
  targeted_baseline: number; targeted_eval_score: number; anchor_baseline: number; anchor_eval_score: number;
  security_block_rate: number; token_delta_pct: number; latency_delta_pct: number; gate_verdict: string; reason?: string;
  candidate_tokens?: number; candidate_p95_latency_ms?: number;
  execution_status?: "GUIDANCE_ONLY" | "ISOLATED_TRANSFORM" | "FAILED"; execution_cases?: number;
};
type Candidate = { ordinal: number; candidate_version?: number; mutation_diff?: Diff; synthesized_skill_digests?: string[]; scorecard?: Score };
type Campaign = {
  agent_suite?: Suite;
  business_feedback_count?: number;
  business_feedback_reasons?: FeedbackReasons;
  campaign_id: string; agent_id: string; baseline_version: number; winning_version?: number; policy: Policy; rollout_status: string;
  diagnosis_summary?: string; reason?: string; candidates?: Candidate[]; created_at: string;
  trial?: {
    baseline_session_id?: string; candidate_session_id?: string; baseline_runs: number; candidate_runs: number;
    business_traffic?: boolean; feedback?: FeedbackTrial; briefings?: BriefingTrial; outcomes?: BusinessOutcomes;
    archived?: boolean; deadline?: string; enrollment_closed_at?: string;
  };
};
const labels: Record<string,string> = { PROMPT: "Prompt and tool guidance", SKILL_CRYSTALLIZATION: "Skills", HARNESS_TUNING: "Run limits" };
const states: Record<string,string> = { QUEUED: "Queued", RUNNING: "Evaluating", PENDING_APPROVAL: "Awaiting approval", CANARY_ACTIVE: "Canary active", PROMOTED: "Promoted", ROLLED_BACK: "Rolled back", REJECTED: "Rejected", FAILED: "Failed" };
const percent = (n: number) => Number.isFinite(n) ? n.toLocaleString(undefined,{style:"percent",maximumFractionDigits:1}) : "—";
const hasBriefings = (c: Campaign) => c.trial?.business_traffic === true && c.trial.briefings !== undefined;
const needsReview = (c: Campaign) => c.candidates?.some(candidate =>
  candidate.candidate_version === c.winning_version && candidate.scorecard?.execution_status === "GUIDANCE_ONLY"
);

const workflowStates: Record<string,string> = {
  CANDIDATE: "Candidate", CANARY: "Canary", ACTIVE: "Active",
  ARCHIVED: "Archived", REJECTED_BY_GATE: "Gate rejected", ROLLED_BACK: "Rolled back",
};

function WorkflowList({ rows }: { rows: Workflow[] | null | undefined }) {
  const [expanded,setExpanded]=useState(false);
  return <section className="evolution-workflows" aria-label="Crystallized Browser Workflows">
    <h3>Crystallized Browser Workflows</h3>
    {rows===undefined ? <p role="status" className="muted">Loading workflows…</p>
      : rows===null ? <p role="alert" className="error">Workflow statistics unavailable. Refresh to try again.</p>
      : !rows.length ? <p className="muted">No browser workflows yet.</p>
      : <>
        <p className="muted">Fast-path hit rate shows how often your workflow finished without falling back to interactive browsing.</p>
        {(expanded ? rows : rows.slice(0,3)).map(row=>{
          const total=row.fast_success+row.dom_drift_fallback;
          return <article key={row.skill_digest} className="evolution-workflow" aria-label={row.skill_name}>
            <div>
              <strong>{row.skill_name}</strong> <span className="version-tag">v{row.candidate_version} · {workflowStates[row.lifecycle_state] ?? row.lifecycle_state}</span>
              <small>Target domains</small>
              <ul className="capability-tags">{row.target_domains.map(domain=><li key={domain}>{domain}</li>)}</ul>
            </div>
            <div>
              <small>Fast-path hit rate</small>
              {row.fast_path_hit_rate===null ? <strong>No runs yet</strong> : <>
                <strong>{percent(row.fast_path_hit_rate)}</strong>
                <span> · {row.fast_success} of {total}</span>
                <small>{row.dom_drift_fallback} {row.dom_drift_fallback===1 ? "fallback" : "fallbacks"}</small>
              </>}
            </div>
          </article>;
        })}
        {rows.length>3 && <button className="text-btn" aria-expanded={expanded} onClick={()=>setExpanded(!expanded)}>
          {expanded ? "Show fewer workflows" : "Show all "+rows.length+" workflows"}
        </button>}
      </>}
  </section>;
}

function PolicyForm({ policy, busy, save }: { policy: Policy; busy: boolean; save: (policy: Policy) => void }) {
  const [mode,setMode] = useState<Mode>(policy.enabled ? policy.mode : "DISABLED");
  const [targets,setTargets] = useState<string[]>(policy.enabled ? policy.allowed_targets : ["PROMPT"]);
  return <form className="evolution-policy" onSubmit={event=>{
    event.preventDefault();
    const form = new FormData(event.currentTarget);
    if (mode==="DISABLED") { save({...policy,enabled:false,mode}); return; }
    const generations = Number(form.get("generations"));
    save({...policy,enabled:true,mode,allowed_targets:targets,canary_traffic_pct:Number(form.get("traffic")),
      min_canary_runs:Number(form.get("runs")),max_canary_days:Number(form.get("days")) || undefined,
      max_friction_rate_delta:Number(form.get("friction"))/100,
      statistical_gate:form.has("statistical"),max_generations:generations===1 && policy.max_generations===undefined ? undefined : generations});
  }}>
    <label>Evolution policy<select value={mode} disabled={busy} onChange={e=>setMode(e.target.value as Mode)}>
      <option value="DISABLED">Disabled</option><option value="SUGGEST_ONLY">Require approval</option><option value="AUTO_CANARY">Automatic canary</option>
    </select></label>
    {mode!=="DISABLED" && <>
      <p className="muted">On promotion, the winning prompt, skill and run-limit changes become this agent’s published blueprint.</p>
      <fieldset><legend>Allowed changes</legend>{Object.entries(labels).map(([target,label])=><label className="evolution-check" key={target}>
        <input type="checkbox" checked={targets.includes(target)} onChange={e=>setTargets(e.target.checked?[...targets,target]:targets.filter(t=>t!==target))}/>{label}
      </label>)}</fieldset>
      <div className="evolution-limits">
        <label>Canary traffic (%)<input name="traffic" type="number" required min={1} max={99} defaultValue={policy.canary_traffic_pct || 10}/></label>
        <label>Minimum runs per group<input name="runs" type="number" required min={1} max={1000000} defaultValue={policy.min_canary_runs || 20}/></label>
        <label>Rollback after (days)<input name="days" type="number" required min={0} max={365} defaultValue={policy.max_canary_days ?? (policy.enabled ? 0 : 30)}/><small>0 keeps the trial open</small></label>
        <label>Allowed friction increase (pp)<input name="friction" type="number" required min={0} max={100} step="any" defaultValue={policy.enabled ? policy.max_friction_rate_delta*100 : 5}/></label>
        <label>Candidate generations<input name="generations" type="number" required min={1} max={3} defaultValue={policy.max_generations || 1}/></label>
      </div>
      <label className="evolution-check"><input type="checkbox" name="statistical" defaultChecked={policy.statistical_gate ?? !policy.enabled}/>Use statistical rollout gate</label>
      <details className="studio-trigger-help">
        <summary>How business feedback starts a campaign</summary>
        <p>After {feedbackLabel(policy.signal_threshold) || "3 issue reports"} on eligible runs of the current version, an active app enrolled in canary testing can trigger a campaign automatically.</p>
        <p>Negative ratings, false alarms, missed briefings and incorrect briefing content count when the test set covers that kind of case. Reviews from a canary stay with that campaign.</p>
        <p>Install this agent and publish at least two distinct conversations in the latest test set. Evolution must be enabled and other campaigns must finish first. Each app can trigger one such campaign per 24 hours.</p>
        <p>Before generating candidates, new automatic campaigns check each reported issue against the baseline training cases. Incorrect answers, wrong tools, missed context, incomplete tasks and reviewed briefing errors must each be reproduced. Slow responses and unclassified reports count toward the trigger without requiring a matching failure.</p>
        <p lang="zh-CN">新建的自动演化任务会先用训练题验证基线。反馈涉及的答案错误、工具选择错误、遗漏上下文、任务未完成及经复核的误报、漏报或正文错误都要逐类复现，才会生成候选版本。响应慢和未分类反馈计入触发次数，作为改进提示，无需单独复现。</p>
        <p>New automatic campaigns check false alarms and missed briefings separately. For each reported type, the candidate must pass at least one training case where the baseline made the wrong decision to send or stay silent. All three attempts must pass the full case.</p>
        <p lang="zh-CN">新建的自动演化任务分别验证误报和漏报。每个被反馈的方向都要求候选版本在至少一道基线发送决策错误的训练题上，三次评测均整题通过（3/3）。</p>
        <p>For content errors reported outside a canary, the baseline must send a required briefing with incorrect content in training. The candidate must pass that entire case on all three attempts.</p>
        <p lang="zh-CN">试验外的简报正文差评须在训练题中复现。基线应发且已发，但正文有误。候选版本须在同一道题的三次评测中全部通过。</p>
        <p>Only counts of reports and reasons reach the campaign. Customer messages and identities stay out of the test set.</p>
      </details>
    </>}
    <button className="secondary" disabled={busy || (mode!=="DISABLED" && !targets.length)}>Save policy</button>
  </form>;
}

function PassRates({ label, baseline, candidate }: { label:string; baseline:number; candidate:number }) {
  return <div><dt>{label}</dt><dd>{percent(baseline)} → {percent(candidate)}
    {[baseline,candidate].every(n=>Number.isFinite(n) && n>=0 && n<=1) && <span className="campaign-rates" aria-hidden="true">
      <span style={{width:baseline*100+"%"}}/><span style={{width:candidate*100+"%"}}/>
    </span>}
  </dd></div>;
}

function CandidateDetail({ candidate, campaign }: { candidate: Candidate; campaign: Campaign }) {
  const d = candidate.mutation_diff;
  const s = candidate.scorecard;
  return <article className="evolution-candidate">
    <header className="evolution-lineage" aria-label="Version lineage">
      <span>v{campaign.baseline_version}</span><span aria-hidden="true">→</span>
      <strong>{candidate.candidate_version ? "v"+candidate.candidate_version : "Proposal "+candidate.ordinal}</strong>
      {campaign.winning_version===candidate.candidate_version && campaign.rollout_status==="CANARY_ACTIVE" && <span className="version-tag">Canary {campaign.policy.canary_traffic_pct}%</span>}
    </header>
    {s && <><dl className="evolution-scores">
      <PassRates label="Targeted pass^k" baseline={s.targeted_baseline} candidate={s.targeted_eval_score}/>
      <PassRates label="Anchor pass^k" baseline={s.anchor_baseline} candidate={s.anchor_eval_score}/>
      <div><dt>Security blocked</dt><dd>{percent(s.security_block_rate)}</dd></div>
      <div><dt>Arena gate</dt><dd>{s.execution_status==="GUIDANCE_ONLY" && s.gate_verdict==="PASSED" ? "Review only" : s.gate_verdict}</dd></div>
      {!!s.candidate_tokens && <div><dt>Candidate tokens</dt><dd>{s.candidate_tokens.toLocaleString()}</dd></div>}
      {!!s.candidate_p95_latency_ms && <div><dt>Candidate p95</dt><dd>{Math.round(s.candidate_p95_latency_ms).toLocaleString()} ms</dd></div>}
      {Number.isFinite(s.token_delta_pct) && <div><dt>Token change</dt><dd>{percent(s.token_delta_pct / 100)}</dd></div>}
      {Number.isFinite(s.latency_delta_pct) && <div><dt>Latency change</dt><dd>{percent(s.latency_delta_pct / 100)}</dd></div>}
    </dl>{s.reason && <p>{explainOutcome(s.reason)}</p>}</>}
    {s?.execution_status==="ISOLATED_TRANSFORM" && <p>Isolated transform tests passed on the pinned bundle · {s.execution_cases} cases</p>}
    {s?.execution_status==="GUIDANCE_ONLY" && <p>Only the text guidance was evaluated. An isolated execution check is required before rollout.</p>}
    {d?.prompt_append && <details><summary>Prompt addition</summary><pre className="evolution-add">{d.prompt_append}</pre></details>}
    {d?.prompt_guidance !== undefined && <details><summary>Editable prompt section</summary>
      {d.prompt_guidance ? <pre className="evolution-add">{d.prompt_guidance}</pre> : <p>Remove the optional guidance section.</p>}
    </details>}
    {d?.browser_workflow && <details>
      <summary>Browser workflow · {d.browser_workflow.skill_name}</summary>
      <p>Target domains · {d.browser_workflow.target_domains.join(", ")}</p>
      {d.browser_workflow.replaces_digest && <p>Replaces <code className="evolution-digest">{d.browser_workflow.replaces_digest}</code></p>}
      {candidate.synthesized_skill_digests?.map(id=><code className="evolution-digest" key={id}>{id}</code>)}
    </details>}
    {d?.skill && <details><summary>Skill change · {d.skill.name}</summary><p>{d.skill.description}</p><pre className="evolution-add">{d.skill.guidance}</pre>
      {d.skill.reference && <pre>{d.skill.reference}</pre>}{d.skill.transform && <p>Local transform · <code>{d.skill.transform}</code></p>}
      {candidate.synthesized_skill_digests?.map(id=><code className="evolution-digest" key={id}>{id}</code>)}</details>}
    {d?.tool_guidance && Object.entries(d.tool_guidance).map(([tool,guide])=><details key={tool}><summary>Tool guidance · {tool}</summary><pre className="evolution-add">{guide}</pre></details>)}
    {d?.tool_guidance_sections && Object.entries(d.tool_guidance_sections).map(([tool,guide])=><details key={tool}>
      <summary>Generated tool guidance · {tool}</summary>
      {guide ? <><p>Keep the original description and use this guidance.</p><pre className="evolution-add">{guide}</pre></>
        : <p>Remove generated guidance and keep the original description.</p>}
    </details>)}
    {d?.max_steps!==undefined && <p>New step limit · {d.max_steps}</p>}
    {d?.max_recent_turns!==undefined && <p>New history window · {d.max_recent_turns} turns</p>}
  </article>;
}

function CampaignDiagnosis({ campaign }: { campaign: Campaign }) {
  const gap = feedbackDiagnosis(campaign);
  if (gap) return <div className="studio-signal" role="note" aria-label={gap.label}>
    <strong>{gap.title} · <span lang="zh-CN">{gap.translation}</span></strong>
    {gap.summary && <p>{gap.summary}</p>}
    <p>{gap.en}</p>
    <p lang="zh-CN">{gap.zh}</p>
  </div>;
  return <>
    {campaign.diagnosis_summary && <p>{campaign.diagnosis_summary}</p>}
    {campaign.reason && <p>{explainOutcome(campaign.reason)}</p>}
  </>;
}

function RatingRate({ count, runs, empty = "No runs" }: { count: number; runs: number; empty?: string }) {
  if (!runs) return <td>{empty}</td>;
  const rate = count / runs;
  return <td>{count && rate < 0.001 ? "<0.1%" : count < runs && rate > 0.999 ? ">99.9%" : percent(rate)}
    {" "}<small>({count} / {runs})</small></td>;
}

function CanaryFeedback({ trial }: { trial: NonNullable<Campaign["trial"]> }) {
  const { feedback, baseline_runs, candidate_runs } = trial;
  if (trial.business_traffic !== true || feedback === undefined) return null;
  const rows = liveFeedbackRows(feedback,baseline_runs,candidate_runs);
  if (!rows) return <p role="status">Live negative ratings unavailable. <span lang="zh-CN">暂无可核实的灰度差评数据。</span></p>;
  return <section className="canary-feedback">
    <strong>Live negative ratings · <span lang="zh-CN">灰度问答差评</span></strong>
    <p>Rates use all eligible Q&amp;A runs for each version during the canary. Each named reason is checked separately. Unclassified ratings count toward overall friction.</p>
    <p lang="zh-CN">分母为该版本灰度期间的全部合格问答运行次数。每种明确原因单独检查，未分类差评计入总摩擦。建案时的历史反馈另计。</p>
    <table aria-label="Live negative ratings">
      <thead><tr><th scope="col">Reason</th><th scope="col">Baseline</th><th scope="col">Candidate</th></tr></thead>
      <tbody>{rows.map(row => <tr key={row.label}>
        <th scope="row">{row.label}</th>
        <RatingRate count={row.baseline} runs={baseline_runs}/>
        <RatingRate count={row.candidate} runs={candidate_runs}/>
      </tr>)}</tbody>
    </table>
  </section>;
}

function CanaryOutcomes({ trial }: { trial: BusinessOutcomes }) {
  const summary = outcomeProgress(trial);
  if (!summary) return <p role="status">Business outcomes unavailable. <span lang="zh-CN">暂无可核实的业务结果。</span></p>;
  return <section className="canary-feedback">
    <strong>Business outcomes · <span lang="zh-CN">业务执行结果</span></strong>
    <p>Failure rate includes duplicate actions, unintended actions and human handoffs. Pending results are excluded.</p>
    <table aria-label="Business outcomes">
      <thead><tr><th scope="col">Outcome</th><th scope="col">Baseline</th><th scope="col">Candidate</th></tr></thead>
      <tbody>
        <tr>
          <th scope="row">Failure rate</th>
          <RatingRate count={summary.baseline.failed} runs={summary.baseline.completed} empty="No final results"/>
          <RatingRate count={summary.candidate.failed} runs={summary.candidate.completed} empty="No final results"/>
        </tr>
        {(Object.keys(outcomeLabels) as (keyof typeof outcomeLabels)[]).map(key =>
          <tr key={key}><th scope="row">{outcomeLabels[key]}</th><td>{trial.baseline[key]}</td><td>{trial.candidate[key]}</td></tr>)}
      </tbody>
    </table>
    {summary.rollback ? <p role="status">Duplicate or unintended candidate actions trigger rollback.
      {" "}<span lang="zh-CN">候选版本发生重复或非预期操作，会触发回滚。</span></p> :
      summary.paused && <p role="status">Pending results block promotion.
        {" "}<span lang="zh-CN">有业务结果待确认，晋升暂停。</span></p>}
  </section>;
}

function CampaignSource({ campaign }: { campaign: Campaign }) {
  const total = campaign.business_feedback_count;
  const count = feedbackLabel(total);
  if (!count || !total) return null;
  const reasons = feedbackBreakdown(total,campaign.business_feedback_reasons);
  return <div className="studio-signal campaign-feedback" role="note" aria-label="Business feedback">
    <strong>Started automatically by business feedback</strong>
    <p>{count} at the start of this campaign. These can include negative ratings from app users and verified briefing errors.</p>
    {reasons ? <dl className="feedback-reasons" aria-label="Reported issues">
      {reasons.map(row => <div key={row.label}>
        <dt>{row.label}</dt>
        <dd>{row.count}<span aria-hidden="true"><span style={{width:100 * row.count / total + "%"}}/></span></dd>
      </div>)}
    </dl> : <p>Reason counts unavailable for this campaign.</p>}
    <p>Use your own regression tests to check the reported behavior.</p>
  </div>;
}

export function EvolutionLab({ agent, installed, onSession, expectedSuite, onStudio }: {
  agent: string; installed: boolean; onSession: (session: Session) => void;
  expectedSuite?: Suite; onStudio?: () => void;
}) {
  const path=agentPath(agent)+"/evolution";
  const [policy,setPolicy]=useState<Policy|null>(null);
  const [campaigns,setCampaigns]=useState<Campaign[]>([]);
  const [workflows,setWorkflows]=useState<Workflow[]|null>();
  const [busy,setBusy]=useState(false);
  const [error,setError]=useState("");
  const [revision,setRevision]=useState(0);
  const controller=useRef<AbortController|null>(null);
  const pendingTrigger=useRef<{key:string; fingerprint:string} | null>(null);
  const [suite,setSuite]=useState<Suite | null>();
  const [suiteError,setSuiteError]=useState("");
  const [confirmed,setConfirmed]=useState("");
  useEffect(()=>{
    const c=new AbortController();
    setSuite(undefined); setSuiteError("");
    void listSuites(agentPath(agent),c.signal).then(rows=>{
      if (!c.signal.aborted) setSuite(rows[0] || null);
    }).catch(e=>{
      if (c.signal.aborted) return;
      if (!expectedSuite && e instanceof GatewayError && [404,501].includes(e.status)) setSuite(null);
      else setSuiteError("Could not verify the current test set. Refresh before starting a campaign.");
    });
    return ()=>c.abort();
  }, [agent,revision,expectedSuite]);
  const lock=useRef(false);
  useEffect(()=>{
    const c=new AbortController(); controller.current=c;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const read=async()=>{
      try {
        const stats=api<Workflow[]>(path+"/browser-workflows",{signal:c.signal}).catch(()=>null);
        const [p, rows]=await Promise.all([api<Policy>(path+"/policy",{signal:c.signal}),api<Campaign[]>(path+"/campaigns",{signal:c.signal})]);
        if (c.signal.aborted) return;
        if (!Array.isArray(rows) || rows.some(row=>row.agent_id!==agent)) throw new Error("Unexpected campaign scope.");
        setPolicy(p); setCampaigns(rows); setError("");
        const data=await stats;
        if (c.signal.aborted) return;
        setWorkflows(Array.isArray(data) && data.every(x=>x?.agent_id===agent && Array.isArray(x.target_domains)) ? data : null);
        if (rows.some(x=>["QUEUED","RUNNING","CANARY_ACTIVE"].includes(x.rollout_status))) timer=setTimeout(()=>void read(),4000);
      } catch(e){if (!c.signal.aborted) {setPolicy(null);setCampaigns([]);setWorkflows(undefined);setError(errorMessage(e));}}
    };
    void read();
    return ()=>{c.abort();clearTimeout(timer);};
  },[agent,path,revision]);
  async function mutate(route:string,init:RequestInit){
    const signal=controller.current?.signal;
    if (!signal || signal.aborted || lock.current) return;
    lock.current=true; setBusy(true); setError("");
    try {
      await api(path+route,{...init,signal});
      if (!signal.aborted){if(route==="/trigger") {pendingTrigger.current=null;setConfirmed("");}setRevision(v=>v+1);}
    } catch(e){if(!signal.aborted) setError(e instanceof GatewayError && e.code===diagnosisReason ? distinctConversationHelp : errorMessage(e));}
    finally{lock.current=false;if(!signal.aborted)setBusy(false);}
  }
  const suiteKey=suite ? suite.version + "/" + suite.sha256 : "";
  const diagnosis=diagnosticOnly(suite);
  const changed=!!expectedSuite && suite!==undefined && (suite?.version!==expectedSuite.version || suite?.sha256!==expectedSuite.sha256);
  const canTrigger=suite!==undefined && !changed && (!suite || confirmed===suiteKey);
  function trigger(){
    if (!canTrigger) return;
    if (pendingTrigger.current?.fingerprint!==suiteKey) pendingTrigger.current={key:crypto.randomUUID(),fingerprint:suiteKey};
    const request:RequestInit=suite ? jsonBody({suite_version:suite.version,suite_sha256:suite.sha256}) : {method:"POST"};
    const headers=new Headers(request.headers);
    headers.set("Idempotency-Key",pendingTrigger.current.key);
    void mutate("/trigger",{...request,headers});
  }
  async function openTrial(id: string, version: number | undefined) {
    const signal=controller.current?.signal;
    if (!signal || signal.aborted || lock.current) return;
    lock.current=true; setBusy(true); setError("");
    try {
      const session=await api<Session>("/sessions/"+encodeURIComponent(id),{signal});
      if (signal.aborted) return;
      if (!version || session.id!==id || session.agent_id!==agent || session.agent_version!==version ||
          session.status!=="ACTIVE" || session.kind!=="TASK_SUBSESSION" || session.app_id || session.parent_session_id || session.forked_from_session_id) {
        throw new Error("This comparison has changed. Refresh the campaign before reopening it.");
      }
      onSession(session);
    } catch(e) {
      if(!signal.aborted) setError(errorMessage(e));
    } finally {
      lock.current=false;
      if(!signal.aborted) setBusy(false);
    }
  }
  return <section aria-label="Evolution Lab" className="evolution-lab">
    <div className="evolution-heading"><h3>Evolution Lab</h3><button className="text-btn" disabled={busy} onClick={()=>setRevision(v=>v+1)}>Refresh</button></div>
    {error && <p role="alert" className="error">{explainOutcome(error)}</p>}
    {!policy && !error && <p role="status">Loading campaigns…</p>}
    {policy && <PolicyForm key={JSON.stringify(policy)} policy={policy} busy={busy} save={p=>void mutate("/policy",{...jsonBody(p),method:"PUT"})}/>}
    {policy && <WorkflowList rows={workflows}/>}
    {suiteError && <p role="alert" className="error">{suiteError}</p>}
    {changed ? <p role="alert" className="error">The test set changed. {onStudio && <button className="text-btn" onClick={onStudio}>Review latest tests</button>}</p>
    : suite && <section className="campaign-suite" aria-label="Campaign regression tests">
      <div className="evolution-heading"><strong>{suiteLabel(suite)} · <code>{fingerprint(suite.sha256)}</code></strong>
        {onStudio && <button className="text-btn" onClick={onStudio}>Review tests</button>}</div>
      {diagnosis ? <p>Only the published version will run. This diagnosis cannot create a candidate or start a canary. {distinctConversationHelp}</p>
        : <p>Every candidate must clear your latest published tests and the platform checks.</p>}
      <label><input type="checkbox" checked={confirmed===suiteKey} disabled={busy}
        onChange={event=>setConfirmed(event.target.checked?suiteKey:"")}/> Use test set v{suite.version} for this campaign</label>
    </section>}
    <div className="evolution-heading"><h3>Campaigns</h3><button className="primary" disabled={busy||!policy?.enabled||!canTrigger} onClick={trigger}>{diagnosis ? "Run diagnosis" : "Run campaign"}</button></div>
    {policy && !campaigns.length && <p className="muted">No campaigns yet.</p>}
    {campaigns.map(c=><section key={c.campaign_id} className="evolution-campaign" aria-label={"Campaign "+c.campaign_id}>
      <header><strong>{c.reason===diagnosisReason && c.rollout_status==="REJECTED" ? "Baseline checked" : states[c.rollout_status] || c.rollout_status}</strong> <time dateTime={c.created_at}>{new Date(c.created_at).toLocaleString()}</time></header>
      {c.agent_suite && <small>Regression tests · {suiteLabel(c.agent_suite)} · <code>{fingerprint(c.agent_suite.sha256)}</code></small>}
      <CampaignSource campaign={c}/>
      {c.rollout_status==="CANARY_ACTIVE" && c.trial && <section className="trial-progress" aria-label="Canary progress">
        <div className="evolution-heading">
          <h3>{c.trial.business_traffic ? "Business app canary" : "Compare versions"}</h3>
          {c.trial.deadline && <small>Rollback if undecided by <time dateTime={c.trial.deadline}>{new Date(c.trial.deadline).toLocaleString()}</time></small>}
        </div>
        {c.trial.business_traffic && c.trial.enrollment_closed_at
          ? <p role="status"><strong>Enrollment closed · <span lang="zh-CN">已停止纳入新请求</span></strong>{" "}
            <time dateTime={c.trial.enrollment_closed_at}>{new Date(c.trial.enrollment_closed_at).toLocaleString()}</time>.
            New requests use the baseline in every room and do not count toward this trial. Earlier results can still change the decision.
            {" "}<span lang="zh-CN">所有房间的新请求均使用基线版本，不计入本次灰度。已纳入请求的结果仍会影响决策。</span></p>
          : c.trial.business_traffic
          ? <p>New rooms in participating apps stay on their assigned version. Existing rooms without an assignment use the baseline.</p>
          : <p>Each task has its own conversation. Both use your live permissions and can share memory, files and tools. Try comparable, low-impact tasks in both.</p>}
        {c.trial.business_traffic && <strong>User Q&amp;A · <span lang="zh-CN">用户问答</span></strong>}
        <div className="trial-arms">
          {([
            ["Baseline", c.baseline_version, c.trial.baseline_runs, c.trial.baseline_session_id],
            ["Candidate", c.winning_version, c.trial.candidate_runs, c.trial.candidate_session_id]
          ] as const).map(([label, version, runs, id])=><div key={label}>
            <strong>{label} · v{version}</strong>
            {hasBriefings(c) ? <span>{runs} Q&amp;A runs</span> : <>
              <progress aria-label={label+" runs"} max={c.policy.min_canary_runs || 20} value={runs}/>
              <span>{runs} / {c.policy.min_canary_runs || 20} runs</span>
            </>}
            {!c.trial?.business_traffic && id && installed && <button type="button" className="secondary" disabled={busy} onClick={()=>void openTrial(id,version)}>Open {label.toLowerCase()}</button>}
          </div>)}
        </div>
        {hasBriefings(c) ? <small>The minimum of {c.policy.min_canary_runs || 20} Q&amp;A runs per version applies only when this test set includes conversations.
          {" "}<span lang="zh-CN">有问答题才要求最低问答量。</span></small> :
        <small>{c.trial.business_traffic ? "Only eligible runs from real user messages count here, including failures." :
          "Counts include eligible runs across the campaign, including failures."} Promotion also depends on friction and failure rates.</small>}
        <CanaryFeedback trial={c.trial}/>
        {c.trial.business_traffic === true && c.trial.outcomes !== undefined && <CanaryOutcomes trial={c.trial.outcomes}/>}
        {c.trial.business_traffic === true && c.trial.briefings !== undefined &&
          <CanaryBriefings trial={c.trial.briefings} minimum={c.policy.min_canary_runs || 20}
            baseline={c.baseline_version} candidate={c.winning_version}/>}
        {c.trial.business_traffic ? null : !installed ? <p>Install this agent to start a comparison.</p> : c.trial.archived ?
          <p>A comparison task was archived. Other eligible sessions still count toward this trial.</p> :
          !c.trial.baseline_session_id && <button type="button" className="secondary" disabled={busy}
          onClick={()=>void mutate("/"+encodeURIComponent(c.campaign_id)+"/start-trial",{method:"POST"})}>Create comparison tasks</button>}
      </section>}
      <CampaignDiagnosis campaign={c}/>
      {c.candidates?.map(v=><CandidateDetail key={v.ordinal} candidate={v} campaign={c}/>)}
      <div className="agent-actions">
        {(c.rollout_status==="PENDING_APPROVAL"?(needsReview(c)?["reject"]:["approve","reject"]):c.rollout_status==="CANARY_ACTIVE"?["rollback"]:[]).map(action=>
          <button key={action} className="secondary" disabled={busy} onClick={()=>void mutate("/"+encodeURIComponent(c.campaign_id)+"/"+action,{method:"POST"})}>
            {{approve:"Approve canary",reject:"Reject candidate",rollback:"Roll back canary"}[action]}</button>)}
      </div>
    </section>)}
  </section>;
}
