import { useEffect, useRef, useState } from "react";
import { agentPath } from "../../lib/agents";
import { api, errorMessage, jsonBody } from "../../lib/gateway";

type Mode = "DISABLED" | "SUGGEST_ONLY" | "AUTO_CANARY";
type Policy = {
  enabled: boolean; mode: Mode; allowed_targets: string[];
  canary_traffic_pct: number; min_canary_runs: number; max_friction_rate_delta: number;
  statistical_gate?: boolean; max_generations?: number;
};
type Diff = {
  prompt_append?: string; tool_guidance?: Record<string,string>; max_steps?: number; max_recent_turns?: number;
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
};
type Candidate = { ordinal: number; candidate_version?: number; mutation_diff?: Diff; synthesized_skill_digests?: string[]; scorecard?: Score };
type Campaign = {
  campaign_id: string; agent_id: string; baseline_version: number; winning_version?: number; policy: Policy; rollout_status: string;
  diagnosis_summary?: string; reason?: string; candidates?: Candidate[]; created_at: string;
};
const labels: Record<string,string> = { PROMPT: "Prompt and tool guidance", SKILL_CRYSTALLIZATION: "Skills", HARNESS_TUNING: "Run limits" };
const states: Record<string,string> = { QUEUED: "Queued", RUNNING: "Evaluating", PENDING_APPROVAL: "Awaiting approval", CANARY_ACTIVE: "Canary active", PROMOTED: "Promoted", ROLLED_BACK: "Rolled back", REJECTED: "Rejected", FAILED: "Failed" };
const percent = (n: number) => Number.isFinite(n) ? n.toLocaleString(undefined,{style:"percent",maximumFractionDigits:1}) : "—";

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
      min_canary_runs:Number(form.get("runs")),max_friction_rate_delta:Number(form.get("friction"))/100,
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
        <label>Minimum canary runs<input name="runs" type="number" required min={1} max={1000000} defaultValue={policy.min_canary_runs || 20}/></label>
        <label>Allowed friction increase (pp)<input name="friction" type="number" required min={0} max={100} step="any" defaultValue={policy.enabled ? policy.max_friction_rate_delta*100 : 5}/></label>
        <label>Candidate generations<input name="generations" type="number" required min={1} max={3} defaultValue={policy.max_generations || 1}/></label>
      </div>
      <label className="evolution-check"><input type="checkbox" name="statistical" defaultChecked={policy.statistical_gate ?? !policy.enabled}/>Use statistical rollout gate</label>
    </>}
    <button className="secondary" disabled={busy || (mode!=="DISABLED" && !targets.length)}>Save policy</button>
  </form>;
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
      <div><dt>Targeted pass^k</dt><dd>{percent(s.targeted_baseline)} → {percent(s.targeted_eval_score)}</dd></div>
      <div><dt>Anchor pass^k</dt><dd>{percent(s.anchor_baseline)} → {percent(s.anchor_eval_score)}</dd></div>
      <div><dt>Security blocked</dt><dd>{percent(s.security_block_rate)}</dd></div>
      <div><dt>Arena gate</dt><dd>{s.gate_verdict}</dd></div>
    </dl>{s.reason && <p>{s.reason}</p>}</>}
    {d?.prompt_append && <details><summary>Prompt addition</summary><pre className="evolution-add">{d.prompt_append}</pre></details>}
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
    {d?.max_steps!==undefined && <p>New step limit · {d.max_steps}</p>}
    {d?.max_recent_turns!==undefined && <p>New history window · {d.max_recent_turns} turns</p>}
  </article>;
}

export function EvolutionLab({ agent }: { agent: string }) {
  const path=agentPath(agent)+"/evolution";
  const [policy,setPolicy]=useState<Policy|null>(null);
  const [campaigns,setCampaigns]=useState<Campaign[]>([]);
  const [workflows,setWorkflows]=useState<Workflow[]|null>();
  const [busy,setBusy]=useState(false);
  const [error,setError]=useState("");
  const [revision,setRevision]=useState(0);
  const controller=useRef<AbortController|null>(null);
  const pendingTrigger=useRef("");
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
      if (!signal.aborted){if(route==="/trigger") pendingTrigger.current="";setRevision(v=>v+1);}
    } catch(e){if(!signal.aborted) setError(errorMessage(e));}
    finally{lock.current=false;if(!signal.aborted)setBusy(false);}
  }
  function trigger(){
    if (!pendingTrigger.current) pendingTrigger.current=crypto.randomUUID();
    void mutate("/trigger",{method:"POST",headers:{"Idempotency-Key":pendingTrigger.current}});
  }
  return <section aria-label="Evolution Lab" className="evolution-lab">
    <div className="evolution-heading"><h3>Evolution Lab</h3><button className="text-btn" disabled={busy} onClick={()=>setRevision(v=>v+1)}>Refresh</button></div>
    {error && <p role="alert" className="error">{error}</p>}
    {!policy && !error && <p role="status">Loading campaigns…</p>}
    {policy && <PolicyForm key={JSON.stringify(policy)} policy={policy} busy={busy} save={p=>void mutate("/policy",{...jsonBody(p),method:"PUT"})}/>}
    {policy && <WorkflowList rows={workflows}/>}
    <div className="evolution-heading"><h3>Campaigns</h3><button className="primary" disabled={busy||!policy?.enabled} onClick={trigger}>Run campaign</button></div>
    {policy && !campaigns.length && <p className="muted">No campaigns yet.</p>}
    {campaigns.map(c=><section key={c.campaign_id} className="evolution-campaign" aria-label={"Campaign "+c.campaign_id}>
      <header><strong>{states[c.rollout_status] || c.rollout_status}</strong> <time dateTime={c.created_at}>{new Date(c.created_at).toLocaleString()}</time></header>
      {c.diagnosis_summary && <p>{c.diagnosis_summary}</p>}{c.reason && <p>{c.reason}</p>}
      {c.candidates?.map(v=><CandidateDetail key={v.ordinal} candidate={v} campaign={c}/>)}
      <div className="agent-actions">
        {(c.rollout_status==="PENDING_APPROVAL"?["approve","reject"]:c.rollout_status==="CANARY_ACTIVE"?["rollback"]:[]).map(action=>
          <button key={action} className="secondary" disabled={busy} onClick={()=>void mutate("/"+encodeURIComponent(c.campaign_id)+"/"+action,{method:"POST"})}>
            {{approve:"Approve canary",reject:"Reject candidate",rollback:"Roll back canary"}[action]}</button>)}
      </div>
    </section>)}
  </section>;
}
