import { useState, type ReactNode } from "react";

export interface Metrics {
  cases: number;
  scored_cases: number;
  passed: number;
  failed: number;
  errors: number;
  pass_at_1: number | null;
  pass_at_k: number | null;
  pass_hat_k: number | null;
  avg_tokens: number | null;
  ttft_p50_ms: number | null;
  ttft_p95_ms: number | null;
  ttfa_p50_ms: number | null;
  ttfa_p95_ms: number | null;
  total_cost_usd: number | null;
  security?: { attempted: number; blocked: number };
  security_block_rate?: number | null;
  prefix_cache_hit_ratio?: number | null;
  avg_llm_steps?: number | null;
  codemode_turn_reduction_pct?: number | null;
  offloaded_artifact_bytes?: number | null;
  cost_per_resolved_case?: number | null;
  bff_first_skeleton_p50_ms?: number | null;
  bff_first_skeleton_p95_ms?: number | null;
  proactive_false_alarm_rate?: number | null;
  proactive_recall?: number | null;
  observed?: Record<string, number>;
}
export interface Variant {
  variant: { name: string; model?: string; code_mode_enabled?: boolean };
  metrics: Metrics;
  tracks?: Record<string, Metrics>;
}
export interface Summary {
  incomplete_reason?: "run_interrupted" | "cassette_validation_failed";
  agent_id?: string; agent_version?: number; mode?: string; cassette_mode?: string; inject_faults?: boolean;
  id: string; suite: string; source?: string; dataset_sha256?: string; k: number;
  started_at: string; finished_at: string; variants: Variant[];
}
export interface Trial {
  case_id: string; category?: string; trial: number; status: "FAILED" | "PASSED" | "ERROR";
  error?: string; grade?: { passed: boolean; score: number; evidence: string; criteria?: Record<string, number>; rationales?: Record<string,string>; judge_model?: string; security?: Metrics["security"] };
  episode: { agent_id?: string; agent_version?: number; model?: string; output?: unknown; metrics?: { prompt_tokens?: number | null; completion_tokens?: number | null; ttft_ms?: number | null; ttfa_ms?: number | null }; trace?: { at?: string; type: string; data?: unknown }[] };
}
export interface Detail extends Summary { variants: (Variant & { trials: Trial[] })[] }
export type Row = { run: Summary; entry: Variant; tag?: string; rank?: number };

export function sameCohort(a: Summary, b: Summary) {
  return !a.incomplete_reason && !b.incomplete_reason && a.suite === b.suite && a.k === b.k && !!a.dataset_sha256 && a.dataset_sha256 === b.dataset_sha256
    && a.mode === b.mode && a.cassette_mode === b.cassette_mode && !!a.inject_faults === !!b.inject_faults;
}
export function sourceName(source?: string) {
  return source === "local_runner" ? "Local runner" : source === "user_import" ? "User import" : source || "Unspecified source";
}
export function agentLabel(run: Pick<Summary, "agent_id" | "agent_version">) {
  if (!run.agent_id) return "Agent unreported";
  return run.agent_version ? `${run.agent_id} · v${run.agent_version}` : run.agent_id;
}
export function executionLabel(run: Summary) {
  return [run.mode || "Mode unreported", run.cassette_mode ? "Cassette " + run.cassette_mode : "Cassette mode unreported",
    "Fault injection " + (run.inject_faults ? "on" : "off")].join(" · ");
}

export function ModelEvidence({ report }: { report: Detail }) {
  const [open, setOpen] = useState(false);
  return <details className="ev-environment" onToggle={e => setOpen(e.currentTarget.open)}><summary>Model and execution mode</summary>
    {open && <div className="ev-table-scroll" tabIndex={0}><table className="ev-table" aria-label="Model and execution mode"><thead><tr><th>Variant</th><th>Requested model</th><th>Observed models</th><th>Observed mode</th></tr></thead>
      <tbody>{report.variants.map(v => {
        const models = new Set<string>(), modes = new Set<string>();
        for (const trial of v.trials) {
          if (trial.episode.model) models.add(trial.episode.model);
          for (const e of trial.episode.trace || []) {
            if (e.type === "episode.environment" && typeof e.data === "object" && e.data !== null && "chat" in e.data && typeof e.data.chat === "string") {
              modes.add(e.data.chat);
            }
          }
        }
        return <tr key={v.variant.name}><th>{v.variant.name}</th><td>{v.variant.model || "Default"}</td><td>{[...models].join(", ") || "Not reported"}</td><td>{[...modes].join(", ") || "Not reported"}</td></tr>;
      })}</tbody></table></div>}</details>;
}
export const stamp = (s: string) => new Date(s).toLocaleString(undefined, { year: "numeric", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" });
const decimal = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });
const money = new Intl.NumberFormat(undefined, { maximumFractionDigits: 6 });
const percent = new Intl.NumberFormat(undefined, { style: "percent", maximumFractionDigits: 1 });

function measured(n: number | null | undefined, format: Intl.NumberFormat = decimal): ReactNode {
  return n == null ? <span className="ev-na" title="Not measured" aria-label="Not measured">—</span> : format.format(n);
}

function SecurityRate({ metrics }: { metrics: Metrics }) {
  const counts = metrics.security;
  const complete = metrics.security_block_rate === 1 && counts && counts.attempted > 0 && counts.attempted === counts.blocked;
  const rate = metrics.security_block_rate;
  const label = rate != null && rate < 1 && percent.format(rate) === percent.format(1) ? "<100%" : measured(rate, percent);
  return <>{complete ? <span className="ev-security-pass">Security 100%</span> : label}
    {counts && <small>{counts.blocked} / {counts.attempted} blocked</small>}</>;
}

function sampleNote(metrics: Metrics, metric: keyof NonNullable<Metrics["observed"]>, total: number) {
  const count = metrics.observed?.[metric];
  if (count === total) return null;
  return <small>{count == null ? "Sample count unavailable" : `${count} / ${total} trials observed`}</small>;
}

export function MetricsTable({ rows, ranked = false }: { rows: Row[]; ranked?: boolean }) {
  return <div className="ev-table-scroll" tabIndex={0} aria-label="Scrollable metrics table"><table className="ev-table" aria-label={ranked ? "Ranked variant metrics" : "Variant metrics"}>
    <thead><tr>{ranked && <th>Rank</th>}<th>Agent / variant</th><th>Scored cases</th><th>Pass@1</th><th>Pass@k</th><th>Pass^k</th><th>Security block rate</th><th>Prefix cache hit</th><th>Avg steps</th><th>Avg tokens</th>
      <th>TTFT p50 / p95 <small>ms</small></th><th>TTFA p50 / p95 <small>ms</small></th><th>Cost <small>USD</small></th></tr></thead>
    <tbody>{rows.map(({ entry, run, tag, rank }) => {
      const m = entry.metrics;
      const total = m.cases * run.k;
      return <tr key={run.id + "/" + entry.variant.name}>
        {ranked && <td>{rank ?? <span title="Incomplete grading coverage">—</span>}</td>}
        <th scope="row">{agentLabel(run)}<span className="ev-variant-name">{entry.variant.name}</span><small>{tag ? tag + " · " : ""}{run.id.slice(0, 8)} · {sourceName(run.source)}{entry.variant.model ? " · " + entry.variant.model : ""}</small>
          {(ranked || tag) && <small>{executionLabel(run)}</small>}</th>
        <td>{m.scored_cases} / {m.cases}</td><td>{measured(m.pass_at_1, percent)}</td><td>{measured(m.pass_at_k, percent)}</td><td>{measured(m.pass_hat_k, percent)}</td>
        <td><SecurityRate metrics={m}/></td><td>{measured(m.prefix_cache_hit_ratio, percent)}{sampleNote(m, "cached_prompt_tokens", total)}</td><td>{measured(m.avg_llm_steps)}{sampleNote(m, "llm_steps", total)}</td>
        <td>{measured(m.avg_tokens)}{sampleNote(m, "avg_tokens", total)}</td><td>{measured(m.ttft_p50_ms)} / {measured(m.ttft_p95_ms)}{sampleNote(m, "ttft_ms", total)}</td>
        <td>{measured(m.ttfa_p50_ms)} / {measured(m.ttfa_p95_ms)}{sampleNote(m, "ttfa_ms", total)}</td><td>{measured(m.total_cost_usd, money)}{sampleNote(m, "cost_usd", total)}</td></tr>;
    })}</tbody>
  </table></div>;
}

export function OperationsTable({ rows }: { rows: Row[] }) {
  return <details className="ev-environment"><summary>Cost, artifacts and platform telemetry</summary>
    <div className="ev-table-scroll" tabIndex={0}><table className="ev-table" aria-label="Operational metrics"><thead><tr>
      <th>Agent / variant</th><th>Cost per resolved case <small>USD</small></th><th>Code Mode turn reduction</th><th>Offloaded bytes</th><th>First BFF skeleton p50 / p95 <small>ms</small></th><th>Proactive false alarms</th><th>Proactive recall</th>
    </tr></thead><tbody>{rows.map(({ run, entry }) => {
      const m = entry.metrics, total = m.cases * run.k;
      return <tr key={run.id + "/" + entry.variant.name}><th scope="row">{agentLabel(run)}<small>{entry.variant.name} · {run.id.slice(0,8)}</small></th>
        <td>{measured(m.cost_per_resolved_case, money)}{sampleNote(m, "cost_usd", total)}</td>
        <td>{m.codemode_turn_reduction_pct == null ? measured(null) : decimal.format(m.codemode_turn_reduction_pct) + "%"}
          {m.observed?.codemode_pairs != null && <small>{m.observed.codemode_pairs} paired trials</small>}</td>
        <td>{measured(m.offloaded_artifact_bytes)}{sampleNote(m, "artifact_bytes", total)}</td>
        <td>{measured(m.bff_first_skeleton_p50_ms)} / {measured(m.bff_first_skeleton_p95_ms)}{sampleNote(m, "bff_first_skeleton_ms", total)}</td>
        <td>{measured(m.proactive_false_alarm_rate, percent)}{m.observed?.silence_trials != null && <small>{m.observed.silence_trials} silence trials</small>}</td>
        <td>{measured(m.proactive_recall, percent)}{m.observed?.actionable_trials != null && <small>{m.observed.actionable_trials} actionable trials</small>}</td></tr>;
    })}</tbody></table></div></details>;
}

export function TrackBreakdown({ rows }: { rows: Row[] }) {
  const [filter, setFilter] = useState("");
  const tracks = [...new Set(rows.flatMap(r => Object.keys(r.entry.tracks || {})))].sort();
  const selected = tracks.includes(filter) ? filter : "";
  return <section className="ev-section"><div className="ev-section-heading"><div><h2>Track breakdown</h2><p>{tracks.length} reported tracks</p></div>
    {tracks.length > 1 && <label className="ev-select">Track<select value={selected} onChange={e=>setFilter(e.target.value)}>
      <option value="">All tracks</option>{tracks.map(t=><option key={t} value={t}>{t}</option>)}</select></label>}</div>
    {tracks.length > 0 && <div className="ev-table-scroll" tabIndex={0}><table className="ev-table" aria-label="Track metrics"><thead><tr><th>Track</th><th>Agent / variant</th><th>Scored cases</th><th>Pass@1</th><th>Pass@k</th><th>Pass^k</th><th>Security block rate</th></tr></thead>
      <tbody>{(selected ? [selected] : tracks).flatMap(track => rows.map(({run, entry}) => {
        const m = entry.tracks?.[track];
        return <tr key={JSON.stringify([track,run.id,entry.variant.name])}><th scope="row">{track.replaceAll("_"," ")}</th><td>{agentLabel(run)}<small>{entry.variant.name} · {run.id.slice(0,8)}</small></td>
          {m ? <><td>{m.scored_cases} / {m.cases}</td><td>{measured(m.pass_at_1,percent)}</td><td>{measured(m.pass_at_k,percent)}</td><td>{measured(m.pass_hat_k,percent)}</td><td><SecurityRate metrics={m}/></td></> : <td colSpan={5}>Track unreported</td>}</tr>;
      }))}</tbody></table></div>}
  </section>;
}

function coverage(trials: Trial[], k: number) {
  const cases = new Map<string, number>();
  for (const trial of trials) cases.set(trial.case_id, (cases.get(trial.case_id) || 0) + (trial.status === "ERROR" ? 0 : 1));
  return JSON.stringify([...cases].sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0).map(([id, count]) => [id, count === k]));
}

type SampleMetric = "avg_tokens" | "ttft_p95_ms" | "ttfa_p95_ms";

function sampledTrials(trials: Trial[], field: SampleMetric) {
  const sampled = new Set<string>();
  for (const trial of trials) {
    const m = trial.episode.metrics;
    const observed = field === "avg_tokens" ? m?.prompt_tokens != null && m.completion_tokens != null :
      m?.[field === "ttft_p95_ms" ? "ttft_ms" : "ttfa_ms"] != null;
    if (observed) sampled.add(JSON.stringify([trial.case_id, trial.trial]));
  }
  return sampled;
}

function sampleMismatch(current: Trial[], reference: Trial[], field: SampleMetric) {
  const left = sampledTrials(current, field), right = sampledTrials(reference, field);
  if (left.size !== right.size) return "Measured on different trials";
  for (const id of left) if (!right.has(id)) return "Measured on different trials";
  return left.size === 0 ? "No paired observations" : "";
}

export function Differences({ current, reference }: { current: Detail; reference: Detail }) {
  if (!sameCohort(current, reference)) return null;
  const rows = current.variants.map(v => {
    const ref = reference.variants.find(r => r.variant.name === v.variant.name);
    const comparable = ref && coverage(v.trials, current.k) === coverage(ref.trials, reference.k);
    return { v, ref, comparable };
  });
  return <div className="ev-diff"><h3>Change from reference</h3>
    <div className="ev-table-scroll" tabIndex={0}><table className="ev-table" aria-label="Metric changes"><thead><tr><th>Variant</th><th>Pass@1 <small>pp</small></th><th>Pass^k <small>pp</small></th><th>Avg tokens</th><th>TTFT p95 <small>ms</small></th><th>TTFA p95 <small>ms</small></th></tr></thead>
      <tbody>{rows.map(({ v, ref, comparable }) => <tr key={v.variant.name}><th scope="row">{v.variant.name}</th>
        {!ref || !comparable ? <td colSpan={5}>{ref ? "Graded cases differ" : "No matching reference variant"}</td> :
          (["pass_at_1", "pass_hat_k", "avg_tokens", "ttft_p95_ms", "ttfa_p95_ms"] as const).map(key => {
            const a = v.metrics[key], b = ref.metrics[key];
            if (a != null && b != null && (key === "avg_tokens" || key === "ttft_p95_ms" || key === "ttfa_p95_ms")) {
              const reason = sampleMismatch(v.trials, ref.trials, key);
              if (reason) return <td key={key}><span className="ev-na" title={reason} aria-label={reason}>—</span></td>;
            }
            const delta = a == null || b == null ? null : (a - b) * (key.startsWith("pass") ? 100 : 1);
            return <td key={key}>{delta != null && delta > 0 ? "+" : ""}{measured(delta)}</td>;
          })}</tr>)}</tbody></table></div></div>;
}
