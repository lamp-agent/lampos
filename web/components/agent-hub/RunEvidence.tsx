import { useEffect, useState } from "react";
import { ArrowDownRight, ArrowUpRight, Check, ChevronDown, X, CircleAlert } from "lucide-react";
import { api } from "../../lib/gateway";
import { EventEvidence } from "./EventEvidence";
import { SchemaFields } from "./SchemaFields";
import { ExpectedState } from "./StateFields";
import { stateChanged, validStateReceipt } from "./businessState";
import { continuationLabel, eventDecisionChanged, eventDecisionLabel, explainOutcome, modelDifference, modelLabel, pairedGrades, schemaChanged, schemaGrade } from "./creatorSignals";
import { changedTurns, graderLabels, turnOutcome, validTurnReceipt, type TurnCheck } from "./followups";
import { toolCountsChanged, toolReceipt, validToolReceipt, type ToolCall } from "./offlineTools";
import { active, creatorError, dateLabel, fingerprint, jobStates, loadSuite, scored, type Job, type PublishedSuite, type Result } from "./quality";

const resultLabels = { PASSED: "Passed", FAILED: "Failed", ERROR: "Error" };
const pct = (n: number) => Math.round(n * 1000) / 10;
function Receipt({ row }: { row: Result }) {
  const tokens = [
    row.input_tokens != null && row.input_tokens.toLocaleString() + " input",
    row.cached_tokens != null && row.cached_tokens.toLocaleString() + " cached",
    row.output_tokens != null && row.output_tokens.toLocaleString() + " output",
  ].filter(Boolean);
  return <small className="studio-receipt">
    {modelLabel(row)} · {Math.round(row.elapsed_ms)} ms · {row.steps} {row.steps === 1 ? "step" : "steps"}
    {!!tokens.length && <span>{tokens.join(" · ")} tokens</span>}
    <span>{row.cost_micros != null && Number.isSafeInteger(row.cost_micros) && row.cost_micros >= 0
      ? "Estimated cost · " + (row.cost_micros / 1_000_000).toLocaleString("en-US", {
          style:"currency", currency:"USD", minimumFractionDigits:2, maximumFractionDigits:6,
        }) + " USD" : "Cost estimate unavailable"}</span>
  </small>;
}

function ExpectedCalls({ rows }: { rows: ToolCall[] }) {
  return <ol className="studio-expected" aria-label="Expected tool calls">
    {rows.map((call,i) => <li key={i}>
      <strong>Call {i+1} · Turn {call.turn}{call.stage !== undefined && " · Stage " + call.stage} · <code>{call.name}</code></strong>
      <div className="studio-grid">
        <div><small>Expected arguments</small><pre>{call.arguments}</pre></div>
        <div><small>Simulated result</small><pre>{call.result}</pre></div>
      </div>
    </li>)}
  </ol>;
}

function ReplyEvidence({ check, row, version, previous, reference }: {
  check?: TurnCheck; row: Result; version: number; previous?: Result; reference?: number;
}) {
  if (!check) return null;
  const { turn, grader = "exact", answer } = check;
  function score(label: string, result: Result) {
    const value = turnOutcome(result,turn);
    return <span data-outcome={value}>{label} · {value ? resultLabels[value] : "No score"}</span>;
  }
  return <section className="studio-reply-evidence" aria-label={"Turn "+turn+" check"}>
    <div className="studio-line">
      <strong>Turn {turn} check · {graderLabels[grader]}</strong>
      <div className="studio-turn-outcomes">
        {score("Current v"+version,row)}
        {previous && reference && score("Reference v"+reference,previous)}
      </div>
    </div>
    {grader === "json_schema" ? <SchemaFields answer={answer} report/> : <><small>Expected reply</small><pre>{answer}</pre></>}
  </section>;
}

function CaseOutput({ label, row, expectedCalls, event, schema }: { label: string; row: Result; expectedCalls?: number; event: boolean; schema: boolean }) {
  const calls = row.status === "ERROR" ? null : toolReceipt(row);
  const continuation = expectedCalls !== undefined && continuationLabel(row);
  const grade = schema && schemaGrade(row);
  return <div>
    <strong>{label}</strong>
    {event && <p>{row.event_decision && "Decision · "}{eventDecisionLabel(row.event_decision)}</p>}
    {(!event || row.event_decision === "publish") && <pre>{row.output || "No output"}{row.truncated && " … [truncated]"}</pre>}
    {schema && <div className="studio-turn-outcomes">
      <span data-outcome={grade || undefined}>JSON Schema · {grade === "PASSED" ? "Matched · 符合" :
        grade === "FAILED" ? "Failed · 未通过" : "No score · 无评分"}</span>
    </div>}
    {calls ? <div className="studio-call-score" role="note" aria-label={label + " tool calls"}
      data-complete={calls.matched === calls.expected && calls.matched === calls.observed}>
      {calls.expected === 0 ? <span>0 expected · {calls.observed} proposed</span> : <>
        <span>{calls.matched} of {calls.expected} matched · {calls.observed} observed</span>
        <progress aria-label="Matched calls" max={calls.expected} value={calls.matched}/>
        {calls.observed > calls.matched && <small>{calls.observed - calls.matched} unexpected</small>}
        {calls.premature !== undefined && <span>Premature proposals · {calls.premature}</span>}
      </>}
    </div> : expectedCalls !== undefined && <small>Tool counts unavailable</small>}
    {row.state_matched !== undefined && <div className="studio-turn-outcomes" aria-label={label+" business outcome"}>
      <span data-outcome={row.state_matched ? "PASSED" : "FAILED"}>
        Final state · {row.state_matched ? "Matched" : "Failed"}
      </span>
      <span data-outcome={row.effects_matched ? "PASSED" : "FAILED"}>
        Effects · {row.effects_matched ? "Matched" : "Failed"}
      </span>
    </div>}
    {continuation && <small className="studio-receipt">{continuation}</small>}
    {row.error_code && <p className="studio-failure">{explainOutcome(row.error_code,row.event_decision,expectedCalls === 0)}</p>}
    <Receipt row={row}/>
  </div>;
}

const runLabel = (job: Job) => "Agent v" + job.agent_version + " · Set v" + job.suite_version + " · " + jobStates[job.status] + " · " + dateLabel(job.created_at) + " · " + job.job_id.slice(0,6);

async function detail(path: string, summary: Job, signal: AbortSignal) {
  const data = await api<Job>(path + "/eval-jobs/" + encodeURIComponent(summary.job_id), { signal });
  if (data.job_id !== summary.job_id || data.agent_id !== summary.agent_id || data.agent_version !== summary.agent_version ||
      data.suite_version !== summary.suite_version || data.suite_sha256 !== summary.suite_sha256 || data.total !== summary.total ||
      (data.cases && !Array.isArray(data.cases))) throw new Error("This report does not match the selected agent and test set.");
  return data;
}

function ScoreOrbit({ job, reference }: { job: Job; reference?: Job }) {
  const ready = scored(job);
  const progress = (ready ? job.passed : job.completed) / job.total;
  const compare = reference && ready && scored(reference);
  const delta = compare && reference ? pct(progress - reference.passed / reference.total) : 0;
  return <div className="studio-orbit">
    <div className="studio-meter" aria-hidden="true">
      <svg viewBox="0 0 120 120" fill="none" strokeLinecap="round">
        <circle cx="60" cy="60" r="55" stroke="var(--line-strong)" strokeDasharray="1 5"/>
        <circle cx="60" cy="60" r="45" stroke="var(--soft)" strokeWidth="7"/>
        <circle cx="60" cy="60" r="45" stroke="currentColor" pathLength="100" strokeWidth="7"
          strokeDasharray={100 * progress + " 100"} transform="rotate(-90 60 60)"/>
        {compare && reference && <circle cx="60" cy="60" r="37" stroke="var(--sub)" pathLength="100" strokeWidth="2"
          strokeDasharray={100 * reference.passed / reference.total + " 100"} transform="rotate(-90 60 60)"/>}
      </svg>
      <strong>{pct(progress)}%</strong>
    </div>
    <div>
      <small>Agent v{job.agent_version} · Set v{job.suite_version} · {fingerprint(job.suite_sha256)}</small>
      <h3>{ready ? pct(progress) + "% passed" : jobStates[job.status] + " · " + job.completed + " / " + job.total}</h3>
      <p aria-live="polite">{job.passed} passed · {job.failed} failed · {job.errors} errors</p>
      {compare && reference && <p className="studio-delta" data-direction={Math.sign(delta)}>
        {delta > 0 ? <ArrowUpRight size={16}/> : delta < 0 ? <ArrowDownRight size={16}/> : null}
        {delta > 0 ? "+" : ""}{delta} pp vs. {pct(reference.passed / reference.total)}% on v{reference.agent_version}
      </p>}
      {!ready && !active(job) && <p>A comparison requires every case to be scored.</p>}
    </div>
  </div>;
}

function CaseDelta({ current, previous }: { current: Result; previous?: Result }) {
  if (!previous) return null;
  const difference = modelDifference(current,previous);
  if (difference) return <span>{difference}</span>;
  if (current.status === previous.status) return <>
    {!!changedTurns(current,previous) && <span>Reply checks changed</span>}
    {toolCountsChanged(current,previous) && <span>Tool counts changed</span>}
    {stateChanged(current,previous) && <span>Business outcome changed</span>}
    {eventDecisionChanged(current,previous) && <span>Briefing decision changed</span>}
    {schemaChanged(current,previous) && <span>Schema result changed</span>}
  </>;
  return current.status === "PASSED"
    ? <span className="studio-improved">Fixed</span> : <span className="studio-regressed">Regressed</span>;
}

export function RunEvidence({ path, jobs, job, select, onProgress }: {
  path: string; jobs: Job[]; job: Job; select: (id: string) => void; onProgress: (job: Job) => void;
}) {
  const [reference, setReference] = useState("");
  const [suite, setSuite] = useState<PublishedSuite>();
  const [current, setCurrent] = useState<Job>();
  const [prior, setPrior] = useState<Job>();
  const [error, setError] = useState("");
  const [retry, setRetry] = useState(0);
  const [filter, setFilter] = useState<"all" | "failures" | "changes">("all");
  const choices = jobs.filter(other => other.job_id !== job.job_id && scored(job) && scored(other) &&
    other.suite_version === job.suite_version && other.suite_sha256 === job.suite_sha256 && other.total === job.total);
  const selected = choices.find(row => row.job_id === reference);
  const baseline = selected && prior?.job_id === selected.job_id ? prior : undefined;
  useEffect(() => {
    const c = new AbortController();
    setError("");
    const pinned = { version: job.suite_version, sha256: job.suite_sha256, case_count: job.total, created_at: "" };
    void Promise.all([detail(path, job, c.signal), loadSuite(path, pinned, c.signal),
      selected ? detail(path, selected, c.signal) : undefined]).then(([report, tests, previous]) => {
      if (c.signal.aborted) return;
      const expected = new Map(tests.cases.map(item => [item.id,item]));
      for (const data of [report, previous]) {
        if (!data) continue;
        const rows = data.cases || [];
        if (rows.length !== data.completed || new Set(rows.map(row => row.id)).size !== rows.length ||
            rows.filter(r => r.status === "PASSED").length !== data.passed ||
            rows.filter(r => r.status === "FAILED").length !== data.failed ||
            rows.filter(r => r.status === "ERROR").length !== data.errors || (previous && !scored(data))) {
          throw new Error("The case results do not match this test set.");
        }
        for (const row of rows) {
          const test = expected.get(row.id);
          if (!test || !Object.hasOwn(resultLabels,row.status) ||
              (row.event_decision !== undefined && (!test.event_payload || !["publish","suppress"].includes(row.event_decision))) ||
              (row.json_schema_matched !== undefined && test.grader !== "json_schema") ||
              !validTurnReceipt(row,test.turn_checks) || (row.status === "PASSED" && row.failed_turns?.length)) {
            throw new Error("The case results do not match this test set.");
          }
          if (!validStateReceipt(row,test.state_check !== undefined)) {
            throw new Error("Business outcome scores are missing or inconsistent. Refresh before comparing versions.");
          }
          if (!validToolReceipt(row,test)) {
            throw new Error("Tool counts unavailable or inconsistent. This report cannot be scored or compared.");
          }
        }
      }
      if (job.status !== report.status || job.completed !== report.completed) onProgress(report);
      setCurrent(report); setSuite(tests); setPrior(previous);
    }).catch(e => { if (!c.signal.aborted) { setCurrent(undefined); setPrior(undefined); setError(creatorError(e)); } });
    return () => c.abort();
  }, [path,job,selected,retry,onProgress]);

  const rows = current?.job_id === job.job_id ? current.cases || [] : [];
  const ready = current && current.job_id === job.job_id && current.status === job.status &&
    current.completed === job.completed && (!selected || !!baseline);
  const changes = ready && baseline && pairedGrades(rows, baseline.cases || []);
  const compare = (item: Result) => baseline?.cases?.find(row => row.id === item.id);
  const comparable = baseline && rows.filter(row => {
    const previous = compare(row);
    return previous && !modelDifference(row,previous);
  });
  const changedCalls = comparable?.filter(row => toolCountsChanged(row,compare(row))).length;
  const changedOutcomes = comparable?.filter(row => stateChanged(row,compare(row))).length;
  const changedDecisions = comparable?.filter(row => eventDecisionChanged(row,compare(row))).length;
  const changedSchemas = comparable?.filter(row => schemaChanged(row,compare(row))).length;
  const changedReplies = comparable?.reduce((count,row) => count + changedTurns(row,compare(row)),0);
  const displayed = rows.filter(row => filter === "failures" ? row.status !== "PASSED" :
    filter === "changes" && baseline ? compare(row)?.status !== row.status ||
      toolCountsChanged(row,compare(row)) || eventDecisionChanged(row,compare(row)) || schemaChanged(row,compare(row)) ||
      stateChanged(row,compare(row)) || changedTurns(row,compare(row)) > 0 : true);
  return <section aria-label="Run evidence" className="studio-report">
    <div className="studio-grid">
      <label>Evaluation run<select aria-label="Evaluation run" value={job.job_id} onChange={e => select(e.target.value)}>
        {jobs.map(item => <option key={item.job_id} value={item.job_id}>{runLabel(item)}</option>)}
      </select></label>
      <label>Compare with<select aria-label="Compare with" disabled={!choices.length} value={selected?.job_id || ""} onChange={e => {
        setReference(e.target.value); setFilter("all");
      }}>
        <option value="">{choices.length ? "No comparison" : "No matching scored run"}</option>
        {choices.map(item => <option key={item.job_id} value={item.job_id}>{runLabel(item)}</option>)}
      </select></label>
    </div>
    {ready && <ScoreOrbit job={current} reference={changes && !changes.uncertain ? baseline : undefined}/>}
    {changes && <div role="note" aria-label="Paired outcomes" className="studio-pairs">
      {changes.uncertain < rows.length && <p>Matching settings · {changes.fixed} fixed · {changes.regressed} regressed · {changes.unchanged} unchanged</p>}
      {!!changedReplies && <p>Reply checks changed on {changedReplies} {changedReplies === 1 ? "turn" : "turns"}.</p>}
      {!!changedCalls && <p>Tool call counts changed in {changedCalls} {changedCalls === 1 ? "case" : "cases"}.</p>}
      {!!changedOutcomes && <p>Business outcomes changed in {changedOutcomes} {changedOutcomes === 1 ? "case" : "cases"}.</p>}
      {!!changedDecisions && <p>Briefing decisions changed in {changedDecisions} {changedDecisions === 1 ? "case" : "cases"}.</p>}
      {!!changedSchemas && <p>Final schema checks changed in {changedSchemas} {changedSchemas === 1 ? "case" : "cases"}.</p>}
      {!!changes.uncertain && <p className="studio-uncertain">The model, reasoning effort or continuation mode differs or is unavailable in {changes.uncertain} of {rows.length} cases.
        {" "}These cases are excluded from the outcome comparison. The overall pass-rate difference is hidden.</p>}
    </div>}
    {job.failure_code && <p role="alert" className="error">{job.failure_code === "agent_changed"
      ? "The agent changed during this run. Review its new version and start again." : "Run stopped · " + job.failure_code}</p>}
    {error ? <p role="alert" className="error">{error} <button className="text-btn" onClick={() => setRetry(n => n + 1)}>Retry report</button></p>
    : !ready
      ? <p role="status">Loading evidence…</p> : <>
      <EventEvidence count={suite?.cases.filter(test => !!test.event_payload).length ?? 0} current={current} previous={baseline}/>
      <div className="studio-line"><h3>Case results</h3>
        <div role="group" aria-label="Filter cases" className="studio-cases">
          <button aria-pressed={filter === "all"} onClick={() => setFilter("all")}>All</button>
          <button aria-pressed={filter === "failures"} onClick={() => setFilter("failures")}>Failures</button>
          {baseline && <button aria-pressed={filter === "changes"} onClick={() => setFilter("changes")}>Changed</button>}
        </div>
      </div>
      {displayed.map(row => {
        const test = suite?.cases.find(item => item.id === row.id);
        const event = !!test?.event_payload;
        const schema = test?.grader === "json_schema";
        const expectedCalls = test?.expect_no_tool_calls ? 0 : test?.tool_calls?.length;
        const previous = compare(row);
        const check = (turn: number) => <ReplyEvidence check={test?.turn_checks?.find(c => c.turn === turn)}
          row={row} version={job.agent_version} previous={previous} reference={baseline?.agent_version}/>;
        const StatusIcon = row.status === "PASSED" ? Check : row.status === "FAILED" ? X : CircleAlert;
        return <details className="studio-result" key={row.id}>
          <summary><span data-outcome={row.status}><StatusIcon size={15}/> {resultLabels[row.status]}</span>
            <strong>{row.id}</strong>
            {event && <span>{eventDecisionLabel(row.event_decision)}</span>}
            {!!row.failed_turns?.length && <span className="studio-regressed">{row.failed_turns.length === 1 ? "Turn " : "Turns "}{row.failed_turns.join(", ")} failed</span>}
            {row.state_matched === false && <span className="studio-regressed">State mismatch</span>}
            {row.effects_matched === false && <span className="studio-regressed">Effect count mismatch</span>}
            <CaseDelta current={row} previous={previous}/><ChevronDown size={15}/></summary>
          <div className="studio-case-body">
            <small>Scoring · {test?.expect_suppressed ? "Decision only" : graderLabels[test?.grader || "exact"]}{test?.must_pass && " · Required"} · Priority {test?.priority ?? 1}
              {test?.max_steps ? " · Step limit " + test.max_steps : ""}</small>
            <strong>{event ? "Briefing instructions" : "Prompt · Turn 1"}</strong><pre>{test?.prompt}</pre>
            {event && <>
              <strong>Synthetic event</strong><pre>{test?.event_payload}</pre>
              <strong>Expected decision · {eventDecisionLabel(test?.expect_suppressed ? "suppress" : "publish")}</strong>
              <small>Isolated simulation · No notification was sent.</small>
            </>}
            {check(1)}
            {!!test?.followups?.length && <>
              <ol className="studio-followup-list" aria-label="Follow-up prompts">
                {test.followups.map((text,i) => <li key={i}>
                  <strong>Follow-up {i + 1} · Turn {i + 2}</strong><pre>{text}</pre>
                  {check(i+2)}
                </li>)}
              </ol>
              <small>{!!test.turn_checks?.length && "Earlier replies show scores only. "}All {test.followups.length + 1} turns count toward billing.</small>
            </>}
            {expectedCalls !== undefined && <>
              {test?.expect_no_tool_calls ? <strong>Expected no tool calls on any turn · <span lang="zh-CN">全程不调用工具</span></strong>
                : test?.tool_calls && <ExpectedCalls rows={test.tool_calls}/>}
              {test?.state_check && <ExpectedState check={test.state_check}/>}
              {test?.tool_calls?.some(call => call.stage !== undefined) && <small>
                Premature proposals are unexpected calls that exactly matched a later stage before it opened.
                {" "}<span lang="zh-CN">提前提案指精确匹配尚未开放的后续阶段的调用，已计入意外调用。</span>
              </small>}
              {(row.replayed_batches != null || previous?.replayed_batches != null) && <small>
                Replay counts include each prior tool batch reconstructed for a successful request. A batch can count again on later requests.
              </small>}
            </>}
            {!test?.expect_suppressed && <>
              <strong>{schema ? "Final JSON Schema · 末轮预期结构" :
                (event ? "Expected briefing" : "Expected final reply") + " · " + graderLabels[test?.grader || "exact"]}</strong>
              {schema && test ? <SchemaFields answer={test.answer} report/> : <pre>{test?.answer}</pre>}
            </>}
            <div className="studio-grid">
              <CaseOutput label={"Output · v" + job.agent_version} row={row} expectedCalls={expectedCalls} event={event} schema={schema}/>
              {previous && baseline && <CaseOutput label={"Reference · v" + baseline.agent_version} row={previous} expectedCalls={expectedCalls} event={event} schema={schema}/>}
            </div>
          </div>
        </details>;
      })}
      {!displayed.length && <p>{active(job) && !rows.length ? "Waiting for the first case…" : "No matching cases."}</p>}
    </>}
  </section>;
}
