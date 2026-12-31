import { useEffect, useRef, useState } from "react";
import { api, errorMessage, GatewayError, jsonBody, recoveryMode, type Interaction } from "../../lib/gateway";

const untrustedEgress = "TAINTED_UNTRUSTED_EGRESS_EXFILTRATION_RISK";

// A new request or a change of authority must discard any draft and confirmation.
export function interactionKey(run: string, prompt?: Interaction) {
  return JSON.stringify([run, prompt?.interaction_id, prompt?.call_id, prompt?.tool_name,
    prompt?.risk_reason, prompt?.allowed_decisions]);
}

function isSecurityReview(prompt: Interaction) {
  return prompt.kind === "hitl_required" && !!prompt.interaction_id && !!prompt.call_id &&
    (prompt.risk_reason === untrustedEgress || prompt.risk_reason === "UNALIGNED_INJECTION_SUSPECTED");
}

export function SecurityWarning({ prompt }: { prompt: Interaction }) {
  if (!isSecurityReview(prompt)) return null;
  return <div role="alert" className="security-warning">
    <strong>[SECURITY WARNING: Action was NOT requested in your prompt and may originate from untrusted external content]</strong>
    <span>{prompt.risk_reason === untrustedEgress
      ? "Check the destination and the data that would be sent before approving."
      : "Check the proposed action and its arguments against your original request."}</span>
  </div>;
}

export function RecoveryWarning({ prompt }: { prompt: Interaction }) {
  const mode = recoveryMode(prompt.risk_reason);
  if (!mode || prompt.kind !== "hitl_required") return null;
  return <div role="alert" className="recovery-warning">
    <strong>The previous attempt may have worked.</strong>
    <span>{mode === "retry"
      ? "Check the destination app first. If the action already happened or you’re unsure, reject the retry."
      : "Check the destination app and tell the agent what happened. This action can’t be retried."}</span>
    <span>Rejecting or stopping the run won’t undo an earlier action.</span>
  </div>;
}

function reviewArguments(prompt: Interaction) {
  const text = JSON.stringify(prompt.proposed_args ?? {}, null, 2);
  if (prompt.tool_name === "edge_exec_command") {
    // Keep invisible command characters reviewable, including supplementary
    // format controls, without changing the quoted argument or its boundaries.
    return text.replace(/[\p{Cf}\u007f-\u009f\u2028\u2029]/gu, ch =>
      ch.split("").map(unit => "\\u" + unit.charCodeAt(0).toString(16).padStart(4, "0")).join(""));
  }
  // Keep directional formatting controls visible without changing JSON values.
  return isSecurityReview(prompt) || recoveryMode(prompt.risk_reason) ? text.replace(/[\u061c\u200e\u200f\u202a-\u202e\u2066-\u2069]/gu,
    ch => "\\u" + ch.charCodeAt(0).toString(16).padStart(4, "0")) : text;
}

const impactFields = {
  operation: "Operation", action: "Action", method: "Method",
  to: "Recipient", cc: "Cc", bcc: "Bcc", subject: "Subject", thread_id: "Thread",
  owner: "Owner", repo: "Repository", pull_number: "Pull request", issue_number: "Issue",
  url: "URL", command: "Command", argv: "Command arguments", cwd: "Working directory", path: "Path",
  title: "Title", team_id: "Team", team_key: "Team key", summary: "Event", start: "Start", end: "End",
  attendees: "Attendees", message_id: "Message", page_id: "Page", block_id: "Block",
} as const;

function semanticRisk(prompt: Interaction, args: Record<string, unknown>) {
  const verbs = [prompt.tool_name, args.operation, args.action, args.method]
    .filter((value): value is string => typeof value === "string")
    .join(" ").replace(/([a-z])([A-Z])/g, "$1 $2").toLowerCase().replace(/_/g, " ");
  const reason = (prompt.risk_reason ?? "").toLowerCase().replace(/_/g, " ");
  if (/\b(delete|destroy|purge|drop|wipe|erase|remove|reset|destructive)\b/.test(verbs + " " + reason)) return "Destructive";
  if (prompt.severity === "HIGH" || isSecurityReview(prompt) || /\b(mutation|write|egress|uncertain)\b/.test(reason) ||
    /\b(send|create|append|comment|post|put|patch|exec|execute|run|write|publish|update|edit|install|transfer)\b/.test(verbs)) return "External Write";
  if (/\b(list|get|read|search|find|lookup|fetch|head)\b/.test(verbs) || reason === "read only") return "Safe Read";
  return "External Write";
}

function impactValue(value: unknown): string | undefined {
  let text: string;
  if (typeof value === "string" || typeof value === "number") text = String(value);
  else if (Array.isArray(value) && value.length && value.every(entry => typeof entry === "string")) text = JSON.stringify(value);
  else return;
  // Keep invisible characters visible in the summary just as in command review.
  return text.replace(/[\p{Cc}\p{Cf}\u2028\u2029]/gu, ch =>
    ch.split("").map(unit => "\\u" + unit.charCodeAt(0).toString(16).padStart(4, "0")).join(""));
}

function ImpactPreview({ prompt, edited }: { prompt: Interaction; edited?: string }) {
  let proposal = prompt.proposed_args;
  if (edited !== undefined) {
    try { proposal = JSON.parse(edited); } catch { return null; }
  }
  const fields = proposal && typeof proposal === "object" && !Array.isArray(proposal) ? proposal as Record<string, unknown> : {};
  const targets = Object.entries(impactFields).flatMap(([key, label]) => {
    const value = impactValue(fields[key]);
    return value ? [{ key, label, value }] : [];
  });
  const risk = semanticRisk(prompt, fields);
  return <section className="impact-preview" aria-label="Impact preview">
    <header><h4>Impact preview</h4>
      <span className="studio-badge" data-tone={risk === "Safe Read" ? "success" : risk === "Destructive" ? "danger" : "warning"}>{risk}</span>
    </header>
    {targets.length > 0 && <dl>{targets.map(({ key, label, value }) =>
      <div key={key}><dt>{label}</dt><dd>{value}</dd></div>)}</dl>}
  </section>;
}

export function InteractionCard({ prompt, run, onChange }: { prompt: Interaction; run: string; onChange: () => void }) {
  const [selected, setSelected] = useState<string[]>([]);
  const [freeform, setFreeform] = useState("");
  const [edit, setEdit] = useState(false);
  const [args, setArgs] = useState(() => reviewArguments(prompt));
  const [feedback, setFeedback] = useState("");
  const [busy, setBusy] = useState(false);
  const [submitted, setSubmitted] = useState("");
  const [checked, setChecked] = useState(false);
  const [error, setError] = useState("");
  const request = useRef<AbortController | null>(null);
  useEffect(() => () => request.current?.abort(), []);
  const ask = prompt.kind === "ask_user";
  const localExec = !ask && prompt.tool_name === "edge_exec_command";
  const highRisk = isSecurityReview(prompt);
  const mode = !ask && recoveryMode(prompt.risk_reason);
  const offered = prompt.interaction_id && prompt.call_id && Array.isArray(prompt.allowed_decisions) ? prompt.allowed_decisions : [];
  const decisions = offered.filter(value => value === "REJECT" || (mode !== "review" &&
    (value === "APPROVE" || (!localExec && value === "MODIFY_AND_APPROVE"))));
  const retry = mode === "retry";
  const canApprove = decisions.includes(edit ? "MODIFY_AND_APPROVE" : "APPROVE");
  async function send(decision?: "APPROVE" | "MODIFY_AND_APPROVE" | "REJECT") {
    if (request.current || submitted || (decision && !decisions.includes(decision))) return;
    if (retry && decision !== "REJECT" && !checked) return;
    const c = new AbortController(); request.current = c;
    setBusy(true); setError("");
    try {
      let modified: unknown;
      if (decision === "MODIFY_AND_APPROVE") {
        try { modified = JSON.parse(args); } catch { throw new Error("Enter valid JSON arguments."); }
        if (!modified || typeof modified !== "object" || Array.isArray(modified)) throw new Error("Arguments must be a JSON object.");
      }
      const data = ask ? { option_ids: selected, freeform: freeform.trim() }
        : { decision, modified_args: modified, ...(decision === "REJECT" && { feedback: feedback.trim() }) };
      await api("/runs/" + encodeURIComponent(run) + (ask ? "/respond" : "/hitl"), {
        ...jsonBody({ interaction_id: prompt.interaction_id, call_id: prompt.call_id, ...data }), signal: c.signal,
      });
      if (!c.signal.aborted) {
        setSubmitted(ask ? "Answer sent" : !mode ? "Decision sent" : decision === "REJECT" ?
          "Retry declined. Waiting for a run update." : "Retry approved. Waiting for a run update.");
        onChange();
      }
    } catch (e) {
      if (!c.signal.aborted) {
        setChecked(false);
        setError(errorMessage(e));
        if (e instanceof GatewayError && (e.status === 404 || e.status === 409)) onChange();
      }
    } finally { request.current = null; if (!c.signal.aborted) setBusy(false); }
  }
  return <section className="interaction-card" aria-label={ask ? "Agent question" : "Approval requested"} aria-busy={busy}>
    <h3>{ask ? prompt.question : "Review " + (prompt.tool_name || "tool action")}</h3>
    <fieldset disabled={busy || !!submitted}>
      {ask ? <>
        {(prompt.options || []).map(o => <label key={o.id} className="answer-option">
          <input name={prompt.interaction_id} type={prompt.allow_multiple ? "checkbox" : "radio"} checked={selected.includes(o.id)}
            onChange={e => { const checked = e.target.checked; setSelected(ids => !prompt.allow_multiple ? [o.id] : checked ? [...ids, o.id] : ids.filter(v => v !== o.id)); }}/>
          <span><strong>{o.label}</strong>{o.description && <small>{o.description}</small>}</span></label>)}
        {prompt.allow_freeform && <label>Additional answer<textarea maxLength={8192} value={freeform} onChange={e => setFreeform(e.target.value)}/></label>}
        <button className="primary" disabled={!selected.length && !freeform.trim()} onClick={() => void send()}>Send answer</button>
      </> : <>
        {localExec && <p>This command starts in the selected workspace and runs with your device account’s permissions, including access to files outside that workspace.</p>}
        {mode ? <RecoveryWarning prompt={prompt}/> : highRisk ? <SecurityWarning prompt={prompt}/> :
          <p className="action-reason">{prompt.risk_reason?.replaceAll("_", " ")}</p>}
        <ImpactPreview prompt={prompt} edited={edit ? args : undefined} />
        {retry && edit && <details><summary>Previous attempt</summary><pre>{reviewArguments(prompt)}</pre></details>}
        {edit ? <label>Modified arguments<textarea className="json-args" spellCheck={false} value={args} onChange={e => { setArgs(e.target.value); setChecked(false); }}/></label>
          : <pre aria-label="Proposed arguments">{reviewArguments(prompt)}</pre>}
        {decisions.includes("REJECT") && <label>Feedback for the agent<textarea placeholder="Explain a rejection (optional)" value={feedback} onChange={e => setFeedback(e.target.value)}/></label>}
        {retry && canApprove && <label className="retry-check">
          <input type="checkbox" checked={checked} onChange={e => setChecked(e.target.checked)} />
          I checked the destination and confirmed the previous action did not happen.
        </label>}
        {!decisions.length && <p role="status">No decisions available. Refresh to check this request.</p>}
        <div className="rich-actions">{canApprove &&
          <button className={highRisk || mode ? "secondary" : "primary"} disabled={retry && !checked}
            onClick={() => void send(edit ? "MODIFY_AND_APPROVE" : "APPROVE")}>
            {retry ? (edit ? "Retry with changes" : "Approve retry") : (edit ? "Approve changes" : "Approve")}
          </button>}
          {decisions.includes("MODIFY_AND_APPROVE") && <button className="secondary" onClick={() => { setEdit(!edit); setChecked(false); }}>{edit ? "Use original" : "Edit arguments"}</button>}
          {decisions.includes("REJECT") && <button className={highRisk || mode ? "primary" : "secondary"} onClick={() => void send("REJECT")}>Reject</button>}</div>
      </>}
    </fieldset>
    {submitted && <p role="status">{submitted}</p>}
    {error && <p role="alert" className="error">{error}</p>}
  </section>;
}
