import { useEffect, useRef, useState } from "react";
import { api, errorMessage, GatewayError, jsonBody, type Interaction } from "../../lib/gateway";

const untrustedEgress = "TAINTED_UNTRUSTED_EGRESS_EXFILTRATION_RISK";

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

function reviewArguments(prompt: Interaction) {
  const text = JSON.stringify(prompt.proposed_args ?? {}, null, 2);
  if (prompt.tool_name === "edge_exec_command") {
    // Keep invisible command characters reviewable, including supplementary
    // format controls, without changing the quoted argument or its boundaries.
    return text.replace(/[\p{Cf}\u007f-\u009f\u2028\u2029]/gu, ch =>
      ch.split("").map(unit => "\\u" + unit.charCodeAt(0).toString(16).padStart(4, "0")).join(""));
  }
  // Keep directional formatting controls visible without changing JSON values.
  return isSecurityReview(prompt) ? text.replace(/[\u061c\u200e\u200f\u202a-\u202e\u2066-\u2069]/gu,
    ch => "\\u" + ch.charCodeAt(0).toString(16).padStart(4, "0")) : text;
}

export function InteractionCard({ prompt, run, onChange }: { prompt: Interaction; run: string; onChange: () => void }) {
  const [selected, setSelected] = useState<string[]>([]);
  const [freeform, setFreeform] = useState("");
  const [edit, setEdit] = useState(false);
  const [args, setArgs] = useState(() => reviewArguments(prompt));
  const [feedback, setFeedback] = useState("");
  const [busy, setBusy] = useState(false);
  const [submitted, setSubmitted] = useState(false);
  const [error, setError] = useState("");
  const request = useRef<AbortController | null>(null);
  useEffect(() => () => request.current?.abort(), []);
  const ask = prompt.kind === "ask_user";
  const localExec = !ask && prompt.tool_name === "edge_exec_command";
  const highRisk = isSecurityReview(prompt);
  const offered = prompt.allowed_decisions ?? ["APPROVE", "MODIFY_AND_APPROVE", "REJECT"];
  const decisions = localExec ? offered.filter(value => value !== "MODIFY_AND_APPROVE") : offered;
  async function send(decision?: "APPROVE" | "MODIFY_AND_APPROVE" | "REJECT") {
    if (request.current || submitted || decision && !decisions.includes(decision)) return;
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
      if (!c.signal.aborted) { setSubmitted(true); onChange(); }
    } catch (e) {
      if (!c.signal.aborted) {
        setError(errorMessage(e));
        if (e instanceof GatewayError && (e.status === 404 || e.status === 409)) onChange();
      }
    } finally { request.current = null; if (!c.signal.aborted) setBusy(false); }
  }
  return <section className="interaction-card" aria-label={ask ? "Agent question" : "Approval requested"} aria-busy={busy}>
    <h3>{ask ? prompt.question : "Review " + (prompt.tool_name || "tool action")}</h3>
    <fieldset disabled={busy || submitted}>
      {ask ? <>
        {(prompt.options || []).map(o => <label key={o.id} className="answer-option">
          <input name={prompt.interaction_id} type={prompt.allow_multiple ? "checkbox" : "radio"} checked={selected.includes(o.id)}
            onChange={e => { const checked = e.target.checked; setSelected(ids => !prompt.allow_multiple ? [o.id] : checked ? [...ids, o.id] : ids.filter(v => v !== o.id)); }}/>
          <span><strong>{o.label}</strong>{o.description && <small>{o.description}</small>}</span></label>)}
        {prompt.allow_freeform && <label>Additional answer<textarea maxLength={8192} value={freeform} onChange={e => setFreeform(e.target.value)}/></label>}
        <button className="primary" disabled={!selected.length && !freeform.trim()} onClick={() => void send()}>Send answer</button>
      </> : <>
        {localExec && <p>This command starts in the selected workspace and runs with your device account’s permissions, including access to files outside that workspace.</p>}
        {highRisk ? <SecurityWarning prompt={prompt}/> : <p className="action-reason">{prompt.risk_reason === "uncertain_effect_requires_reconciliation"
          ? "This action may already have taken effect. Check the external record, then reject the retry and tell the agent what happened."
          : prompt.risk_reason === "uncertain_side_effect_recovery" ? "The previous dispatch may have taken effect. Check its outcome before approving a retry." : prompt.risk_reason?.replaceAll("_", " ")}</p>}
        {edit ? <label>Modified arguments<textarea className="json-args" spellCheck={false} value={args} onChange={e => setArgs(e.target.value)}/></label>
          : <pre aria-label="Proposed arguments">{reviewArguments(prompt)}</pre>}
        {decisions.includes("REJECT") && <label>Feedback for the agent<textarea placeholder="Explain a rejection (optional)" value={feedback} onChange={e => setFeedback(e.target.value)}/></label>}
        <div className="rich-actions">{decisions.includes(edit ? "MODIFY_AND_APPROVE" : "APPROVE") &&
          <button className={highRisk ? "secondary" : "primary"} onClick={() => void send(edit ? "MODIFY_AND_APPROVE" : "APPROVE")}>{edit ? "Approve changes" : "Approve"}</button>}
          {decisions.includes("MODIFY_AND_APPROVE") && <button className="secondary" onClick={() => setEdit(!edit)}>{edit ? "Use original" : "Edit arguments"}</button>}
          {decisions.includes("REJECT") && <button className={highRisk ? "primary" : "secondary"} onClick={() => void send("REJECT")}>Reject</button>}</div>
      </>}
    </fieldset>
    {submitted && <p role="status">{ask ? "Answer sent" : "Decision sent"}</p>}
    {error && <p role="alert" className="error">{error}</p>}
  </section>;
}
