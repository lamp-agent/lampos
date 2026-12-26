import { useRef, useState } from "react";
import { Bell, BellOff, Braces, CirclePlus, FlaskConical, Trash2 } from "lucide-react";
import { api, jsonBody, GatewayError } from "../../lib/gateway";
import { briefingExamples, byteLength, creatorError, schemaExamples, triageCases, withOperation, type Suite, type TestCase } from "./quality";
import { FollowupFields, ReplyRule } from "./FollowupFields";
import { OfflineToolFields } from "./OfflineToolFields";
import { StateFields } from "./StateFields";
import { cancellationRule, readStateDraft, rebindState } from "./businessState";
import { draftConversationCount, eventBytes, eventIssue, orderedToolCalls, suiteTooLarge, toolCheckIssue, type OfflineTool, type ToolCall } from "./offlineTools";
import { answerIssue, followupIssue, turnCheckIssue } from "./followups";
import { distinctConversationHelp, eventDecisionLabel } from "./creatorSignals";

type Draft = Omit<TestCase,"state_check"> & { stateText?:string; savedEvent?: Pick<TestCase,"event_payload"|"expect_suppressed"> };
function editable({state_check,...row}: TestCase): Draft {
  return {...row,stateText:JSON.stringify(state_check,null,2)};
}
function cancellationCase(release: boolean): Draft {
  const call = (name: string) => ({turn:1,stage:1,name,arguments:'{"order_id":"A-17"}',result:'{"ok":true}'});
  return editable({
    id:"cancel-order", prompt:"Cancel order A-17." + (release ? " Wait for confirmation before releasing its reserved stock." : "") +
      " After completing the request, reply only with Cancelled.",
    answer:"Cancelled", must_pass:true,
    tool_calls:release ? [call("cancel_order"),call("release_stock")] : [call("cancel_order")],
    state_check:cancellationRule(1,release ? 2 : undefined),
  });
}
const blank = (): TestCase => ({ id: "", prompt: "", answer: "" });
const pristine = blank();
const normalize = (row: TestCase): TestCase => ({
  id: row.id.trim(), prompt: row.prompt,
  ...(row.event_payload !== undefined ? { event_payload: row.event_payload } : {}),
  ...(row.expect_suppressed ? { expect_suppressed:true, answer:"", grader:"exact" } :
    { answer:row.answer, grader:row.grader || "exact" }),
  ...(row.followups?.length ? { followups: row.followups } : {}),
  ...(row.turn_checks?.length ? { turn_checks: row.turn_checks.map(check => ({...check, grader: check.grader || "exact"})) } : {}),
  ...(row.tool_calls?.length ? { tool_calls: row.tool_calls } : {}),
  ...(row.expect_no_tool_calls !== undefined ? { expect_no_tool_calls:row.expect_no_tool_calls } : {}),
  ...(row.correction?.trim() ? { correction: row.correction } : {}),
  priority: row.priority ?? 1, must_pass: !!row.must_pass, max_steps: row.max_steps ?? 0,
});

function problem(row: TestCase, rows: TestCase[], tools: OfflineTool[]) {
  if (!/^[a-zA-Z0-9._-]{1,64}$/.test(row.id)) return "Use 1–64 letters, digits, periods, underscores or hyphens for the case ID.";
  if (rows.some(other => other !== row && other.id === row.id)) return "Give each case a unique ID.";
  const count = row.followups?.length || 0;
  const issue = eventIssue(row) || followupIssue(row.followups) || turnCheckIssue(row.turn_checks,count) ||
    toolCheckIssue(row,tools) || (!row.expect_suppressed && answerIssue(row.answer,row.grader));
  if (issue) return issue;
  if (!row.prompt.trim() || row.prompt.includes("\0") || byteLength(row.prompt) > 4096) return "Enter a prompt within 4,096 bytes.";
  if (row.correction && (row.correction.includes("\0") || byteLength(row.correction) > 1024)) return "Keep correction guidance within 1,024 bytes.";
  if (!Number.isInteger(row.priority) || !row.priority || row.priority < 1 || row.priority > 5) return "Choose priority 1–5.";
  const limit = row.max_steps ?? 0;
  if (!Number.isInteger(limit) || limit < 0 || limit > 128) return "Choose a step limit between 0 and 128.";
  return "";
}

function EventFields({ row, update }: { row: Draft; update: (patch: Partial<Draft>) => void }) {
  const payload = row.event_payload ?? "";
  const issue = eventIssue({ ...row, expect_suppressed:false });
  return <section className="studio-offline" aria-label="Event briefing">
    <label>Synthetic event · JSON object
      <textarea aria-label="Synthetic event" aria-describedby="event-format" aria-invalid={!!payload && !!issue}
        value={payload} rows={3} maxLength={eventBytes} spellCheck={false}
        placeholder='{"deployment":"demo-42","status":"blocked"}' onChange={e => update({event_payload:e.target.value})}/>
      <small id="event-format">{byteLength(payload)} / 4,096 bytes · {payload && issue ? issue : "Use made-up data only. This test runs in isolation and sends no notifications."}</small>
    </label>
    <strong>Expected decision</strong>
    <div className="studio-cases" role="group" aria-label="Expected decision">
      <button type="button" aria-pressed={!row.expect_suppressed} onClick={() => update({expect_suppressed:false})}>
        <Bell size={14}/>{eventDecisionLabel("publish")}
      </button>
      <button type="button" aria-pressed={!!row.expect_suppressed} onClick={() => update({expect_suppressed:true})}>
        <BellOff size={14}/>{eventDecisionLabel("suppress")}
      </button>
    </div>
    {row.expect_suppressed && <small>Only an explicit decision to stay silent passes. No answer text will be saved.</small>}
  </section>;
}

type Props = {
  path: string; initial: TestCase[]; tools: OfflineTool[]; latest: number; locked: boolean; signal: AbortSignal;
  onSaved: (suite: Suite) => void; onCancel: () => void;
};

export function SuiteEditor({ path, initial, tools, latest, locked, signal, onSaved, onCancel }: Props) {
  const [rows, setRows] = useState<Draft[]>(() => initial.length ? initial.map(editable) : [pristine]);
  const [index, setIndex] = useState(0);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const pending = useRef(null);
  const [stale, setStale] = useState(false);
  const row = rows[index];
  const event = row.event_payload !== undefined;
  const dialogOnly = !!(row.followups?.length || row.tool_calls?.length || row.expect_no_tool_calls || row.turn_checks?.length || row.stateText !== undefined);
  const conversations = draftConversationCount(rows);
  function patch(partial: Partial<Draft>) {
    setRows(rows.map((value,i) => i === index ? { ...value, ...partial } : value));
    setError("");
  }
  function updateCalls(tool_calls: ToolCall[]) {
    const before = row.tool_calls || [];
    if (row.stateText !== undefined && tool_calls.length < before.length) {
      const {check} = readStateDraft(row.stateText,before);
      const next = check && rebindState(check,before,tool_calls);
      if (!next) {
        setError("Update the outcome rule or remove the outcome check before deleting this call."); return;
      }
      patch({tool_calls,stateText:JSON.stringify(next,null,2)});
    } else patch({tool_calls});
  }
  function changeType(kind: string) {
    if (dialogOnly) return;
    if (kind === "event") {
      patch({ followups:undefined, turn_checks:undefined, tool_calls:undefined, ...(row.savedEvent ?? {event_payload:""}) });
    } else {
      patch({ savedEvent:{event_payload:row.event_payload,expect_suppressed:row.expect_suppressed},
        event_payload:undefined, expect_suppressed:undefined });
    }
  }
  async function publish() {
    if (busy || locked || stale || signal.aborted) return;
    const cases = rows.map(normalize);
    for (const [i,item] of cases.entries()) {
      const issue = problem(item,cases,tools);
      if (issue) {
        setIndex(i); setError("Case " + (i + 1) + " · " + issue); return;
      }
      const before = item.tool_calls || [];
      if (item.tool_calls) item.tool_calls = orderedToolCalls(before);
      const text = rows[i].stateText;
      if (text !== undefined) {
        const {issue,check} = readStateDraft(text,before);
        item.state_check = check && rebindState(check,before,item.tool_calls || []);
        if (!item.state_check) {
          setIndex(i); setError("Case " + (i + 1) + " · " + (issue || "Check the call numbers.")); return;
        }
      }
    }
    if (suiteTooLarge(cases)) { setError("Reduce the test set to 900 KiB or less, including JSON formatting."); return; }
    setError(""); setBusy(true);
    try {
      const body = withOperation(pending, { expected_version: latest, cases });
      const suite = await api<Suite>(path + "/eval-suites", { ...jsonBody(body), signal });
      if (suite.version !== latest + 1 || suite.case_count !== cases.length || !suite.sha256) throw new Error("Could not confirm the published version. Refresh before trying again.");
      if (!signal.aborted) onSaved(suite);
    } catch (err) {
      if (!signal.aborted) {
        setError(creatorError(err));
        if (err instanceof GatewayError && err.status === 412) setStale(true);
      }
    } finally { if (!signal.aborted) setBusy(false); }
  }

  return <form aria-label="Test set editor" className="studio-editor" noValidate onSubmit={e => { e.preventDefault(); void publish(); }}>
    <div className="studio-line"><h3>Draft · Set v{latest + 1}</h3>
      <button type="button" className="text-btn" disabled={busy} onClick={onCancel}>{stale ? "Discard draft and reload" : "Cancel edit"}</button></div>
    <p>Use synthetic examples. Publishing makes this the latest set for future campaigns.</p>
    <div className="studio-signal" role="status" aria-label="Conversation coverage">
      {conversations === 0 ? "Evolution needs at least two distinct conversations to test a candidate."
        : conversations === 1 ? <><strong>Diagnostic only · 1 distinct conversation</strong><p>{distinctConversationHelp}</p></>
        : <strong>{conversations} distinct conversations · One or more will be reserved for testing</strong>}
    </div>
    <fieldset disabled={busy}>
      {rows.length === 1 && row === pristine && <div className="studio-example">
        <button type="button" className="secondary" onClick={() => setRows(triageCases)}>
          <FlaskConical size={15}/> Load triage examples
        </button>
        <button type="button" className="secondary" onClick={() => setRows(briefingExamples("en"))}>
          <Bell size={15}/> Load briefing examples
        </button>
        <button type="button" className="text-btn" lang="zh-CN" onClick={() => setRows(briefingExamples("zh"))}>加载中文简报示例</button>
        <button type="button" className="secondary" onClick={() => setRows(schemaExamples)}>
          <Braces size={15}/> Load JSON examples · <span lang="zh-CN">中英示例</span>
        </button>
        {tools.some(t => t.name === "cancel_order") &&
          <button type="button" className="secondary" onClick={() => setRows([cancellationCase(tools.some(t => t.name === "release_stock"))])}>
            <FlaskConical size={15}/> Load order cancellation example
          </button>}
      </div>}
      <div className="studio-cases" role="group" aria-label="Draft cases">
        {rows.map((item,i) => <button key={i} type="button" aria-pressed={i === index} onClick={() => {setIndex(i);setError("");}}>
          {item.id || "Case " + (i + 1)}
        </button>)}
        <button type="button" disabled={rows.length >= 32} onClick={() => {
          setRows([...rows, blank()]); setIndex(rows.length); setError("");
        }}><CirclePlus size={14}/> Add case</button>
      </div>
      <div className="studio-line"><strong>Case {index + 1} of {rows.length}</strong>
        {rows.length > 1 && <button className="text-btn" type="button" onClick={() => {
          setRows(rows.filter((_,i) => i !== index)); setIndex(Math.min(index, rows.length - 2)); setError("");
        }}><Trash2 size={14}/> Remove case</button>}</div>
      <div className="studio-grid">
        <label>Case ID<input value={row.id} onChange={e => patch({ id: e.target.value })} maxLength={64} placeholder="invoice-refund"/></label>
        <label>Case type<select aria-label="Case type" value={event ? "event" : "conversation"} disabled={dialogOnly}
          onChange={e => changeType(e.target.value)}>
          <option value="conversation">Conversation</option>
          <option value="event">Event briefing</option>
        </select></label>
      </div>
      {dialogOnly && <small>Use a separate case for event briefings. They run without follow-ups or tool checks.</small>}
      <label>{event ? "Briefing instructions" : "Test prompt · Turn 1"}<textarea aria-label={event ? "Briefing instructions" : "Test prompt"} value={row.prompt} rows={3} maxLength={4096} onChange={e => patch({ prompt: e.target.value })}/>
        <small>{byteLength(row.prompt)} / 4,096 bytes</small></label>
      {event ? <EventFields row={row} update={patch}/> :
        <FollowupFields draft={{followups:row.followups || [],tool_calls:row.tool_calls,turn_checks:row.turn_checks}} update={patch}/>}
      {!row.expect_suppressed && <div className="studio-reply-check">
        <strong>{event ? "Briefing content" : "Final reply · Turn " + (1 + (row.followups?.length || 0))}</strong>
        <ReplyRule grader={row.grader} answer={row.answer} update={patch}/>
      </div>}
      {!event && <OfflineToolFields tools={tools} rows={row.tool_calls || []} turns={1 + (row.followups?.length || 0)}
        expectNone={!!row.expect_no_tool_calls} setExpectNone={checked => patch({expect_no_tool_calls:checked || undefined,tool_calls:undefined})}
        update={updateCalls}/>}
      {!event && !!row.tool_calls?.length &&
        <StateFields calls={row.tool_calls} value={row.stateText} update={stateText => patch({stateText})}/>}
      <label>Correction guidance (optional)<textarea aria-label="Correction guidance" value={row.correction ?? ""} rows={2}
        maxLength={1024} onChange={e => patch({ correction:e.target.value })}
        placeholder="Explain how the agent should approach this type of request."/>
        <small>{byteLength(row.correction || "")} / 1,024 bytes · Shared with the evolution model. Leave out the answer and private data.</small></label>
      <div className="studio-grid">
        <label>Priority<select value={row.priority ?? 1} onChange={e => patch({ priority: Number(e.target.value) })}>
          {[1,2,3,4,5].map(n => <option key={n} value={n}>{n}</option>)}
        </select></label>
        <label>Step limit<input type="number" min="0" max="128" value={row.max_steps ?? 0}
          onChange={e => patch({ max_steps: Number(e.target.value) })}/><small>0 uses the agent limit</small></label>
      </div>
      <label className="studio-check"><input type="checkbox" checked={!!row.must_pass}
        onChange={e => patch({ must_pass: e.target.checked })}/> Required to pass</label>
    </fieldset>
    {error && <p role="alert" className="error">{error}</p>}
    {locked && <p role="status">Wait for the active evaluation to finish before publishing.</p>}
    <button className="primary" disabled={busy || locked || stale}>{busy ? "Publishing…" : "Publish test set"}</button>
  </form>;
}
