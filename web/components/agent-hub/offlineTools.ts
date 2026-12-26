import type { TestCase } from "./quality";
import { objectKey } from "./fixtureJSON.mjs";

export type OfflineTool = { name: string; parameters_schema?: unknown };
export type ToolCall = { turn: number; stage?: number; name: string; arguments: string; result: string };
export type ToolCounts = {
  tool_calls_expected?: number;
  tool_calls_observed?: number;
  tool_calls_matched?: number;
  tool_calls_premature?: number;
};

export const maxToolCalls = 8;
export const argumentBytes = 4096;
export const resultBytes = 8192;
const utf8 = new TextEncoder();

export const eventBytes = 4096;

// Events keep the number literal the agent sees. Tool argument matching
// instead compares equivalent decimals. Neither may coerce large IDs to JS numbers.
function eventKey(payload: string) {
  if (typeof payload !== "string" || utf8.encode(payload).byteLength > eventBytes) return "";
  try {
    const key = objectKey(payload,"literal").replace(/\u2028/g,"\\u2028").replace(/\u2029/g,"\\u2029");
    return utf8.encode(key).byteLength <= eventBytes ? key : "";
  } catch { return ""; }
}

export function eventIssue(row: TestCase) {
  if (row.expect_suppressed !== undefined && typeof row.expect_suppressed !== "boolean") return "Choose an expected decision.";
  if (row.event_payload === undefined) return row.expect_suppressed ? "Only an event briefing can expect silence." : "";
  if (row.followups !== undefined || row.turn_checks !== undefined || row.tool_calls !== undefined ||
      row.expect_no_tool_calls !== undefined || row.state_check !== undefined) {
    return "Use a separate case for follow-ups, reply checks and tool checks.";
  }
  if (!eventKey(row.event_payload)) return "Use a JSON object within 4,096 bytes, with unique keys and at most 32 levels.";
  if (row.expect_suppressed && (row.answer !== "" || (row.grader !== undefined && row.grader !== "exact"))) {
    return "A silent event requires an empty answer and exact scoring.";
  }
  return "";
}

// Preview only. A published set uses the server's decision. Match the ordered
// user turns of AgentSuiteCase.ConversationKey and leave the submitted text intact.
export function draftConversationCount(rows: readonly { prompt: string; followups?: readonly string[]; event_payload?: string }[]) {
  const keys = new Set<string>();
  for (const row of rows) {
    const turns = [row.prompt, ...(row.followups || [])].map(text =>
      // Go applies simple lowercase per rune. JS also expands dotted I and
      // applies contextual final sigma, which would split these duplicates.
      text.replace(/\p{White_Space}+/gu, " ").replace(/^ | $/gu, "")
        .replaceAll("İ","i").replaceAll("Σ","σ").toLowerCase()
    );
    const event = row.event_payload === undefined ? null : eventKey(row.event_payload);
    if (turns.every(Boolean) && event !== "") keys.add(JSON.stringify([turns,event]));
  }
  return keys.size;
}

export function toolCheckIssue(row: TestCase, tools?: readonly OfflineTool[]) {
  if (row.expect_no_tool_calls === undefined) return toolCallIssue(row.tool_calls,1 + (row.followups?.length || 0),tools);
  if (row.expect_no_tool_calls !== true || row.tool_calls !== undefined || row.event_payload !== undefined) {
    return "Use the no-call check only on a conversation without expected tool calls.";
  }
  return tools && !tools.length ? "Publish a business tool or clear the no-call check." : "";
}

// Publication groups draft rows by turn without reordering calls within it.
// Stage checks refer to the visible row even when turns are interleaved.
export function toolCallIssue(rows: readonly ToolCall[] | undefined, turnCount: number, draftTools?: readonly OfflineTool[]) {
  if (rows === undefined) return "";
  if (!Array.isArray(rows) || !rows.length || rows.length > maxToolCalls) return "Include 1–8 tool calls or remove the tool check.";
  const seen = new Set<string>();
  const stages = new Map<number,number>();
  for (const [i,row] of rows.entries()) {
    const label = "Tool call " + (i + 1) + " · ";
    if (!row || !Number.isInteger(row.turn) || row.turn < 1 || row.turn > Math.min(4,turnCount)) return label + "Choose a turn in this case.";
    if (!draftTools && i && row.turn < rows[i-1].turn) return label + "Order the calls by turn.";
    if (row.stage !== undefined && (!Number.isInteger(row.stage) || row.stage < 1 || row.stage > maxToolCalls)) {
      return label + "Choose a stage from 1 to 8 or leave it unset.";
    }
    const stage = row.stage ?? 0, previous = stages.get(row.turn);
    if (previous !== undefined && (previous === 0) !== (stage === 0)) {
      return label + "Set stages for every call in turn " + row.turn + " or leave them all unset.";
    }
    if (stage < (previous ?? 0) || stage > (previous ?? 0) + 1) {
      return label + "Start turn " + row.turn + " at stage 1. Repeat a stage or advance by one.";
    }
    stages.set(row.turn,stage);
    if (typeof row.name !== "string" || !/^[A-Za-z_][A-Za-z0-9_-]{0,63}$/.test(row.name) ||
        (draftTools && !draftTools.some(t => t.name === row.name))) return label + "Choose a published business tool.";
    for (const [field, value, max] of [
      ["Arguments",row.arguments,argumentBytes], ["Result",row.result,resultBytes],
    ] as const) {
      if (typeof value !== "string" || utf8.encode(value).byteLength > max) {
        return label + field + " must be within " + max.toLocaleString("en-US") + " bytes.";
      }
      let key: string;
      try { key = objectKey(value); }
      catch { return label + field + " must be a valid JSON object with unique keys and at most 32 levels."; }
      if (field === "Arguments") {
        const id = JSON.stringify([row.turn,stage,row.name,key]);
        if (seen.has(id)) return label + "These arguments repeat a call to the same tool in this " + (stage ? "stage." : "turn.");
        seen.add(id);
      }
    }
  }
  return "";
}

export function orderedToolCalls(rows: readonly ToolCall[]) {
  return [...rows].sort((a,b) => a.turn - b.turn);
}

// The service marshals normalized cases with Go's HTML escaping enabled.
// Zero step limits and false "must pass" flags are omitted on that wire.
export function suiteTooLarge(normalized: readonly TestCase[]) {
  // Restrict wire defaults to case fields. Business state keys are user-defined.
  const raw = JSON.stringify(normalized.map(row => ({
    ...row,event_payload:row.event_payload === undefined ? undefined : eventKey(row.event_payload),
    max_steps:row.max_steps || undefined,must_pass:row.must_pass || undefined,expect_suppressed:row.expect_suppressed || undefined,
  }))).replace(/[<>&\u2028\u2029]/gu, "\\u0000");
  return utf8.encode(raw).byteLength > 900 * 1024;
}

export function toolReceipt(row: ToolCounts) {
  const expected = row.tool_calls_expected;
  // Only observed and matched may omit measured zeros.
  if (expected === undefined || !Number.isSafeInteger(expected) || expected < 0 || expected > maxToolCalls) return null;
  const { tool_calls_observed: observed = 0, tool_calls_matched: matched = 0 } = row;
  if (!Number.isSafeInteger(observed) || !Number.isSafeInteger(matched) || matched < 0 || matched > Math.min(observed,expected)) return null;
  const premature = row.tool_calls_premature;
  if (premature !== undefined && (!Number.isSafeInteger(premature) || premature < 0 || premature > observed - matched || !expected)) return null;
  return { expected, observed, matched, ...(premature !== undefined ? {premature} : {}) };
}

export function validToolReceipt(row: ToolCounts & {status: string; error_code?: string; json_schema_matched?: boolean}, test: TestCase) {
  const expected = test.expect_no_tool_calls ? 0 : test.tool_calls?.length;
  const toolFailure = row.error_code === "tool_calls_mismatch" || row.error_code === "tool_and_answer_mismatch";
  if (row.tool_calls_expected === undefined) {
    return !toolFailure && (row.status === "ERROR" || expected === undefined) &&
      row.tool_calls_observed === undefined && row.tool_calls_matched === undefined && row.tool_calls_premature === undefined;
  }
  // A scored assertion requires its own measurement, including a zero that
  // an older intermediary could have dropped. Never infer it from the suite.
  const calls = toolReceipt(row);
  if (!calls || calls.expected !== expected) return false;
  const staged = test.tool_calls?.some(call => call.stage !== undefined) ?? false;
  if (staged !== (calls.premature !== undefined)) return false;
  if (calls.premature && !test.tool_calls?.some(call => (call.stage ?? 0) > 1)) return false;
  // Older unordered fixture jobs could retain partial counts after interruption.
  if (row.status === "ERROR") return expected > 0 && !staged && !toolFailure;
  const mismatch = calls.matched !== expected || calls.observed !== expected;
  if (row.status === "PASSED") return !mismatch && !row.error_code;
  if (row.status !== "FAILED" || mismatch !== toolFailure) return false;
  return !toolFailure || test.grader !== "json_schema" || row.json_schema_matched === (row.error_code === "tool_calls_mismatch");
}

export function toolCountsChanged(current: ToolCounts, previous?: ToolCounts) {
  const a = toolReceipt(current), b = previous && toolReceipt(previous);
  return !!(a && b && (a.observed !== b.observed || a.matched !== b.matched ||
    a.expected !== b.expected || a.premature !== b.premature));
}
