import type { TestCase } from "./quality";
import { objectKey } from "./fixtureJSON.mjs";

export type OfflineTool = { name: string; parameters_schema?: unknown };
export type ToolCall = { turn: number; name: string; arguments: string; result: string };
export type ToolCounts = {
  tool_calls_expected?: number;
  tool_calls_observed?: number;
  tool_calls_matched?: number;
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
  if (row.followups !== undefined || row.turn_checks !== undefined || row.tool_calls !== undefined) {
    return "Use a separate case for follow-ups, reply checks and tool calls.";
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

// A draft may be entered in any order. Publication sorts it by turn after
// validation, so issue positions always refer to the visible editor rows.
export function toolCallIssue(rows: readonly ToolCall[] | undefined, turnCount: number, draftTools?: readonly OfflineTool[]) {
  if (rows === undefined) return "";
  if (!Array.isArray(rows) || !rows.length || rows.length > maxToolCalls) return "Include 1–8 tool calls or remove the tool check.";
  const seen = new Set<string>();
  for (const [i,row] of rows.entries()) {
    const label = "Tool call " + (i + 1) + " · ";
    if (!row || !Number.isInteger(row.turn) || row.turn < 1 || row.turn > Math.min(4,turnCount)) return label + "Choose a turn in this case.";
    if (!draftTools && i && row.turn < rows[i-1].turn) return label + "Order the calls by turn.";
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
        const id = JSON.stringify([row.turn,row.name,key]);
        if (seen.has(id)) return label + "These arguments repeat a call to the same tool in this turn.";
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
export function suiteTooLarge(normalized: readonly object[]) {
  const raw = JSON.stringify(normalized,(key,value) =>
    key === "event_payload" ? eventKey(value) :
    (key === "max_steps" && value === 0) || ((key === "must_pass" || key === "expect_suppressed") && value === false) ? undefined : value
  ).replace(/[<>&\u2028\u2029]/gu, "\\u0000");
  return utf8.encode(raw).byteLength > 900 * 1024;
}

export function toolReceipt(row: ToolCounts) {
  const expected = row.tool_calls_expected;
  if (!expected || !Number.isSafeInteger(expected) || expected < 1 || expected > maxToolCalls) return null;
  // Expected > 0 denotes a receipt. The service omits zero counters.
  const observed = row.tool_calls_observed ?? 0, matched = row.tool_calls_matched ?? 0;
  if (!Number.isSafeInteger(observed) || !Number.isSafeInteger(matched) || matched < 0 || matched > Math.min(observed,expected)) return null;
  return { expected, observed, matched };
}

export function toolCountsChanged(current: ToolCounts, previous?: ToolCounts) {
  const a = toolReceipt(current), b = previous && toolReceipt(previous);
  return !!(a && b && (a.observed !== b.observed || a.matched !== b.matched || a.expected !== b.expected));
}
