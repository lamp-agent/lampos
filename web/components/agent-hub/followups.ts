import type { ToolCall } from "./offlineTools";
import { objectKey, valueKey } from "./fixtureJSON.mjs";

export const maxFollowups = 3;
export const maxFollowupBytes = 1024;
export const byteLength = (value: string) => new TextEncoder().encode(value).byteLength;
export const graderLabels = { exact:"Exact answer", contains:"Contains phrase", json_equal:"Equivalent JSON", json_schema:"JSON Schema · 结构校验" };
export type Grader = keyof typeof graderLabels;
export type TurnCheck = { turn: number; answer: string; grader?: Grader };
export type TurnReceipt = { checked_turns?: number[]; failed_turns?: number[] };
export type Dialogue = { followups: string[]; turn_checks?: TurnCheck[]; tool_calls?: ToolCall[] };

const isObject = (v: unknown): v is Record<string,unknown> => !!v && typeof v === "object" && !Array.isArray(v);
const integer = (v: unknown, low: number, high: number): v is number =>
  typeof v === "number" && Number.isInteger(v) && v >= low && v <= high;

// Preflight the same bounded subset as the creator API. The schema string
// remains the author's original text. Validation never follows references.
function schemaIssue(answer: string) {
  let root: unknown;
  try { root = JSON.parse(objectKey(answer,"integer")); }
  catch { return "Use a JSON object with unique keys and integer bounds. 请使用键名唯一的 JSON 对象和整数边界。"; }
  if (!isObject(root) || root.type !== "object") return "Root type must be object. 根节点类型须为 object。";
  let count = 0;
  function check(node: unknown, depth: number): string {
    if (depth > 5 || ++count > 64) return "Limit the schema to 5 levels and 64 nodes. 最多 5 层、64 个节点。";
    if (!isObject(node)) return "Each field needs a schema object. 每个字段都需填写结构规则。";
    const only = (...keys: string[]) => Object.keys(node).every(k => k === "type" || keys.includes(k));
    const unsupported = "Remove unsupported keywords. 请移除不支持的关键字。";
    switch (node.type) {
      case "object": {
        const { properties, required } = node;
        if (!only("properties","required","additionalProperties")) return unsupported;
        if (node.additionalProperties !== false) return "Set additionalProperties to false. 请禁止额外字段。";
        if (!isObject(properties) || !integer(Object.keys(properties).length,1,32)) {
          return "Define 1–32 properties. 请定义 1–32 个字段。";
        }
        if (!Array.isArray(required) || !required.length || required.some(k => typeof k !== "string" || !Object.hasOwn(properties,k)) ||
            new Set(required).size !== required.length) {
          return "List distinct field names in required. required 需包含至少一个已定义的字段名，且不可重复。";
        }
        for (const [name,child] of Object.entries(properties)) {
          if (!name || name.includes("\0") || byteLength(name)>80 || /^\p{White_Space}|\p{White_Space}$/u.test(name)) {
            return "Use field names of 1–80 bytes without surrounding spaces. 字段名须为 1–80 字节，首尾不可留白。";
          }
          const issue = check(child,depth+1);
          if (issue) return issue;
        }
        break;
      }
      case "array": {
        if (!only("items","minItems","maxItems")) return unsupported;
        const { minItems = 0, maxItems } = node;
        if (!integer(maxItems,1,64) || !integer(minItems,0,maxItems)) {
          return "Set maxItems to 1–64 and minItems within that limit. 数组必须有上限，且下限不可超过上限。";
        }
        return check(node.items,depth+1);
      }
      case "string": {
        if (!only("minLength","maxLength","enum","const")) return unsupported;
        const { minLength = 0, maxLength } = node;
        if (!integer(minLength,0,4096) || (maxLength !== undefined && !integer(maxLength,minLength,4096))) {
          return "Use ordered length limits from 0 to 4,096. 长度范围须在 0–4,096 之间。";
        }
        const allowed = (value: unknown) => typeof value === "string" && Array.from(value).length >= minLength &&
          (maxLength === undefined || Array.from(value).length <= maxLength);
        if (node.const !== undefined && (node.enum !== undefined || !allowed(node.const))) {
          return "Use a string const within the length limits, without enum. const 须满足长度限制，不能与 enum 同用。";
        }
        if (node.enum !== undefined && (!Array.isArray(node.enum) || !integer(node.enum.length,1,32) ||
            !node.enum.every(allowed) || new Set(node.enum).size !== node.enum.length)) {
          return "Use 1–32 distinct strings within the length limits. enum 需包含 1–32 个符合长度限制的不同字符串。";
        }
        break;
      }
      case "boolean":
        if (!only("const") || (node.const !== undefined && typeof node.const !== "boolean")) {
          return "Boolean fields only accept a boolean const. 布尔字段仅可附加布尔常量。";
        }
        break;
      case "integer": case "number": {
        if (!only("minimum","maximum")) return unsupported;
        const { minimum = -1e9, maximum = 1e9 } = node;
        if (!integer(minimum,-1e9,1e9) || !integer(maximum,minimum,1e9)) {
          return "Use ordered integer bounds within ±1,000,000,000. 上下界须为 ±10 亿以内的有序整数。";
        }
        break;
      }
      default: return "Choose a supported type for each node. 每个节点须指定受支持的 type。";
    }
    return "";
  }
  return check(root,1);
}

export function answerIssue(answer: string, grader: Grader = "exact") {
  if (typeof answer !== "string" || !answer.trim() || answer.includes("\0") || byteLength(answer) > 4096) {
    if (grader === "json_schema") return "Enter a JSON Schema within 4,096 bytes. 请填写 4,096 字节以内的结构规则。";
    return "Enter an expected answer within 4,096 bytes.";
  }
  if (grader === "json_schema") return schemaIssue(answer);
  if (grader === "json_equal") {
    try { valueKey(answer); }
    catch { return "Enter valid JSON with unique keys, valid Unicode and at most 32 levels."; }
  } else if (grader === "contains") {
    if (byteLength(answer.replace(/[\\.+*?()|[\]{}^$]/g, "\\$&")) > 4096) return "Shorten the phrase to fit the literal match limit.";
  } else if (grader !== "exact") return "Choose a valid scoring rule.";
  return "";
}

export function turnCheckIssue(checks: readonly TurnCheck[] | undefined, followups: number) {
  if (checks === undefined) return "";
  if (!Array.isArray(checks) || !checks.length || checks.length > maxFollowups) return "Choose 1–3 intermediate replies or remove all checks.";
  let previous = 0;
  for (const check of checks) {
    if (!check || !Number.isInteger(check.turn) || check.turn <= previous || check.turn > followups) {
      return "Check each intermediate reply once, in order. The final reply has its own scoring rule.";
    }
    const issue = answerIssue(check.answer,check.grader);
    if (issue) return "Turn " + check.turn + " · " + issue;
    previous = check.turn;
  }
  return "";
}

export function updateCheck(checks: readonly TurnCheck[] = [], turn: number, value?: Omit<TurnCheck,"turn">) {
  const next = checks.filter(check => check.turn !== turn);
  if (value) next.push({ ...value, turn });
  return next.length ? next.sort((a,b) => a.turn - b.turn) : undefined;
}

export function followupIssue(rows: readonly string[] = []) {
  if (!Array.isArray(rows) || rows.length > maxFollowups) return "Add up to three follow-ups.";
  const invalid = rows.findIndex(text => typeof text !== "string" || !text.trim() ||
    text.includes("\0") || byteLength(text) > maxFollowupBytes);
  return invalid < 0 ? "" : "Follow-up " + (invalid + 1) + " needs 1–1,024 bytes of text.";
}

export function moveFollowup(rows: string[], index: number, direction: -1 | 1) {
  const target = index + direction;
  if (index < 0 || index >= rows.length || target < 0 || target >= rows.length) return rows;
  const next = [...rows];
  [next[index], next[target]] = [next[target], next[index]];
  return next;
}

// Moving a follow-up moves its checks and calls as one unit. The final
// answer is a separate, required rule and cannot absorb a second check.
export function changeFollowup(draft: Dialogue, index: number, direction: -1 | 0 | 1): { blocked: string } | { next: Dialogue } {
  const { followups, turn_checks, tool_calls } = draft;
  const from = index + 2, to = from + direction;
  if (from < 2 || from > followups.length + 1 || to < 2 || to > followups.length + 1) return { blocked:"" };
  if (!direction && turn_checks?.some(check => check.turn === from)) {
    return { blocked:"Remove the check for turn " + from + " before deleting this follow-up." };
  }
  if (!direction && tool_calls?.some(call => call.turn === from)) {
    return { blocked:"Reassign or remove the tool calls for turn " + from + " before deleting this follow-up." };
  }
  const remap = <T extends { turn: number }>(row: T) => {
    const turn = !direction ? row.turn - Number(row.turn > from)
      : row.turn === from ? to : row.turn === to ? from : row.turn;
    return { ...row, turn };
  };
  const rows = direction ? moveFollowup(followups,index,direction) : followups.filter((_,i) => index !== i);
  const conflict = turn_checks?.find(check => remap(check).turn > rows.length);
  if (conflict) return { blocked:"Turn " + conflict.turn + " would become final. Remove its extra check first." };
  return { next:{
    followups: rows,
    turn_checks: turn_checks?.map(remap).sort((a,b) => a.turn - b.turn),
    tool_calls: tool_calls?.map(remap),
  }};
}

export function validTurnReceipt(row: TurnReceipt, checks: readonly TurnCheck[] = []) {
  const { checked_turns: checked = [], failed_turns: failed = [] } = row;
  return Array.isArray(checked) && Array.isArray(failed) && checked.length <= checks.length &&
    failed.length <= checked.length && new Set(checked).size === checked.length && new Set(failed).size === failed.length &&
    checked.every(turn => checks.some(check => check.turn === turn)) && failed.every(turn => checked.includes(turn));
}

export function turnOutcome(row: TurnReceipt, turn: number) {
  if (!row.checked_turns?.includes(turn)) return undefined;
  return row.failed_turns?.includes(turn) ? "FAILED" : "PASSED";
}

export function changedTurns(current: TurnReceipt, previous?: TurnReceipt) {
  if (!previous) return 0;
  return current.checked_turns?.filter(turn => previous.checked_turns?.includes(turn) &&
    turnOutcome(current,turn) !== turnOutcome(previous,turn)).length || 0;
}
