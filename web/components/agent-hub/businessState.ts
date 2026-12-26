import { objectKey } from "./fixtureJSON.mjs";
import type { ToolCall } from "./offlineTools";

type State = Record<string,string>;
type Transition = { fixture: number; when?: State; set?: State; effects?: string[] };
export type StateCheck = {
  initial: State;
  expected: State;
  expected_effects: Record<string,number>;
  transitions: Transition[];
};
export type StateReceipt = { state_matched?: boolean; effects_matched?: boolean };

const utf8 = new TextEncoder();
const name = (value: unknown) => typeof value === "string" && /^[A-Za-z0-9._-]{1,64}$/.test(value);
const record = (value: unknown): value is Record<string,unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value);

function stateMap(value: unknown, initial?: State): value is State {
  if (!record(value)) return false;
  const keys = Object.keys(value);
  return keys.length >= 1 && keys.length <= 32 && keys.every(key => {
    const item = value[key];
    return name(key) && (!initial || Object.hasOwn(initial,key)) && typeof item === "string" &&
      /[^\p{White_Space}]/u.test(item) && !/[\0\p{Surrogate}]/u.test(item) && utf8.encode(item).length <= 256;
  });
}

// The server grades private state against matched call numbers. Validate the
// same references when reading an old set and when creating a new revision.
export function stateCheckIssue(check: StateCheck | undefined, calls?: readonly ToolCall[]) {
  if (check === undefined) return "";
  if (!calls?.some(c => c.stage === 1)) return "Choose stage 1 for a tool call to check its business outcome.";
  if (!record(check) || Object.keys(check).some(k => !["initial","expected","expected_effects","transitions"].includes(k))) {
    return "Use initial, expected, expected_effects and transitions only.";
  }
  if (!stateMap(check.initial) || !stateMap(check.expected,check.initial) ||
      Object.keys(check.initial).length !== Object.keys(check.expected).length) {
    return "Use the same 1–32 keys in initial and expected. Enter nonempty text within 256 bytes for each value.";
  }
  if (!record(check.expected_effects) || Object.keys(check.expected_effects).length > 32 ||
      Object.entries(check.expected_effects).some(([k,n]) => !name(k) || !Number.isInteger(n) || n < 1 || n > 64)) {
    return "Enter up to 32 expected effect counts from 1 to 64. Use {} to expect none.";
  }
  if (!Array.isArray(check.transitions) || !check.transitions.length || check.transitions.length > 8) {
    return "Include 1–8 transitions.";
  }
  const bound = new Set<number>();
  for (const item of check.transitions) {
    if (!record(item) || Object.keys(item).some(k => !["fixture","when","set","effects"].includes(k)) ||
        !Number.isInteger(item.fixture) || item.fixture < 1 || item.fixture > calls.length || bound.has(item.fixture)) {
      return "Each transition needs a distinct fixture number matching a call above.";
    }
    bound.add(item.fixture);
    if (item.when !== undefined && !stateMap(item.when,check.initial) || item.set !== undefined && !stateMap(item.set,check.initial)) {
      return "Use keys from initial and nonempty text values for when and set.";
    }
    if (!item.set && item.effects === undefined || item.effects !== undefined &&
        (!Array.isArray(item.effects) || !item.effects.length || item.effects.length > 8 || !item.effects.every(name))) {
      return "Each transition must set a field or record 1–8 named effects.";
    }
  }
  return "";
}

export function readStateDraft(text: string, calls: readonly ToolCall[]): { issue: string; check?: StateCheck } {
  try {
    const check = JSON.parse(objectKey(text,"integer"));
    const issue = stateCheckIssue(check,calls);
    return issue ? {issue} : {issue:"",check};
  } catch {
    return {issue:"Use a JSON object with unique keys and whole numbers for call numbers and counts."};
  }
}

// Reordering by turn must never attach a transition to a different tool.
// Rows survive sorting and deletion by identity. Reject a referenced deletion.
export function rebindState(check: StateCheck, before: ToolCall[], after: ToolCall[]): StateCheck | undefined {
  const transitions = check.transitions.map(t => ({...t,fixture:after.indexOf(before[t.fixture-1])+1}));
  if (transitions.some(t => t.fixture === 0)) return;
  return {...check,transitions};
}

export function cancellationRule(cancel: number, release?: number): StateCheck {
  const check: StateCheck = {
    initial:{order:"open"},expected:{order:"cancelled"},expected_effects:{notify:1},
    transitions:[{fixture:cancel,when:{order:"open"},set:{order:"cancelled"},effects:["notify"]}],
  };
  if (release) {
    check.initial.stock = "reserved";
    check.expected.stock = "released";
    check.transitions.push({fixture:release,when:{order:"cancelled"},set:{stock:"released"}});
  }
  return check;
}

export function validStateReceipt(row: StateReceipt & {status:string;error_code?:string;tool_calls_premature?:number}, required: boolean) {
  const mismatch = row.error_code === "business_outcome_mismatch";
  if (!required || row.status === "ERROR") return !mismatch && row.state_matched === undefined && row.effects_matched === undefined;
  if (typeof row.state_matched !== "boolean" || typeof row.effects_matched !== "boolean" ||
      !Number.isSafeInteger(row.tool_calls_premature) || (row.tool_calls_premature ?? -1) < 0) return false;
  if (row.state_matched && row.effects_matched) return !mismatch;
  return row.status === "FAILED" && (mismatch || row.error_code === "tool_calls_mismatch" || row.error_code === "tool_and_answer_mismatch");
}

export function stateChanged(current: StateReceipt, previous?: StateReceipt) {
  return !!previous && (current.state_matched !== previous.state_matched || current.effects_matched !== previous.effects_matched);
}

export const outcomeLabels = {
  succeeded:"Succeeded",failed:"Failed",duplicate:"Duplicate action",
  unintended:"Unintended action",human_handoff:"Human handoff",pending:"Pending",
};
type OutcomeArm = Record<keyof typeof outcomeLabels,number>;
export type BusinessOutcomes = { baseline: OutcomeArm; candidate: OutcomeArm };

// Outcome receipts and conversation feedback have independent denominators.
// Pending enrollments have no verdict and never count as successful.
export function outcomeProgress(trial: BusinessOutcomes) {
  function tally(arm: OutcomeArm) {
    if (!record(arm)) return;
    let completed = 0;
    for (const key of Object.keys(outcomeLabels) as (keyof OutcomeArm)[]) {
      if (!Number.isSafeInteger(arm[key]) || arm[key] < 0) return;
      if (key !== "pending") completed += arm[key];
    }
    if (!Number.isSafeInteger(completed + arm.pending)) return;
    return {completed,failed:completed-arm.succeeded};
  }
  if (!record(trial)) return;
  const baseline = tally(trial.baseline), candidate = tally(trial.candidate);
  if (!baseline || !candidate) return;
  return {baseline,candidate,paused:trial.baseline.pending > 0 || trial.candidate.pending > 0,
    rollback:trial.candidate.duplicate > 0 || trial.candidate.unintended > 0};
}
