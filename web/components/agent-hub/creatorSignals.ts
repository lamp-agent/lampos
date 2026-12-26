export const diagnosisReason = "creator_suite_requires_two_distinct_conversations";

// Only the baseline diagnosis identifies gaps. The count for each category
// describes what started the campaign and cannot tell us what was reproduced.
export function feedbackDiagnosis({rollout_status, reason, diagnosis_summary}: {
  rollout_status: string; reason?: string; diagnosis_summary?: string;
}) {
  if (rollout_status !== "REJECTED") return null;
  const summary = typeof diagnosis_summary === "string" ? diagnosis_summary.trim() : "";
  if (reason === "business_feedback_not_reproduced") return {
    summary,
    label: "Business feedback diagnosis",
    title: "Business feedback review",
    translation: "业务反馈复核",
    en: "The training cases did not reproduce every required issue on the baseline. No candidate was generated. Add independent cases for the gaps, then publish the updated test set. Check final answers, required or unwanted tool calls, replies to follow-ups, task milestones, output structure or synthetic events with expected briefing content as needed.",
    zh: "基线在训练题中未能逐类复现需要验证的反馈，因此未生成候选版本。请按缺项补充独立用例，检查最终答案、必要或多余的工具调用、多轮追问中的回复、任务里程碑或输出结构。涉及简报时，补充应提醒和应静默的合成事件，并为应提醒的用例写明预期正文，然后发布新版测试集。",
  };
  if (reason !== "briefing_feedback_not_reproduced") return null;
  return {
    summary,
    label: "Briefing diagnosis",
    title: "Briefing review",
    translation: "简报复核",
    en: "The baseline did not reproduce at least one type of reviewed briefing error in training. No candidate was generated. Add distinct synthetic events on both sides of the alert threshold and publish the updated test set.",
    zh: "基线在训练题中未能复现至少一类经复核的误报或漏报，因此未生成候选版本。请围绕提醒规则的边界，分别补充应提醒和应静默的独立合成事件，再发布新版测试集。",
  };
}

const efforts = ["none","minimal","low","medium","high","xhigh"] as const;
export type ModelSettings = {
  model?: string;
  reasoning_effort?: typeof efforts[number];
  continuation_mode?: "checkpoint" | "disabled";
  replayed_batches?: number;
};
type Graded = ModelSettings & { id: string; status: "PASSED" | "FAILED" | "ERROR" };

function knownModel(model?: string): model is string {
  return typeof model === "string" && !!model.trim() && !/\[redacted/i.test(model);
}

export function modelLabel({ model, reasoning_effort: effort }: ModelSettings) {
  if (!knownModel(model)) return "Model unavailable";
  if (effort === undefined) return model;
  return model + " · Reasoning effort " + (efforts.includes(effort) ? effort : "unavailable");
}

function validContinuation({ continuation_mode: mode, replayed_batches: count }: ModelSettings) {
  if (mode === undefined) return count === undefined;
  if (mode !== "checkpoint" && mode !== "disabled") return false;
  return count === undefined || (Number.isSafeInteger(count) && count >= 0 && (count === 0 || mode === "checkpoint"));
}

export function continuationLabel(row: ModelSettings) {
  if (!validContinuation(row)) return "Continuation details unavailable";
  if (!row.continuation_mode) return "";
  const mode = row.continuation_mode === "checkpoint" ? "Checkpoint" : "Disabled";
  const count = row.replayed_batches;
  return "Continuation · " + mode + " · " + (count === undefined ? "Replay count unavailable" :
    count.toLocaleString() + (count === 1 ? " batch replayed" : " batches replayed"));
}

// A provider default (field omitted) is distinct from explicit "none".
export function modelDifference(row: ModelSettings, prior: ModelSettings) {
  if (!knownModel(row.model) || row.model !== prior.model) return "Model differs or is unavailable";
  const effort = row.reasoning_effort;
  if (effort !== prior.reasoning_effort || (effort !== undefined && !efforts.includes(effort))) {
    return "Reasoning effort differs or is unavailable";
  }
  // Batch counts are observed outcomes. Older reports without a mode
  // may still be compared with one another.
  if (row.continuation_mode !== prior.continuation_mode || !validContinuation(row) || !validContinuation(prior)) {
    return "Continuation mode differs or is unavailable";
  }
  return "";
}

// Count changes by case identity. Equal pass rates can conceal regressions.
export function pairedGrades(current: readonly Graded[], previous: readonly Graded[]) {
  if (!current.length || current.length !== previous.length) return null;
  const before = new Map(previous.map(row => [row.id, row]));
  if (before.size !== previous.length) return null;
  let fixed = 0, regressed = 0, uncertain = 0;
  for (const row of current) {
    const prior = before.get(row.id);
    if (!prior || row.status === "ERROR" || prior.status === "ERROR") return null;
    before.delete(row.id);
    if (modelDifference(row,prior)) { uncertain++; continue; }
    if (row.status === prior.status) continue;
    if (row.status === "PASSED") fixed++;
    else regressed++;
  }
  return { fixed, regressed, unchanged: current.length - uncertain - fixed - regressed, uncertain };
}
export const distinctConversationHelp = "Add a different prompt or follow-up, or change the synthetic event so one case can be reserved for testing. Changing the ID, answer or scoring rule alone won’t count.";

export function diagnosticOnly(set?: { case_count: number; diagnostic_only?: boolean } | null) {
  // Older servers did not publish a flag. The count alone cannot distinguish
  // several copies of a conversation from several independent conversations.
  return set?.diagnostic_only ?? (set?.case_count === 1);
}

export type EventDecision = "publish" | "suppress";
type DecisionReceipt = { event_decision?: EventDecision };

export function eventDecisionLabel(decision?: EventDecision) {
  if (decision === "publish") return "Publish briefing";
  if (decision === "suppress") return "Stay silent";
  return "Decision unavailable";
}

export function eventDecisionChanged(row: DecisionReceipt, previous?: DecisionReceipt) {
  const a = row.event_decision, b = previous?.event_decision;
  return (a === "publish" && b === "suppress") || (a === "suppress" && b === "publish");
}

type SchemaReceipt = { status: string; json_schema_matched?: boolean };

// A failed tool or step check can coexist with a matching final JSON reply.
// Conversely an earlier checked turn is not a receipt for the final reply.
export function schemaGrade(row: SchemaReceipt) {
  if (row.status === "ERROR" || typeof row.json_schema_matched !== "boolean") return undefined;
  if (row.status === "PASSED" && !row.json_schema_matched) return undefined;
  return row.json_schema_matched ? "PASSED" : "FAILED";
}

export function schemaChanged(row: SchemaReceipt, prior?: SchemaReceipt) {
  const a = schemaGrade(row), b = prior && schemaGrade(prior);
  return !!(a && b && a !== b);
}

export function feedbackLabel(count?: number) {
  if (typeof count !== "number" || !Number.isInteger(count) || count < 1 || count > 64) return "";
  return count === 1 ? "1 issue report" : count + " issue reports";
}

const ratingLabels = {
  incorrect_answer: "Incorrect answer",
  wrong_tool: "Wrong tool",
  missed_context: "Missed context",
  incomplete_task: "Incomplete task",
  slow_response: "Slow response",
} as const;
const feedbackLabels = {
  ...ratingLabels,
  false_positive: "False alarm · 误报",
  false_negative: "Missed briefing · 漏报",
  incorrect_briefing: "Incorrect briefing content · 正文错误",
} as const;
type FeedbackReason = keyof typeof feedbackLabels;
export type FeedbackReasons = Partial<Record<FeedbackReason, number>>;

const liveLabels = {...ratingLabels, unclassified:"Unclassified"};
type LiveReason = keyof typeof liveLabels;
type LiveRatings = Record<LiveReason, number>;
export type FeedbackTrial = { baseline: LiveRatings; candidate: LiveRatings };

// Each eligible Q&A run can receive at most one negative rating. Unclassified
// ratings are explicit here, unlike the partial counts at campaign admission.
export function liveFeedbackRows(trial: FeedbackTrial, baselineRuns: number, candidateRuns: number) {
  const reasons = Object.keys(liveLabels) as LiveReason[];
  function total(arm: LiveRatings, runs: number) {
    if (!arm || !Number.isSafeInteger(runs) || runs < 0 || Object.keys(arm).length !== reasons.length) return null;
    let count = 0;
    for (const key of reasons) {
      if (!Number.isSafeInteger(arm[key]) || arm[key] < 0) return null;
      count += arm[key];
    }
    return count <= runs ? count : null;
  }
  const baseline = total(trial?.baseline,baselineRuns), candidate = total(trial?.candidate,candidateRuns);
  if (baseline === null || candidate === null) return null;
  return [
    {label:"All negative ratings",baseline,candidate},
    ...reasons.map(key => ({label:liveLabels[key],baseline:trial.baseline[key],candidate:trial.candidate[key]})),
  ];
}

// A missing breakdown on an older campaign tells us nothing about which
// ratings were classified. Never project arbitrary labels or partial totals.
export function feedbackBreakdown(total: number, raw: unknown) {
  if (!feedbackLabel(total) || !raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const keys = Object.keys(raw);
  if (!keys.length || keys.some(key => !Object.hasOwn(feedbackLabels,key))) return null;
  let remaining = total;
  const rows: { label: string; count: number }[] = [];
  for (const key of Object.keys(feedbackLabels) as FeedbackReason[]) {
    if (!Object.hasOwn(raw,key)) continue;
    const count = (raw as FeedbackReasons)[key];
    if (typeof count !== "number" || !Number.isInteger(count) || count < 1 || count > remaining) return null;
    remaining -= count;
    rows.push({label:feedbackLabels[key],count});
  }
  rows.sort((a,b) => b.count - a.count);
  if (remaining) rows.push({label:"Unclassified",count:remaining});
  return rows;
}

export function explainOutcome(reason: string, decision?: EventDecision, expectNoCalls = false) {
  switch (reason) {
    case diagnosisReason: return distinctConversationHelp;
    case "canary business outcome regression: duplicate":
      return "The app reported a duplicate action on the candidate. 业务方确认候选版本重复执行了操作。";
    case "canary business outcome regression: unintended":
      return "The app reported an unintended action on the candidate. 业务方确认候选版本执行了非预期操作。";
    case "canary business outcome regression: failure_rate":
      return "The candidate exceeded the allowed business failure rate. 候选版本的业务失败率增幅超过策略上限。";
    case "canary briefing content regression exceeded policy: incorrect_briefing":
      return "The candidate’s briefing content error rate increased beyond the allowed margin. 候选版本的简报正文错误率增幅超过策略上限。";
    case "step_limit_exceeded": return "The run exceeded the step limit.";
    case "answer_mismatch": return "The answer did not match the expected result.";
    case "answer_and_step_limit": return "The answer did not match and the run exceeded the step limit.";
    case "invalid_json_output": return "The reply was not valid JSON. 回答不是有效的 JSON。";
    case "json_schema_mismatch": return "The reply did not match the JSON Schema. 回答不符合预期结构。";
    case "required_text_missing": return "The reply was missing the required phrase.";
    case "incomplete_trajectory": return "The run did not record enough steps to verify the result.";
    case "business_outcome_mismatch": return "Check the simulated final state and effect counts. 业务终态或副作用次数未达到预期。";
    case "tool_calls_mismatch": return expectNoCalls ? "The agent proposed a tool call when none was expected." :
      "The tool calls did not match the expected turns, names, arguments or stage order.";
    case "tool_and_answer_mismatch": return expectNoCalls ? "The agent proposed a tool call when none was expected and the final answer failed its check." :
      "Both the tool calls and the final answer missed their checks.";
    case "tool_configuration_invalid": return expectNoCalls ? "Check that the runtime profile allows every published business tool before rerunning." :
      "Review the published tools and parameters for this agent version before rerunning.";
    case "turn_checks_mismatch": return "An earlier reply failed its check. Review the marked turns above.";
    case "event_decision_mismatch":
      if (decision === "publish") return "The agent drafted a briefing when it should have stayed silent.";
      if (decision === "suppress") return "The agent stayed silent when a briefing was expected.";
      return "The briefing decision did not match the expected action.";
    default: return reason;
  }
}
