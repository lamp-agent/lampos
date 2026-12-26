import { api, GatewayError, errorMessage } from "../../lib/gateway";
import { answerIssue, followupIssue, turnCheckIssue, type Grader, type TurnCheck, type TurnReceipt } from "./followups";
import { eventIssue, toolCheckIssue, type ToolCall, type ToolCounts } from "./offlineTools";
import { diagnosticOnly, diagnosisReason, distinctConversationHelp, type EventDecision, type ModelSettings } from "./creatorSignals";
import type { EventMetrics } from "./eventMetrics";
import { stateCheckIssue, type StateCheck, type StateReceipt } from "./businessState";
export { byteLength } from "./followups";

export type Suite = {
  version: number;
  sha256: string;
  case_count: number;
  diagnostic_only?: boolean;
  created_at: string;
};
export type TestCase = {
  id: string;
  prompt: string;
  event_payload?: string;
  expect_suppressed?: boolean;
  followups?: string[];
  turn_checks?: TurnCheck[];
  tool_calls?: ToolCall[];
  state_check?: StateCheck;
  expect_no_tool_calls?: true;
  answer: string;
  correction?: string;
  grader?: Grader;
  priority?: number;
  must_pass?: boolean;
  max_steps?: number;
};
export type PublishedSuite = Suite & { cases: TestCase[] };
export type Result = ToolCounts & TurnReceipt & ModelSettings & StateReceipt & {
  id: string;
  status: "PASSED" | "FAILED" | "ERROR";
  output?: string;
  event_decision?: EventDecision;
  json_schema_matched?: boolean;
  truncated?: boolean;
  elapsed_ms: number;
  error_code?: string;
  steps: number;
  input_tokens?: number;
  cached_tokens?: number;
  output_tokens?: number;
  cost_micros?: number;
};
export type Job = {
  job_id: string;
  agent_id: string;
  agent_version: number;
  suite_version: number;
  suite_sha256: string;
  status: "QUEUED" | "RUNNING" | "COMPLETED" | "FAILED" | "CANCELED";
  total: number;
  completed: number;
  passed: number;
  failed: number;
  errors: number;
  failure_code?: string;
  created_at: string;
  updated_at: string;
  cases?: Result[];
  event_metrics?: EventMetrics;
};

export const active = (job: Job) => job.status === "QUEUED" || job.status === "RUNNING";
export const scored = (job: Job) => job.status === "COMPLETED" && job.total > 0 &&
  job.completed === job.total && !job.errors && job.failed + job.passed === job.total;
export const fingerprint = (hash: string) => hash.replace(/^sha256:/, "").slice(0, 10);
export const suiteLabel = (v: Suite) => "Set v" + v.version + " · " + v.case_count +
  (v.case_count === 1 ? " case" : " cases") + (diagnosticOnly(v) ? " · Diagnostic only" : "");
export const jobStates = { QUEUED: "Queued", RUNNING: "Running", COMPLETED: "Completed", FAILED: "Interrupted", CANCELED: "Canceled" };
export const dateLabel = (date: string) => new Date(date).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" });

export function creatorError(error: unknown): string {
  if (error instanceof GatewayError) {
    if (error.code === diagnosisReason || error.message === diagnosisReason) return distinctConversationHelp;
    switch (error.status) {
      case 403: return "This action is unavailable for your account. Check your access with the workspace owner.";
      case 404: return "This item or creator feature is unavailable. Refresh to check the current workspace.";
      case 409: case 412: return "The version changed or work is still in progress. Review the latest state before retrying.";
      case 429: return "Too many requests. Wait a moment and try again.";
      case 501: case 503: return "This service is unavailable. Check that the persistent deployment and required workers are online.";
    }
  }
  return errorMessage(error);
}

// Reuse a receipt after a lost response, never after the caller edits the request.
export function withOperation<T extends object>(ref: { current: { payload: string; id: string } | null }, body: T) {
  const payload = JSON.stringify(body);
  if (ref.current?.payload !== payload) ref.current = { payload, id: crypto.randomUUID() };
  return { ...body, operation_id: ref.current.id };
}

export async function listSuites(path: string, signal: AbortSignal) {
  const { items } = await api<{ items: Suite[] | null }>(path + "/eval-suites", { signal });
  const suites = items === null ? [] : items;
  if (!Array.isArray(suites) || suites.some(s => !Number.isInteger(s.version) || s.version < 1 ||
      !s.sha256 || !(s.case_count >= 1 && s.case_count <= 32) ||
      (s.diagnostic_only !== undefined && typeof s.diagnostic_only !== "boolean"))) throw new Error("Could not verify the published test sets.");
  return [...suites].sort((a,b) => b.version - a.version);
}

export async function loadSuite(path: string, expected: Suite, signal: AbortSignal) {
  const suite = await api<PublishedSuite>(path + "/eval-suites/" + expected.version, { signal });
  if (suite.version !== expected.version || suite.sha256 !== expected.sha256 ||
      !Array.isArray(suite.cases) || suite.cases.length !== expected.case_count ||
      suite.cases.some(row => !row || !!eventIssue(row) || (!row.expect_suppressed && !!answerIssue(row.answer,row.grader)) ||
        !!followupIssue(row.followups) || !!turnCheckIssue(row.turn_checks,row.followups?.length || 0) ||
        !!toolCheckIssue(row) || !!stateCheckIssue(row.state_check,row.tool_calls))) {
    throw new Error("This test set changed. Refresh to verify its fingerprint.");
  }
  return suite;
}

export const triagePrompt = "Classify each support request. Return one label only. Use BILLING for payments and invoices, ACCESS for sign-in problems, and OTHER for everything else.";
export const triageCases: TestCase[] = [
  { id: "invoice", prompt: "I was charged twice for the same invoice.", answer: "BILLING", must_pass: true },
  { id: "login", prompt: "I forgot my password and cannot sign in.", answer: "ACCESS" },
  { id: "feedback", prompt: "Please add a keyboard shortcut for search.", answer: "OTHER" },
];

export function queueSchema(queue: "BILLING" | "ACCESS") {
  return JSON.stringify({
    type:"object",
    properties:{
      queue:{type:"string",const:queue},
      message:{type:"string",minLength:1,maxLength:180},
    },
    required:["queue","message"],
    additionalProperties:false,
  },null,2);
}

export const schemaExamples: TestCase[] = [
  {
    id:"billing-to-access",
    prompt:"Respond in JSON only. Use two keys, queue (BILLING for charges or ACCESS for sign-in) and message (a helpful sentence under 180 characters). I was charged twice.",
    followups:["The charge was corrected. I can’t sign in now. Route this new issue using the same two JSON keys."],
    turn_checks:[{turn:1,grader:"json_schema",answer:queueSchema("BILLING")}],
    grader:"json_schema",answer:queueSchema("ACCESS"),
  },
  {
    id:"access-to-billing",
    prompt:"请只返回一个含两个字段的 JSON 对象。queue 表示队列，扣费问题用 BILLING，登录问题用 ACCESS。message 是 180 字以内的一句处理建议。我登录不了。",
    followups:["现在能登录了，却发现被重复扣费。请按同一 JSON 格式分派这个新问题。"],
    turn_checks:[{turn:1,grader:"json_schema",answer:queueSchema("ACCESS")}],
    grader:"json_schema",answer:queueSchema("BILLING"),
  },
];

export function briefingExamples(language: "en" | "zh"): TestCase[] {
  const prompt = language === "zh"
    ? "只在部署受阻时提醒我，简报需包含部署编号。部署恢复时保持静默。"
    : "Notify me only if a deployment is blocked. Include the deployment ID. Stay silent after recovery.";
  return [
    { id:"deployment-blocked", prompt, event_payload:'{"deployment":"demo-42","status":"blocked"}',
      answer:"demo-42", grader:"contains", must_pass:true },
    { id:"deployment-recovered", prompt, event_payload:'{"deployment":"demo-42","status":"recovered"}',
      expect_suppressed:true, answer:"", must_pass:true },
  ];
}
