import { LamposError } from "./errors.js";
import { eventMetrics, type EvalEventMetrics } from "./metrics.js";
import { checkJSONAnswer, checkSchema, toolArgumentKey } from "./schema.js";

/** Creator operations run under personal bearer credentials. */
export interface AgentBlueprint {
  system_prompt: string;
  harness_defaults?: Record<string, unknown>;
  tool_policy?: Record<string, unknown>;
  [field: string]: unknown;
}

export interface AgentVersion extends AgentBlueprint {
  agent_id: string;
  version: number;
  tool_policy: Record<string, unknown>;
  harness_defaults: Record<string, unknown>;
}

export interface AgentSnapshot {
  definition: { agent_id: string; latest_version: number; status: string; [field: string]: unknown };
  version: AgentVersion;
  binding: { agent_id: string; primary_session_id?: string; [field: string]: unknown };
}

export interface EvalToolCall {
  turn: 1 | 2 | 3 | 4;
  /** Omit on every call in a turn, or use contiguous stages starting at 1. */
  stage?: 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8;
  name: string;
  /** Exact JSON object string. Keep large numbers in their original decimal representation. */
  arguments: string;
  /** Synthetic JSON object string released only when the call matches. */
  result: string;
}

export interface EvalStateTransition {
  /** One-based index in the case's tool_calls array. */
  fixture: number;
  when?: Record<string, string>;
  set?: Record<string, string>;
  effects?: string[];
}

export interface EvalStateCheck {
  initial: Record<string, string>;
  expected: Record<string, string>;
  /** Unlisted effects must have zero occurrences. */
  expected_effects: Record<string, number>;
  transitions: EvalStateTransition[];
}

export type EvalGrader = "exact" | "contains" | "json_equal" | "json_schema";

export interface EvalTurnCheck {
  /** One-based assistant turn before the final answer. */
  turn: 1 | 2 | 3;
  answer: string;
  grader?: EvalGrader;
}

export interface EvalCase {
  id: string;
  prompt: string;
  answer: string;
  /** Optional creator hint for failed training cases, never the reference answer. */
  correction?: string;
  /** A JSON object string for offline event evaluation, distinct from a live event push. */
  event_payload?: string;
  /** Expect silence with an empty answer and exact grading. Defaults to false. */
  expect_suppressed?: boolean;
  /** Up to three additional user turns. All turns contribute to usage. */
  followups?: string[];
  tool_calls?: EvalToolCall[];
  state_check?: EvalStateCheck;
  /** Offer the pinned remote tools and fail the tool check on any proposal. */
  expect_no_tool_calls?: true;
  turn_checks?: EvalTurnCheck[];
  grader?: EvalGrader;
  max_steps?: number;
  priority?: 1 | 2 | 3 | 4 | 5;
  must_pass?: boolean;
}

export interface EvalSuiteRef {
  version: number;
  sha256: string;
  case_count: number;
  /** A single distinct conversation permits baseline grading only. */
  diagnostic_only: boolean;
  created_at: string;
}

export interface EvalSuite extends EvalSuiteRef { cases: EvalCase[] }

export type EvalContinuationMode = "checkpoint" | "disabled";
export type EvalEventDecision = "publish" | "suppress";
export type EvalReasoningEffort = "none" | "minimal" | "low" | "medium" | "high" | "xhigh";

export interface EvalCaseResult {
  id: string;
  status: "PASSED" | "FAILED" | "ERROR";
  elapsed_ms: number;
  steps: number;
  output?: string;
  model?: string;
  /** Explicit effort common to successful model requests. Omission is distinct from "none". */
  reasoning_effort?: EvalReasoningEffort;
  /** Only tool trials, including expect_no_tool_calls, report the continuation setting. */
  continuation_mode?: EvalContinuationMode;
  /** Reconstructed batches across successful requests. Repeats count again. Zero is a measurement. */
  replayed_batches?: number;
  truncated?: boolean;
  error_code?: string;
  /** Final reply matched its inline schema, independent of tool, step and intermediate checks. */
  json_schema_matched?: boolean;
  /** Observed action on a graded event. This is separate from the answer grade. */
  event_decision?: EvalEventDecision;
  /** Explicit zero measures tool restraint. An absent count is unmeasured. */
  tool_calls_expected?: number;
  tool_calls_observed?: number;
  tool_calls_matched?: number;
  /** Staged trials only. A measured zero is distinct from an absent observation. */
  tool_calls_premature?: number;
  /** Both verdicts are absent for cases without a measured state check. */
  state_matched?: boolean;
  effects_matched?: boolean;
  checked_turns?: number[];
  failed_turns?: number[];
  input_tokens?: number;
  cached_tokens?: number;
  output_tokens?: number;
  cost_micros?: number;
}

export interface EvalJob {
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
  cases?: EvalCaseResult[];
  /** Present on event job details, never on a list summary. */
  event_metrics?: EvalEventMetrics;
}

export interface EvolutionPolicy {
  enabled: boolean;
  mode: "DISABLED" | "SUGGEST_ONLY" | "AUTO_CANARY";
  allowed_targets?: ("PROMPT" | "SKILL_CRYSTALLIZATION" | "HARNESS_TUNING")[] | null;
  canary_traffic_pct?: number;
  min_canary_runs?: number;
  max_canary_days?: number;
  max_friction_rate_delta?: number;
  statistical_gate?: boolean;
  signal_threshold?: number;
  candidate_count?: number;
  max_generations?: number;
  max_prompt_growth_pct?: number;
  min_targeted_gain?: number;
  max_anchor_drop?: number;
  max_token_growth_pct?: number;
  max_latency_growth_pct?: number;
}

export interface DeveloperApp {
  app_id: string;
  name: string;
  agent_id: string;
  status: "ACTIVE" | "DISABLED";
  revision: number;
  canary_enabled?: boolean;
  created_at: string;
  updated_at: string;
}

export class AppGrant {
  readonly #key: string;
  constructor(readonly app: DeveloperApp, key: string) { this.#key = key; }
  get appKey(): string { return this.#key; }
}

function segment(id: string) {
  if (typeof id !== "string" || !/^[A-Za-z0-9][A-Za-z0-9_.-]*$/.test(id)) throw new TypeError("Invalid resource ID");
  return id;
}

function agent(id: string) {
  return "/agents/" + segment(id);
}

function revision(value: number, minimum = 1) {
  if (!Number.isSafeInteger(value) || value < minimum) throw new TypeError("Invalid revision");
  return value;
}

function operation(value: string) {
  if (!/^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(value)) throw new TypeError("An operation requires a lowercase UUID");
  return value;
}

export function suiteReference(suite: EvalSuiteRef) {
  if (!/^[a-f0-9]{64}$/.test(suite.sha256)) throw new TypeError("A suite requires its exact SHA-256 digest");
  return { suite_version: revision(suite.version), suite_sha256: suite.sha256 };
}

function json(body: unknown, expected?: number, method = "POST"): RequestInit {
  const headers: Record<string, string> = { "Content-Type": "application/json" };
  if (expected !== undefined) headers["If-Match"] = `"${revision(expected)}"`;
  return { method, headers, body: JSON.stringify(body) };
}

function checkObjectString(raw: string, limit: number, message = "Replay arguments and result must be bounded JSON object strings") {
  if (typeof raw !== "string" || /[\uD800-\uDFFF]/u.test(raw) || new TextEncoder().encode(raw).length > limit) {
    throw new TypeError(message);
  }
  let parsed: unknown;
  try { parsed = JSON.parse(raw); } catch { throw new TypeError(message); }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new TypeError(message);
}

function checkAnswer(answer: string, grader: EvalGrader) {
  if (typeof answer !== "string" || answer.length > 4096 ||
      !/\P{White_Space}/u.test(answer) || /[\0\uD800-\uDFFF]/u.test(answer) ||
      !["exact", "contains", "json_equal", "json_schema"].includes(grader)) {
    throw new TypeError("Invalid reference answer or grader");
  }
  // Budget the same literal escaping as the server's contains grader.
  const escaped = grader === "contains" ? [...answer].filter(c => "\\.+*?()|[]{}^$".includes(c)).length : 0;
  if (new TextEncoder().encode(answer).length + escaped > 4096) throw new TypeError("Reference answer is too long");
  if (grader === "json_equal") {
    checkJSONAnswer(answer);
  } else if (grader === "json_schema") {
    checkSchema(answer);
  }
}

function checkCase(item: EvalCase) {
  if (item.expect_no_tool_calls !== undefined &&
      (item.expect_no_tool_calls !== true || item.tool_calls !== undefined || item.event_payload !== undefined)) {
    throw new TypeError("expect_no_tool_calls requires true and excludes tool_calls and event_payload");
  }
  const { expect_suppressed = false, event_payload, answer, grader = "exact" } = item;
  if (typeof expect_suppressed !== "boolean" || (expect_suppressed && event_payload === undefined)) {
    throw new TypeError("Only event cases may expect suppression");
  }
  if (event_payload === undefined) {
    if (grader === "json_schema" || grader === "json_equal") checkAnswer(answer, grader);
    return;
  }
  checkObjectString(event_payload, 4096, "Event payload must be a JSON object string up to 4096 UTF-8 bytes");
  if (item.followups !== undefined || item.turn_checks !== undefined || item.tool_calls !== undefined) {
    throw new TypeError("Event cases cannot include followups, tool calls or turn checks");
  }
  if (expect_suppressed) {
    if (answer !== "" || grader !== "exact") throw new TypeError("Suppression requires an empty answer and the exact grader");
  } else {
    checkAnswer(answer, grader);
  }
}

function checkTurns(item: EvalCase) {
  const checks = item.turn_checks;
  if (checks === undefined) return;
  if (!Array.isArray(checks) || !Array.isArray(item.followups) || checks.length < 1 ||
      checks.length > item.followups.length || item.followups.length > 3) {
    throw new TypeError("Turn checks require one to three intermediate turns");
  }
  let previous = 0;
  for (const check of checks) {
    if (!check || typeof check !== "object" || !Object.hasOwn(check, "turn") || !Object.hasOwn(check, "answer") ||
        Object.keys(check).some(key => !["turn", "answer", "grader"].includes(key))) {
      throw new TypeError("Invalid turn check");
    }
    const { turn, answer, grader = "exact" } = check;
    if (!Number.isInteger(turn) || turn <= previous || turn > item.followups.length) {
      throw new TypeError("Check distinct intermediate turns in increasing order");
    }
    previous = turn;
    checkAnswer(answer, grader);
  }
}

function checkToolCalls(item: EvalCase) {
  const calls = item.tool_calls;
  if (calls === undefined) return;
  if (!Array.isArray(calls) || calls.length < 1 || calls.length > 8) {
    throw new TypeError("A tool replay requires one to eight calls");
  }
  let previous = 0, previousStage = 0;
  const seen = new Set<string>();
  for (const call of calls) {
    if (!call || Object.keys(call).length !== (Object.hasOwn(call, "stage") ? 5 : 4) ||
        !["turn", "name", "arguments", "result"].every(key => Object.hasOwn(call, key))) {
      throw new TypeError("Expected a turn, tool name, arguments and result");
    }
    const { turn, name, stage = 0 } = call;
    if (!Number.isInteger(turn) || turn < Math.max(1, previous) || turn > Math.min(4, 1 + (item.followups?.length ?? 0)) ||
        typeof name !== "string" || !/^[A-Za-z_][A-Za-z0-9_-]{0,63}$/.test(name)) {
      throw new TypeError("Invalid tool name or unordered replay turn");
    }
    if (call.stage !== undefined && (!Number.isInteger(stage) || stage < 1 || stage > 8)) {
      throw new TypeError("Tool stages must be integers from 1 to 8");
    }
    if (turn !== previous) previousStage = 0;
    else if (Boolean(stage) !== Boolean(previousStage)) {
      throw new TypeError("Stage every tool call in a turn or omit stage throughout that turn");
    }
    if (stage < previousStage || stage > previousStage + 1) {
      throw new TypeError("Tool stages must start at 1 and stay equal or advance by 1");
    }
    previous = turn;
    previousStage = stage;
    if (typeof call.arguments !== "string" || new TextEncoder().encode(call.arguments).length > 4096) {
      throw new TypeError("Replay arguments must be a bounded JSON object string");
    }
    checkObjectString(call.result, 8192);
    const key = JSON.stringify([turn, stage, name, toolArgumentKey(call.arguments)]);
    if (seen.has(key)) throw new TypeError("Duplicate replay call");
    seen.add(key);
  }
}

function stateName(name: string): boolean {
  return typeof name === "string" && /^[A-Za-z0-9._-]{1,64}$/.test(name);
}

function stateObject(value: unknown): boolean {
  return !!value && typeof value === "object" && !Array.isArray(value) &&
    (Object.getPrototypeOf(value) === Object.prototype || Object.getPrototypeOf(value) === null);
}

function stateFields(fields: Record<string, string>, initial?: Record<string, string>): boolean {
  if (!stateObject(fields)) return false;
  const entries = Object.entries(fields);
  return entries.length >= 1 && entries.length <= 32 && entries.every(([k, v]) =>
    stateName(k) && (!initial || Object.hasOwn(initial, k)) && typeof v === "string" &&
    /\P{White_Space}/u.test(v) && !/[\0\uD800-\uDFFF]/u.test(v) && new TextEncoder().encode(v).length <= 256);
}

function checkState(item: EvalCase) {
  const check = item.state_check;
  if (check === undefined) return;
  const calls = item.tool_calls;
  if (!calls?.some(call => call.stage === 1)) throw new TypeError("State checks require staged tool calls");
  if (!stateObject(check) || Object.keys(check).length !== 4 ||
      !["initial", "expected", "expected_effects", "transitions"].every(key => Object.hasOwn(check, key))) {
    throw new TypeError("Expected initial, expected, expected_effects and transitions");
  }
  const { initial, expected, expected_effects: counts, transitions } = check;
  if (!stateFields(initial) || !stateFields(expected, initial) || Object.keys(initial).length !== Object.keys(expected).length) {
    throw new TypeError("Initial and expected state must describe the same 1 to 32 fields");
  }
  if (!stateObject(counts) || Object.keys(counts).length > 32 ||
      Object.entries(counts).some(([k, n]) => !stateName(k) || !Number.isInteger(n) || n < 1 || n > 64)) {
    throw new TypeError("Expected positive effect counts up to 64");
  }
  if (!Array.isArray(transitions) || transitions.length < 1 || transitions.length > 8) {
    throw new TypeError("Expected one to eight state transitions");
  }
  const seen = new Set<number>();
  for (const change of transitions) {
    if (!stateObject(change) || Object.keys(change).some(key => !["fixture", "when", "set", "effects"].includes(key)) ||
        (change.set === undefined && change.effects === undefined)) {
      throw new TypeError("A transition must set fields or record effects");
    }
    const { fixture, when, set, effects } = change;
    if (!Number.isInteger(fixture) || fixture < 1 || fixture > calls.length || seen.has(fixture)) {
      throw new TypeError("Use a distinct one-based fixture index for each transition");
    }
    seen.add(fixture);
    if ((when !== undefined && !stateFields(when, initial)) || (set !== undefined && !stateFields(set, initial))) {
      throw new TypeError("Use fields declared in the initial state");
    }
    if (effects !== undefined && (!Array.isArray(effects) || effects.length < 1 || effects.length > 8 ||
        !Array.from(effects).every(stateName))) {
      throw new TypeError("A transition can record one to eight named effects");
    }
  }
}

function hex(bytes: Uint8Array) {
  return Array.from(bytes, byte => byte.toString(16).padStart(2, "0")).join("");
}

type RequestJSON = <T>(path: string, init: RequestInit, keys: (keyof T)[]) => Promise<T>;
const apps = "/developer/apps";
const jobKeys: (keyof EvalJob)[] = ["job_id", "agent_id", "status", "agent_version", "suite_version", "suite_sha256",
  "total", "completed", "passed", "failed", "errors", "created_at", "updated_at"];

function validTurns(turns: unknown): turns is number[] {
  return Array.isArray(turns) && turns.length > 0 && turns.length <= 3 &&
    turns.every((n, i) => Number.isInteger(n) && n > (i === 0 ? 0 : turns[i - 1]) && n <= 3);
}

function validToolEvidence(row: EvalCaseResult): boolean {
  const { continuation_mode: mode, replayed_batches: batches, tool_calls_expected: expected,
    tool_calls_observed: observed = 0, tool_calls_matched: matched = 0, tool_calls_premature: early } = row;
  if (mode !== undefined && (!["disabled", "checkpoint"].includes(mode) || row.event_decision !== undefined)) return false;
  if (batches !== undefined && (mode === undefined || !Number.isSafeInteger(batches) || batches < 0 ||
      (mode === "disabled" && batches !== 0))) return false;
  const mismatch = row.error_code === "tool_calls_mismatch" || row.error_code === "tool_and_answer_mismatch";
  const stateError = row.error_code === "business_outcome_mismatch";
  const { state_matched: state, effects_matched: effects } = row;
  if (state !== undefined || effects !== undefined || stateError) {
    if (typeof state !== "boolean" || typeof effects !== "boolean" || early === undefined ||
        stateError !== (!mismatch && !(state && effects))) return false;
  }
  if (expected === undefined) {
    return !mismatch && early === undefined && row.tool_calls_observed === undefined && row.tool_calls_matched === undefined &&
      (mode === undefined || row.status === "ERROR");
  }
  if (row.event_decision !== undefined || [expected, observed, matched].some(n => !Number.isSafeInteger(n) || n < 0) ||
      expected > 8 || matched > Math.min(observed, expected)) return false;
  if (early !== undefined && (expected === 0 || row.status === "ERROR" || !Number.isSafeInteger(early) ||
      early < 0 || early > observed - matched)) return false;
  // Older servers could publish positive fixture counts on interrupted trials.
  if (row.status === "ERROR") return expected > 0 && !mismatch;
  return mismatch === (observed !== expected || matched !== expected);
}

function validCaseVerdict(row: EvalCaseResult): boolean {
  if (!row || typeof row !== "object" || Array.isArray(row) || !["PASSED", "FAILED", "ERROR"].includes(row.status)) return false;
  const { status, error_code: code = "", checked_turns: checked, failed_turns: failed, json_schema_matched: matched } = row;
  if (typeof code !== "string" || (status === "PASSED" && code !== "") || !validToolEvidence(row)) return false;
  if (checked !== undefined && (status === "ERROR" || row.event_decision !== undefined || !validTurns(checked))) return false;
  if (failed !== undefined && (status !== "FAILED" || !validTurns(failed) || !failed.every(n => checked?.includes(n)))) return false;
  if (matched !== undefined && (typeof matched !== "boolean" || status === "ERROR" || (status === "PASSED" && !matched))) return false;
  // A tool or step failure can take precedence over an intermediate failure.
  // Only compare diagnoses that say something about the final answer.
  switch (code) {
    case "turn_checks_mismatch": return failed !== undefined && matched !== false;
    case "json_schema_mismatch": return matched === false;
    case "invalid_json_output":
    case "tool_and_answer_mismatch":
    case "answer_and_step_limit":
    case "event_decision_mismatch": return matched !== true;
    case "tool_calls_mismatch":
    case "step_limit_exceeded": return matched !== false;
    case "answer_mismatch":
    case "required_text_missing": return matched === undefined;
    default: return true;
  }
}

function jobDetail(job: EvalJob): EvalJob {
  if (job.cases !== undefined && (!Array.isArray(job.cases) || !job.cases.every(validCaseVerdict))) {
    throw new LamposError(502, "Invalid evaluation case verdict", "invalid_response");
  }
  try {
    eventMetrics(job);
  } catch {
    throw new LamposError(502, "Invalid event metrics", "invalid_response");
  }
  return job;
}

export class CreatorAPI {
  constructor(
    private readonly request: RequestJSON,
    private readonly remove: (path: string, headers?: Record<string, string>) => Promise<void>,
  ) {}

  async createAgent(agentId: string, blueprint: AgentBlueprint, opts: {
    visibility?: "PUBLIC" | "PRIVATE"; archetype?: "COMPANION" | "TASK_SPECIALIST";
  } = {}): Promise<AgentSnapshot> {
    return this.request<AgentSnapshot>("/agents", json({
      agent_id: segment(agentId), visibility: opts.visibility ?? "PRIVATE",
      archetype: opts.archetype ?? "COMPANION", version: blueprint,
    }), ["definition", "version", "binding"]);
  }

  async getAgent(agentId: string, expectedVersion?: number): Promise<AgentSnapshot> {
    const query = expectedVersion === undefined ? "" : "?version=" + revision(expectedVersion);
    return this.request<AgentSnapshot>(agent(agentId) + query, {}, ["definition", "version", "binding"]);
  }

  async publishAgent(agentId: string, blueprint: AgentBlueprint, expectedVersion: number): Promise<AgentVersion> {
    return this.request<AgentVersion>(agent(agentId) + "/versions", json(blueprint, revision(expectedVersion)),
      ["agent_id", "version", "system_prompt", "harness_defaults", "tool_policy"]);
  }

  async publishEvalSuite(agentId: string, cases: EvalCase[], opts: { expectedVersion: number; operationId: string }): Promise<EvalSuiteRef> {
    for (const item of cases) {
      checkCase(item);
      checkTurns(item);
      checkToolCalls(item);
      checkState(item);
    }
    return this.request<EvalSuiteRef>(agent(agentId) + "/eval-suites", json({
      operation_id: operation(opts.operationId), expected_version: revision(opts.expectedVersion, 0), cases,
    }), ["version", "sha256", "case_count", "diagnostic_only", "created_at"]);
  }

  async listEvalSuites(agentId: string): Promise<EvalSuiteRef[]> {
    return (await this.request<{ items: EvalSuiteRef[] }>(agent(agentId) + "/eval-suites", {}, ["items"])).items;
  }

  async getEvalSuite(agentId: string, version: number): Promise<EvalSuite> {
    return this.request<EvalSuite>(agent(agentId) + "/eval-suites/" + revision(version), {},
      ["version", "sha256", "case_count", "diagnostic_only", "created_at", "cases"]);
  }

  async startEvalJob(agentId: string, opts: { agentVersion: number; suite: EvalSuiteRef; operationId: string }): Promise<EvalJob> {
    return jobDetail(await this.request<EvalJob>(agent(agentId) + "/eval-jobs", json({
      operation_id: operation(opts.operationId), agent_version: revision(opts.agentVersion), ...suiteReference(opts.suite),
    }), jobKeys));
  }

  async listEvalJobs(agentId: string): Promise<EvalJob[]> {
    const { items } = await this.request<{ items: EvalJob[] }>(agent(agentId) + "/eval-jobs", {}, ["items"]);
    if (!Array.isArray(items) || items.some(item => !item || typeof item !== "object" || Array.isArray(item) ||
        Object.hasOwn(item, "cases") || Object.hasOwn(item, "event_metrics"))) {
      throw new LamposError(502, "Invalid evaluation summary", "invalid_response");
    }
    return items;
  }

  async getEvalJob(agentId: string, jobId: string): Promise<EvalJob> {
    return jobDetail(await this.request<EvalJob>(agent(agentId) + "/eval-jobs/" + operation(jobId), {}, jobKeys));
  }

  async cancelEvalJob(agentId: string, jobId: string): Promise<void> {
    await this.remove(agent(agentId) + "/eval-jobs/" + operation(jobId));
  }

  async getEvolutionPolicy(agentId: string): Promise<EvolutionPolicy> {
    return this.request<EvolutionPolicy>(agent(agentId) + "/evolution/policy", {}, ["enabled", "mode", "allowed_targets"]);
  }

  async setEvolutionPolicy(agentId: string, policy: EvolutionPolicy): Promise<EvolutionPolicy> {
    return this.request<EvolutionPolicy>(agent(agentId) + "/evolution/policy", json(policy, undefined, "PUT"),
      ["enabled", "mode", "allowed_targets"]);
  }

  async listApps(): Promise<DeveloperApp[]> {
    return (await this.request<{ apps: DeveloperApp[] }>(apps, {}, ["apps"])).apps;
  }

  async #issue(path: string, fields: object, expected?: number): Promise<AppGrant> {
    const key = hex(crypto.getRandomValues(new Uint8Array(32)));
    const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(key));
    const app = await this.request<DeveloperApp>(path, json({ ...fields, api_key_sha256: hex(new Uint8Array(digest)) }, expected),
      ["app_id", "name", "agent_id", "status", "revision", "created_at", "updated_at"]);
    return new AppGrant(app, key);
  }

  async createApp(name: string, agentId: string, opts: { canaryEnabled?: boolean } = {}): Promise<AppGrant> {
    return this.#issue(apps, { name, agent_id: segment(agentId), canary_enabled: opts.canaryEnabled ?? false });
  }

  async rotateApp(appId: string, expectedRevision: number): Promise<AppGrant> {
    return this.#issue(apps + "/" + segment(appId) + "/rotate", {}, revision(expectedRevision));
  }

  async revokeApp(appId: string, expectedRevision: number): Promise<void> {
    await this.remove(apps + "/" + segment(appId), { "If-Match": `"${revision(expectedRevision)}"` });
  }
}
