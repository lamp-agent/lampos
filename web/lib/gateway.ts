export interface Run {
  id: string;
  session_id: string;
  status: "QUEUED" | "RUNNING" | "WAITING_REMOTE_JOB" | "WAITING_TIMER" | "WAITING_SUBAGENTS" | "WAITING_APPROVAL" | "WAITING_USER_INPUT" | "COMPLETED" | "COMPLETED_SUPPRESSED" | "FAILED" | "CANCELED" | "QUARANTINED_POISON_PILL";
  checkpoint_step: number;
  lease_epoch: number;
  crash_takeover_count?: number;
  interaction?: Interaction;
  last_error?: string;
}

export interface Interaction {
  interaction_id: string;
  call_id: string;
  kind: "ask_user" | "hitl_required";
  tool_name?: string;
  question?: string;
  options?: { id: string; label: string; description?: string }[];
  allow_multiple?: boolean;
  allow_freeform?: boolean;
  allowed_decisions?: ("APPROVE" | "MODIFY_AND_APPROVE" | "REJECT")[];
  proposed_args?: unknown;
  risk_reason?: string;
  severity?: "HIGH";
  security_warning?: string;
}

export interface QueuedTurn {
  id: string;
  session_id: string;
  text: string;
  position: number;
  attachment_count: number;
}

export interface Session {
  id: string;
  agent_id: string;
  agent_version: number;
  dot_id: string;
  kind: "PRIMARY_DOT" | "TASK_SUBSESSION";
  status: string;
  title?: string;
  app_id?: string;
  parent_session_id?: string;
  forked_from_session_id?: string;
  fork_point_seq_no?: number;
  active_head_seq_no?: number;
  last_seq_no?: number;
  lineage_revision?: number;
  latest_run?: Run;
  pending_approval_run?: Run;
}

export interface Me {
  lumi_home?: { agent_id: string; version: number; primary_session_id?: string };
  loopback_chat?: boolean;
  user: { id: string; tenant_id: string };
  dot: { id: string; user_id: string };
  primary_session: Session;
}

export interface HistoryEvent {
  session_id: string;
  source_session_id?: string;
  id: string;
  seq_no: number;
  run_id?: string;
  subtype?: string;
  personal_pulse?: boolean;
  role: "system" | "user" | "assistant" | "tool";
  modality: string;
  call?: { call_id: string; turn_id: string; ttfa_ms?: number };
  text?: string;
  media?: { uri: string; mime: string }[];
  tool?: { ToolCalls?: { ID: string; Name: string }[]; ToolCallID?: string };
}

export interface PlanItem {
  item_id: string; position: number; title: string;
  status: "pending" | "in_progress" | "completed" | "blocked" | "skipped";
  required?: boolean; assigned_agent_id?: string; acceptance_criteria?: string; outcome_note?: string;
}
export interface Plan { revision: number; goal: string; items: PlanItem[] }
export interface Member {
  task_key: string; target_agent_id: string; status: string; child_session_id?: string;
  child_run_id?: string; max_token_budget?: number; summary_text?: string; detail_artifact_uri?: string;
}
export interface Swarm {
  swarm_group_id: string; join_policy: "ALL" | "QUORUM"; quorum_count?: number;
  status: string; timeout_at?: string; members: Member[];
}
export interface PortPreview { preview_id: string; port: number; label?: string; visibility?: string }

export interface StreamEvent {
  seq_no: number;
  type: string;
  session_id: string;
  run_id: string;
  data: Partial<Plan & Swarm & PortPreview> & Omit<Partial<Interaction>, "kind"> & { decision?: string; canvas_id?:string; current_revision?:number; title?:string; kind?: string; id?: string; text?: string; step?: number; status?: string; result?: { status?: string }; lease_epoch?: number; event_id?: string; slot_id?: string; component_type?: string; props?: Record<string, unknown>; event?: HistoryEvent; checkpoint_id?: string; files_changed_count?: number; lines_added?: number; lines_deleted?: number };
}

interface Tokens {
  access_token: string;
  refresh_token: string;
}

export const tokenKey = "lamp.session.v1";
const deviceKey = "lamp.device.v1";
let renewal: Promise<Tokens> | undefined;
// A late 401 may be retried after a token rotation in the same login. It
// must never resend the preceding viewer's request as the next viewer.
let loginGeneration = 0;

export function device() {
  let id = localStorage.getItem(deviceKey);
  if (!id) {
    id = crypto.randomUUID();
    localStorage.setItem(deviceKey, id);
  }
  return id;
}

function tokens(): Tokens | null {
  try { return JSON.parse(sessionStorage.getItem(tokenKey) || "null"); }
  catch { return null; }
}

export function hasLogin() { return Boolean(tokens()?.access_token); }

export function signOut() {
  loginGeneration++;
  renewal = undefined;
  sessionStorage.removeItem(tokenKey);
  window.dispatchEvent(new Event("lamp:signed-out"));
}

export class GatewayError extends Error {
  constructor(readonly status: number, message: string, readonly code?: string) { super(message); }
}

async function responseError(r: Response) {
  const problem = await r.json().catch(() => ({}));
  const code = typeof problem?.code === "string" ? problem.code : typeof problem?.error === "string" ? problem.error : undefined;
  if (code === "invalid_skill_markdown" && typeof problem.message === "string") {
    return new GatewayError(r.status, problem.message, code);
  }
  return new GatewayError(r.status, typeof problem?.error === "string" ? problem.error : code || "Gateway request failed (" + r.status + ")", code);
}

async function exchange(path: string, data: object) {
  const res = await fetch("/bff/v1/auth/" + path, jsonBody(data));
  if (!res.ok) throw await responseError(res);
  const value: Tokens = await res.json();
  if (!value.access_token || !value.refresh_token) throw new Error("Gateway returned an incomplete session.");
  return value;
}

export async function signIn(data: { handle?: string; device_fingerprint?: string; bootstrap_token?: string }) {
  const generation = loginGeneration;
  const value = await exchange("passwordless", data);
  if (generation !== loginGeneration) throw new Error("Session changed.");
  loginGeneration++;
  renewal = undefined;
  sessionStorage.setItem(tokenKey, JSON.stringify(value));
}

export interface OIDCProvider {
  id: string;
  label: string;
  login_url: string;
}

export async function oidcProviders(signal: AbortSignal): Promise<OIDCProvider[]> {
  const response = await fetch("/bff/v1/auth/oidc/providers", { signal, cache: "no-store" });
  if (!response.ok) return [];
  const { providers } = await response.json() as { providers?: OIDCProvider[] };
  return (Array.isArray(providers) ? providers : []).filter((provider) =>
    /^[A-Za-z0-9_-]{1,64}$/.test(provider.id) &&
    provider.login_url === "/bff/v1/auth/oidc/" + provider.id + "/login",
  );
}

function refresh(current: Tokens) {
  if (!renewal) {
    const generation = loginGeneration;
    renewal = (async () => {
      const res = await fetch("/bff/v1/auth/refresh", jsonBody({ refresh_token: current.refresh_token }));
      if (!res.ok) {
        if (generation === loginGeneration && (res.status === 401 || res.status === 403) && tokens()?.refresh_token === current.refresh_token) signOut();
        throw await responseError(res);
      }
      const value: Tokens = await res.json();
      if (generation !== loginGeneration || !value.access_token || !value.refresh_token || tokens()?.refresh_token !== current.refresh_token) throw new Error("Session changed.");
      sessionStorage.setItem(tokenKey, JSON.stringify(value));
      return value;
    })().finally(() => { if (generation === loginGeneration) renewal = undefined; });
  }
  return renewal;
}

export function jsonBody(data: object): RequestInit {
  return { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(data) };
}

// A draft is a disposable hint. Never retry it, refresh credentials on its
// behalf, follow a redirect with its body, or surface errors in the chat.
export async function prewarmSession(session: string, draft: string, signal: AbortSignal) {
  const token = tokens()?.access_token;
  if (!token || signal.aborted || !draft || new TextEncoder().encode(draft).byteLength > 8192) return;
  const response = await fetch("/bff/v1/sessions/" + encodeURIComponent(session) + "/prewarm", {
    ...jsonBody({ draft_text: draft, client_timestamp_ms: Date.now() }),
    headers: { Authorization: "Bearer " + token, "Content-Type": "application/json", "Cache-Control": "no-store" },
    signal, cache: "no-store", redirect: "error", priority: "low",
  });
  await response.body?.cancel();
}

export async function request(path: string, init: RequestInit = {}) {
  const generation = loginGeneration;
  const current = tokens();
  if (!current?.access_token) throw new Error("Sign in to open the workspace.");
  const send = async (token: string) => {
    if (generation !== loginGeneration) throw new Error("Session changed.");
    const headers = new Headers(init.headers);
    headers.set("Authorization", "Bearer " + token);
    const response = await fetch("/bff/v1" + path, { ...init, headers, cache: "no-store" });
    if (generation !== loginGeneration) {
      await response.body?.cancel();
      throw new Error("Session changed.");
    }
    return response;
  };
  let res = await send(current.access_token);
  if (res.status === 401) {
    await res.body?.cancel();
    init.signal?.throwIfAborted();
    if (generation !== loginGeneration) throw new Error("Session changed.");
    const latest = tokens();
    if (!latest) throw new Error("Session ended.");
    const replacement = latest.access_token !== current.access_token ? latest : await refresh(current);
    res = await send(replacement.access_token);
  }
  if (!res.ok) throw await responseError(res);
  return res;
}

export async function api<T>(path: string, init: RequestInit = {}): Promise<T> {
  const r = await request(path, init);
  return r.status === 204 ? undefined as T : await r.json();
}

export type EvidenceLocation =
  | { modality: "document_page"; page_number: number }
  | { modality: "image_region"; bbox_json: [number, number, number, number] }
  | { modality: "audio_video_span"; start_ms: number; end_ms: number }
  | { modality: "artifact_chunk" };

export type CreateMemoryEvidence = EvidenceLocation & {
  memory_id: string;
  artifact_uri: string;
  content_sha256: string;
  title?: string;
  mime_type?: string;
  quote_excerpt?: string;
};

export type EvidenceAnchor = Required<CreateMemoryEvidence> & {
  evidence_id: string;
  created_at: string;
};

export function listMemoryEvidence(memoryID: string, signal?: AbortSignal) {
  return api<{ items: EvidenceAnchor[] }>("/memory/evidence?memory_id=" + encodeURIComponent(memoryID), { signal, redirect: "error" });
}

export function createMemoryEvidence(input: CreateMemoryEvidence) {
  return api<EvidenceAnchor>("/memory/evidence", { ...jsonBody(input), redirect: "error" });
}

export function isTerminal(status: Run["status"]) {
  return ["COMPLETED", "COMPLETED_SUPPRESSED", "FAILED", "CANCELED", "QUARANTINED_POISON_PILL"].includes(status);
}

export function isActive(run?: Run) { return !!run && !isTerminal(run.status); }

export function recoveryMode(reason?: string) {
  if (reason === "uncertain_side_effect_recovery") return "retry";
  if (reason === "uncertain_effect_requires_reconciliation") return "review";
}

export function runLabel(run: Run, recoveryEpoch?: number) {
  if (run.status === "WAITING_APPROVAL" && recoveryMode(run.interaction?.risk_reason ?? run.last_error))
    return "Check external action";
  if (run.status === "RUNNING") {
    const state = recoveryEpoch !== undefined && run.lease_epoch === recoveryEpoch ? "Resuming" :
      run.crash_takeover_count ? "Running after recovery" : "Running";
    return state + " · Step " + (run.checkpoint_step + 1);
  }
  if (run.status === "QUARANTINED_POISON_PILL") return "Quarantined";
  const label = run.status.toLowerCase().replaceAll("_", " ");
  return label[0].toUpperCase() + label.slice(1);
}

export async function sessionList(signal: AbortSignal) {
  const sessions: Session[] = [];
  let cursor = "";
  for (;;) {
    const page = await api<Session[]>("/subsessions?limit=100&after=" + encodeURIComponent(cursor), { signal });
    sessions.push(...page);
    if (page.length < 100) return sessions;
    cursor = page[page.length - 1].id;
  }
}

export function errorMessage(err: unknown) {
  return err instanceof Error ? err.message : "Request failed. Please try again.";
}

export interface ProactiveInboxItem {
  item_id: string;
  session_id: string;
  source_run_id: string;
  agent_id: string;
  agent_version: number;
  title: string;
  summary: string;
  urgency: "LOW" | "NORMAL" | "HIGH";
  status: "INFO_ONLY" | "PENDING_APPROVAL" | "APPROVED" | "DISMISSED" | "EXPIRED";
  action_kind?: "foreground_task" | "connector_action" | "calendar_prep";
  execution_status?: "QUEUED" | "VERIFIED" | "STALE" | "UNCERTAIN" | "FAILED";
  target_connector?: string;
  target_account_label?: string;
  draft_payload?: Record<string, unknown>;
  foreground_prompt?: string;
  source_events: string[];
  action_hash?: string;
  approval_run_id?: string;
  created_at: string;
  expires_at?: string;
  decided_at?: string;
}

export interface InboxActionResponse {
  item: ProactiveInboxItem;
  execution_run_id?: string;
  session_id: string;
}

export function listInbox(status?: ProactiveInboxItem["status"], limit = 50, signal?: AbortSignal) {
  const query = new URLSearchParams();
  if (status) query.set("status", status);
  query.set("limit", String(limit));
  return api<{ items: ProactiveInboxItem[] }>("/inbox?" + query, { signal, redirect: "error" });
}

export async function approveInboxItem(itemID: string, expectedActionHash: string, idempotencyKey: string, signal?: AbortSignal): Promise<InboxActionResponse> {
  const init = jsonBody({ expected_action_hash: expectedActionHash });
  const headers = new Headers(init.headers);
  headers.set("Idempotency-Key", idempotencyKey);
  const response = await request("/inbox/" + encodeURIComponent(itemID) + "/approve", {
    ...init, headers, signal, redirect: "error",
  });
  if (response.status !== 202) {
    await response.body?.cancel();
    throw new Error("Unexpected approval response.");
  }
  return response.json();
}

export function dismissInboxItem(itemID: string, signal?: AbortSignal) {
  return api<InboxActionResponse>("/inbox/" + encodeURIComponent(itemID) + "/dismiss", {
    method: "POST", signal, redirect: "error",
  });
}
