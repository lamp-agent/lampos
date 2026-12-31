export interface LamposClientOptions {
  baseUrl: string;
  accessToken?: string;
  refreshToken?: string;
  apiPrefix?: string;
  fetchImpl?: typeof fetch;
}

export interface TokenPair {
  access_token: string;
  refresh_token: string;
}

export interface AccessTokens extends TokenPair {
  token_type: "Bearer";
  expires_in: number;
}

export interface SessionSummary {
  id: string;
  agent_id: string;
  agent_version: number;
  dot_id: string;
  kind: string;
  status: string;
  title?: string;
  active_head_seq_no: number;
  last_seq_no: number;
  lineage_revision: number;
  fork_point_seq_no: number;
  forked_from_session_id?: string;
}

export interface MeResponse {
  loopback_chat?: boolean;
  user: { id: string; tenant_id: string };
  dot: { id: string; user_id: string };
  primary_session: SessionSummary;
}

export interface RunReceipt {
  run_id: string;
  session_id: string;
  stream_url: string;
  queue_id?: string;
}

export interface SessionEvent {
  call?: { call_id: string; turn_id: string; ttfa_ms?: number };
  media?: { uri: string; mime: string }[];
  /** A committed proactive message, including business event summaries. */
  proactive?: boolean;
  /** A personal pulse briefing. */
  personal_pulse?: boolean;
  id: string;
  session_id: string;
  seq_no: number;
  role: string;
  modality: string;
  input_tokens: number;
  output_tokens: number;
  cached_prompt_tokens: number;
  text?: string;
  participant?: Record<string, string>;
  external_message_id?: string;
  bot_hop_count?: number;
  tool?: Record<string, unknown>;
}

export interface MessageOptions {
  idempotencyKey?: string;
  attachmentIds?: string[];
  mode?: "auto" | "queue";
  responseDirectives?: string;
  canvasSelection?: {
    canvas_id: string;
    base_revision: number;
    start_line: number;
    end_line: number;
    selected_text: string;
  };
  overrides?: Record<string, unknown>;
}

export interface Interaction {
  interaction_id: string;
  call_id: string;
  tool_name: string;
  kind: "ask_user" | "hitl_required";
  risk_reason?: string;
  allowed_decisions?: HitlDecision[];
  severity?: "HIGH";
  security_warning?: string;
  proposed_args?: unknown;
  question?: string;
  options?: { id: string; label: string; description?: string }[];
  allow_multiple?: boolean;
  allow_freeform?: boolean;
}

export interface RunRecord {
  origin?: "USER_TURN" | "PROACTIVE_CRON" | "PROACTIVE_EVENT_BATCH" | "MEMORY_WEAVE";
  run_kind?: "TURN" | "MEMORY_WEAVE";
  origin_event_seq?: number;
  trigger_external_message_id?: string;
  id: string;
  session_id: string;
  dot_id: string;
  created_at: string;
  updated_at: string;
  status: string;
  interaction?: Interaction;
  checkpoint_step: number;
  lease_epoch: number;
  crash_takeover_count?: number;
  last_error?: string;
}

export interface SteerItem {
  id: string;
  session_id: string;
  run_id: string;
  text: string;
  status: "PENDING" | "APPLIED" | "EXPIRED";
}

export interface StreamEvent {
  id?: string;
  event: string;
  seq_no?: number;
  session_id?: string;
  run_id?: string;
  data: Record<string, unknown>;
}

export interface StreamOptions {
  afterSeq?: number;
  lastEventId?: string;
  signal?: AbortSignal;
}

export type HitlDecision = "APPROVE" | "MODIFY_AND_APPROVE" | "REJECT";

export interface TimelinePreconditions {
  expectedHeadSeqNo?: number;
  expectedRevision?: number;
  checkpointId?: string;
}

export interface ForkOptions extends TimelinePreconditions {
  operationId: string;
  seqNo: number;
  forkWorkspace?: boolean;
}

export interface RewindOptions extends TimelinePreconditions {
  operationId: string;
  mode: "CONVERSATION_ONLY" | "WORKSPACE_ONLY" | "BOTH";
  targetSeqNo: number;
}

export interface TimelinePreview {
  active_head_seq_no: number;
  last_seq_no: number;
  lineage_revision: number;
  items: Record<string, unknown>[];
  workspace_checkpoint?: Record<string, unknown>;
}

export interface TimelineOperation {
  operation_id: string;
  session_id: string;
  kind: "FORK" | "REWIND";
  target_seq_no: number;
  child_session_id?: string;
  checkpoint_id?: string;
  safety_checkpoint_id?: string;
  stage: "PENDING" | "FORKED" | "SAFETY_SAVED" | "RESTORED" | "COMPLETED" | "ABORTED";
  created_at: string;
  updated_at: string;
}

export interface CallOptions {
  mode?: "VOICE_ONLY" | "VIDEO_CALL" | "audio" | "video";
  transport?: "livekit" | "websocket" | "auto";
  binaryAudio?: boolean;
  syncCallContext?: boolean;
}

export interface CallAccess {
  call_id: string;
  signaling_url: string;
  token: string;
  expires_at: string;
  transport: "livekit" | "websocket";
  sync_call_context: boolean;
  livekit?: { url: string; room: string; token: string; agent_identity: string };
}

export interface MemoryRange {
  axis: "valid" | "recorded" | "evidence";
  /** Inclusive RFC 3339 timestamp. */
  from: string;
  /** Exclusive RFC 3339 timestamp, at most 366 days from the start. */
  until: string;
}

export interface MemorySearchOptions {
  query?: string;
  sourceTitle?: string;
  kind?: "SEMANTIC" | "PROCEDURAL";
  history?: boolean;
  limit?: number;
  window?: MemoryRange;
}

export interface MemoryItem {
  id: string;
  scope: "USER_GLOBAL" | "AGENT_SCOPED";
  agent_id: string;
  kind: "SEMANTIC" | "PROCEDURAL";
  fact: string;
  salience: number;
  valid_from: string;
  ingested_at: string | null;
  superseded_at?: string;
  merged?: boolean;
  revision?: string;
  corrected?: boolean;
  superseded_by_id?: string;
  evidence_count?: number;
  evidence?: { session_id: string; start_seq: number; end_seq: number };
}

export interface MemoryPage {
  items: MemoryItem[];
  evidence_time_available: boolean;
}

export interface MemoryUse {
  run_id: string;
  session_id: string;
  agent_id: string;
  answer_seq: number;
  answered_at: string;
  via: "automatic" | "search" | "both";
}

export interface MemoryUses {
  items: MemoryUse[];
  recent_run_limit: number;
}

export type CreateMemoryEvidenceRequest = {
  memory_id: string;
  artifact_uri: string;
  content_sha256: string;
  mime_type?: string;
  title?: string;
  quote_excerpt?: string;
} & (
  | { modality: "document_page"; page_number: number }
  | { modality: "image_region"; bbox_json: [number, number, number, number] }
  | { modality: "audio_video_span"; start_ms: number; end_ms: number }
  | { modality: "artifact_chunk" }
);

export type EvidenceAnchor = Required<CreateMemoryEvidenceRequest> & {
  evidence_id: string;
  created_at: string;
};

export interface MemoryEvidencePage {
  items: EvidenceAnchor[];
}

export const calendarPrepStatuses = ["QUEUED", "VERIFIED", "STALE", "UNCERTAIN", "FAILED"] as const;
export type CalendarPrepStatus = typeof calendarPrepStatuses[number];

export type CalendarPrepDraft = {
  previous_start: string;
  start: string;
  prep_start: string;
  prep_end: string;
  shift_minutes: number;
};

export interface CalendarPrepSnapshot {
  kind: "google_calendar_prep";
  connection_id: string;
  prep_connection_id: string;
}

export interface CalendarPrepSpec {
  session_id: string;
  agent_id: string;
  kind: "CRON";
  instruction: string;
  cron: string;
  snapshot: CalendarPrepSnapshot;
  operation_id?: string;
  timezone?: string;
  misfire_policy?: "FIRE_ONCE_NOW" | "SKIP_MISSED";
  max_catchup_seconds?: number;
}

export interface CalendarPrepTrigger extends CalendarPrepSpec {
  id: string;
  status: "ACTIVE" | "CANCELED" | "COMPLETED";
  revision: number;
  signed_events: false;
  created_at: string;
  updated_at: string;
  next_fire_at?: string;
  readonly pause_reason?: "CONNECTION_UNAVAILABLE";
}

export type InboxStatus = "INFO_ONLY" | "PENDING_APPROVAL" | "APPROVED" | "DISMISSED" | "EXPIRED";

export interface ProactiveInboxItem {
  item_id: string;
  session_id: string;
  source_run_id: string;
  agent_id: string;
  agent_version: number;
  title: string;
  summary: string;
  urgency: "LOW" | "NORMAL" | "HIGH";
  status: InboxStatus;
  action_kind?: "foreground_task" | "connector_action" | "calendar_prep";
  execution_status?: CalendarPrepStatus;
  target_connector?: string;
  target_account_label?: string;
  draft_payload: Record<string, unknown>;
  foreground_prompt?: string;
  source_events: string[];
  action_hash?: string;
  approval_run_id?: string;
  created_at: string;
  expires_at?: string;
  decided_at?: string;
}

export interface CalendarPrepItem extends ProactiveInboxItem {
  status: Exclude<InboxStatus, "INFO_ONLY">;
  action_kind: "calendar_prep";
  target_connector: "gcal";
  draft_payload: CalendarPrepDraft;
  action_hash: string;
}

/** Personal proposals and calendar outcomes by creation time over 720 hours. */
export interface InboxMetrics {
  window_start: string;
  as_of: string;
  proposed: number;
  pending: number;
  approved: number;
  dismissed: number;
  expired: number;
  info_only: number;
  calendar_approved: number;
  queued: number;
  verified: number;
  stale: number;
  conflicts: number;
  uncertain: number;
  failed: number;
  adoption_rate: number | null;
  verified_rate: number | null;
}

export interface InboxPage {
  items: ProactiveInboxItem[];
}

export interface InboxActionResponse {
  item: ProactiveInboxItem;
  execution_run_id?: string;
  session_id: string;
}

export interface ConnectorMetadata {
  id: string;
  provider: string;
  account_label: string;
  scopes: string[];
  status: "ACTIVE" | "REVOKED";
  expires_at?: string;
}

export interface ConnectorCatalog {
  connections: ConnectorMetadata[];
  providers: string[];
  configured_providers: string[];
}

export type EvolutionAction = "approve" | "reject" | "rollback" | "start-trial";

export const feedbackReasons = Object.freeze([
  "incorrect_answer", "wrong_tool", "missed_context", "incomplete_task", "slow_response",
] as const);
export type FeedbackReason = typeof feedbackReasons[number];
export const businessFeedbackReasons = Object.freeze([
  ...feedbackReasons, "false_positive", "false_negative", "incorrect_briefing",
] as const);
export type BusinessFeedbackReason = typeof businessFeedbackReasons[number];
export const businessOutcomes = Object.freeze([
  "succeeded", "failed", "duplicate", "unintended", "human_handoff",
] as const);
export type BusinessOutcome = typeof businessOutcomes[number];

export type TrialFeedbackCounts = Record<FeedbackReason | "unclassified", number>;

/** Live negative conversation ratings in an active business canary. */
export interface TrialFeedback {
  baseline: TrialFeedbackCounts;
  candidate: TrialFeedbackCounts;
}

export interface TrialBriefingCounts {
  /** Counts of reviewed true positives. Omitted counts are zero. */
  content_correct?: number;
  content_incorrect?: number;
  pending: number;
  failed: number;
  true_positives: number;
  false_positives: number;
  true_negatives: number;
  false_negatives: number;
}

export interface TrialBriefings {
  requires_publish: boolean;
  requires_suppress: boolean;
  baseline: TrialBriefingCounts;
  candidate: TrialBriefingCounts;
}

export type TrialOutcomeCounts = Record<BusinessOutcome | "pending", number>;

export interface TrialOutcomes {
  baseline: TrialOutcomeCounts;
  candidate: TrialOutcomeCounts;
}

export interface EvolutionTrial {
  feedback?: TrialFeedback;
  briefings?: TrialBriefings;
  outcomes?: TrialOutcomes;
  business_traffic?: boolean;
  enrollment_closed_at?: string;
  deadline?: string;
  archived?: boolean;
  baseline_session_id?: string;
  candidate_session_id?: string;
  baseline_runs: number;
  candidate_runs: number;
}

export interface EvolutionHistoryArm {
  passed: number;
  tokens: number;
  p95_ms: number;
}

export interface EvolutionHistoryPair {
  cases: number;
  trials_per_case: number;
  /** Both arms are withheld unless at least two independent holdout conversations are verified. */
  baseline?: EvolutionHistoryArm;
  candidate?: EvolutionHistoryArm;
}

export interface EvolutionHistoryCandidate {
  ordinal: number;
  candidate_version?: number;
  gate_verdict?: "PASSED" | "REJECTED";
  training?: EvolutionHistoryPair;
  holdout?: EvolutionHistoryPair;
  anchor?: EvolutionHistoryPair;
}

export interface EvolutionHistory {
  candidates: EvolutionHistoryCandidate[];
  manual_rollback?: boolean;
  business_receipts?: TrialOutcomes;
}

export interface EvolutionCampaign {
  history?: EvolutionHistory;
  agent_suite?: import("./creator.js").EvalSuiteRef;
  diagnosis_summary?: string;
  campaign_id: string;
  agent_id: string;
  baseline_version: number;
  /** Bounded count for this campaign, from 0 to 64 inclusive. */
  business_feedback_count: number;
  /** Categorized subset of the campaign's frozen negative ratings. */
  business_feedback_reasons?: Partial<Record<BusinessFeedbackReason, number>>;
  winning_version?: number;
  rollout_status: string;
  policy: import("./creator.js").EvolutionPolicy;
  trial?: EvolutionTrial;
  reason?: string;
  candidates?: Record<string, unknown>[];
  created_at: string;
  updated_at: string;
}
