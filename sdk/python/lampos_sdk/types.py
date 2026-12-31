"""Public JSON shapes returned by the personal Gateway."""

from typing import Any, Literal, TypedDict, get_args

from .creator import EvalSuiteRef, EvolutionPolicy

RewindMode = Literal["CONVERSATION_ONLY", "WORKSPACE_ONLY", "BOTH"]
HitlDecision = Literal["APPROVE", "MODIFY_AND_APPROVE", "REJECT"]
EvolutionAction = Literal["approve", "reject", "rollback", "start-trial"]
FeedbackReason = Literal["incorrect_answer", "wrong_tool", "missed_context", "incomplete_task", "slow_response"]
FEEDBACK_REASONS: tuple[FeedbackReason, ...] = get_args(FeedbackReason)
BusinessFeedbackReason = Literal[FeedbackReason, "false_positive", "false_negative", "incorrect_briefing"]
BUSINESS_FEEDBACK_REASONS: tuple[BusinessFeedbackReason, ...] = get_args(BusinessFeedbackReason)
BusinessOutcome = Literal["succeeded", "failed", "duplicate", "unintended", "human_handoff"]
BUSINESS_OUTCOMES: tuple[BusinessOutcome, ...] = get_args(BusinessOutcome)


class AccessTokens(TypedDict):
    access_token: str
    refresh_token: str
    token_type: Literal["Bearer"]
    expires_in: int


class SessionSummary(TypedDict):
    id: str
    dot_id: str
    agent_id: str
    agent_version: int
    kind: str
    status: str
    active_head_seq_no: int
    last_seq_no: int
    lineage_revision: int
    fork_point_seq_no: int


class _CallTiming(TypedDict, total=False):
    ttfa_ms: int


class CallTurn(_CallTiming):
    call_id: str
    turn_id: str


class MediaReference(TypedDict):
    uri: str
    mime: str


class _EventDetails(TypedDict, total=False):
    call: CallTurn
    media: list[MediaReference]
    text: str
    proactive: bool
    personal_pulse: bool
    participant: dict[str, str]
    external_message_id: str
    bot_hop_count: int
    tool: dict[str, Any]


class SessionEvent(_EventDetails):
    id: str
    session_id: str
    seq_no: int
    role: str
    modality: str
    input_tokens: int
    output_tokens: int
    cached_prompt_tokens: int


class _MeOptions(TypedDict, total=False):
    loopback_chat: bool


class MeResponse(_MeOptions):
    user: dict[str, str]
    dot: dict[str, str]
    primary_session: SessionSummary


class _QueueReceipt(TypedDict, total=False):
    queue_id: str


class RunReceipt(_QueueReceipt):
    run_id: str
    session_id: str
    stream_url: str


class _InteractionDetails(TypedDict, total=False):
    risk_reason: str
    allowed_decisions: list[HitlDecision]
    severity: Literal["HIGH"]
    security_warning: str
    proposed_args: Any
    question: str
    options: list[dict[str, str]]
    allow_multiple: bool
    allow_freeform: bool


class Interaction(_InteractionDetails):
    interaction_id: str
    call_id: str
    tool_name: str
    kind: Literal["ask_user", "hitl_required"]


class _RunDetails(TypedDict, total=False):
    origin: Literal["USER_TURN", "PROACTIVE_CRON", "PROACTIVE_EVENT_BATCH", "MEMORY_WEAVE"]
    run_kind: Literal["TURN", "MEMORY_WEAVE"]
    origin_event_seq: int
    trigger_external_message_id: str
    interaction: Interaction
    last_error: str
    phase: str
    cached_prompt_tokens: int
    crash_takeover_count: int


class RunRecord(_RunDetails):
    id: str
    dot_id: str
    session_id: str
    status: str
    checkpoint_step: int
    lease_epoch: int
    created_at: str
    updated_at: str


class SteerItem(TypedDict):
    id: str
    session_id: str
    run_id: str
    text: str
    status: Literal["PENDING", "APPLIED", "EXPIRED"]


class _WorkspacePreview(TypedDict, total=False):
    workspace_checkpoint: dict[str, Any]


class TimelinePreview(_WorkspacePreview):
    active_head_seq_no: int
    last_seq_no: int
    lineage_revision: int
    items: list[dict[str, Any]]


class _OperationDetails(TypedDict, total=False):
    child_session_id: str
    checkpoint_id: str
    safety_checkpoint_id: str


class TimelineOperation(_OperationDetails):
    operation_id: str
    session_id: str
    kind: Literal["FORK", "REWIND"]
    target_seq_no: int
    stage: Literal["PENDING", "FORKED", "SAFETY_SAVED", "RESTORED", "COMPLETED", "ABORTED"]
    created_at: str
    updated_at: str


class _CallRoom(TypedDict, total=False):
    livekit: dict[str, str]


class CallAccess(_CallRoom):
    call_id: str
    token: str
    signaling_url: str
    expires_at: str
    transport: Literal["websocket", "livekit"]
    sync_call_context: bool


MemoryRange = TypedDict("MemoryRange", {
    "axis": Literal["recorded", "valid", "evidence"], "from": str, "until": str,
})


class MemoryEvidence(TypedDict):
    session_id: str
    start_seq: int
    end_seq: int


class _MemoryDetails(TypedDict, total=False):
    superseded_at: str
    merged: bool
    revision: str
    corrected: bool
    superseded_by_id: str
    evidence_count: int
    evidence: MemoryEvidence


class MemoryItem(_MemoryDetails):
    id: str
    scope: Literal["USER_GLOBAL", "AGENT_SCOPED"]
    agent_id: str
    kind: Literal["SEMANTIC", "PROCEDURAL"]
    fact: str
    salience: float
    valid_from: str
    ingested_at: str | None


class MemoryPage(TypedDict):
    items: list[MemoryItem]
    evidence_time_available: bool


class MemoryUse(TypedDict):
    run_id: str
    session_id: str
    agent_id: str
    answer_seq: int
    answered_at: str
    via: Literal["automatic", "search", "both"]


class MemoryUses(TypedDict):
    items: list[MemoryUse]
    recent_run_limit: int


class _EvidenceSource(TypedDict):
    memory_id: str
    modality: Literal["document_page", "image_region", "audio_video_span", "artifact_chunk"]
    artifact_uri: str
    content_sha256: str


class _EvidenceLocation(_EvidenceSource, total=False):
    page_number: int
    bbox_json: list[float]
    start_ms: int
    end_ms: int


class CreateMemoryEvidenceRequest(_EvidenceLocation, total=False):
    mime_type: str
    title: str
    quote_excerpt: str


class EvidenceAnchor(_EvidenceLocation):
    evidence_id: str
    mime_type: str
    title: str
    quote_excerpt: str
    created_at: str


class MemoryEvidencePage(TypedDict):
    items: list[EvidenceAnchor]


CalendarPrepStatus = Literal["QUEUED", "VERIFIED", "STALE", "UNCERTAIN", "FAILED"]


class CalendarPrepDraft(TypedDict):
    previous_start: str
    start: str
    prep_start: str
    prep_end: str
    shift_minutes: int


class CalendarPrepSnapshot(TypedDict):
    kind: Literal["google_calendar_prep"]
    connection_id: str
    prep_connection_id: str


class _CalendarOptions(TypedDict, total=False):
    operation_id: str
    timezone: str
    misfire_policy: Literal["FIRE_ONCE_NOW", "SKIP_MISSED"]
    max_catchup_seconds: int


class CalendarPrepSpec(_CalendarOptions):
    session_id: str
    agent_id: str
    kind: Literal["CRON"]
    instruction: str
    cron: str
    snapshot: CalendarPrepSnapshot


class _CalendarFire(TypedDict, total=False):
    next_fire_at: str
    pause_reason: Literal["CONNECTION_UNAVAILABLE"]


class CalendarPrepTrigger(CalendarPrepSpec, _CalendarFire):
    id: str
    status: Literal["ACTIVE", "CANCELED", "COMPLETED"]
    revision: int
    signed_events: Literal[False]
    created_at: str
    updated_at: str


InboxStatus = Literal["INFO_ONLY", "PENDING_APPROVAL", "APPROVED", "DISMISSED", "EXPIRED"]


class _InboxAction(TypedDict, total=False):
    action_kind: Literal["foreground_task", "connector_action", "calendar_prep"]
    execution_status: CalendarPrepStatus
    target_connector: str
    target_account_label: str
    foreground_prompt: str
    action_hash: str
    approval_run_id: str
    expires_at: str
    decided_at: str


class ProactiveInboxItem(_InboxAction):
    item_id: str
    session_id: str
    source_run_id: str
    agent_id: str
    agent_version: int
    title: str
    summary: str
    urgency: Literal["LOW", "NORMAL", "HIGH"]
    status: InboxStatus
    draft_payload: dict[str, Any] | CalendarPrepDraft
    source_events: list[str]
    created_at: str


class InboxMetrics(TypedDict):
    """Personal proposals and calendar outcomes by creation time over 720 hours."""

    window_start: str
    as_of: str
    proposed: int
    pending: int
    approved: int
    dismissed: int
    expired: int
    info_only: int
    calendar_approved: int
    queued: int
    verified: int
    stale: int
    conflicts: int
    uncertain: int
    failed: int
    adoption_rate: float | None
    verified_rate: float | None


class InboxPage(TypedDict):
    items: list[ProactiveInboxItem]


class _InboxExecution(TypedDict, total=False):
    execution_run_id: str


class InboxActionResponse(_InboxExecution):
    item: ProactiveInboxItem
    session_id: str


class _Expiration(TypedDict, total=False):
    expires_at: str


class ConnectorMetadata(_Expiration):
    id: str
    account_label: str
    provider: str
    scopes: list[str]
    status: Literal["ACTIVE", "REVOKED"]


class ConnectorCatalog(TypedDict):
    connections: list[ConnectorMetadata]
    providers: list[str]
    configured_providers: list[str]


class TrialFeedbackCounts(TypedDict):
    incorrect_answer: int
    wrong_tool: int
    missed_context: int
    incomplete_task: int
    slow_response: int
    unclassified: int


class TrialFeedback(TypedDict):
    """Live negative conversation ratings in an active business canary."""

    baseline: TrialFeedbackCounts
    candidate: TrialFeedbackCounts


class _BriefingContentCounts(TypedDict, total=False):
    # Counts of reviewed true positives. Omitted counts are zero.
    content_correct: int
    content_incorrect: int


class TrialBriefingCounts(_BriefingContentCounts):
    pending: int
    failed: int
    true_positives: int
    false_positives: int
    true_negatives: int
    false_negatives: int


class TrialBriefings(TypedDict):
    requires_publish: bool
    requires_suppress: bool
    baseline: TrialBriefingCounts
    candidate: TrialBriefingCounts


class TrialOutcomeCounts(TypedDict):
    succeeded: int
    failed: int
    duplicate: int
    unintended: int
    human_handoff: int
    pending: int


class TrialOutcomes(TypedDict):
    baseline: TrialOutcomeCounts
    candidate: TrialOutcomeCounts


class _TrialSessions(TypedDict, total=False):
    feedback: TrialFeedback
    briefings: TrialBriefings
    outcomes: TrialOutcomes
    business_traffic: bool
    enrollment_closed_at: str
    deadline: str
    archived: bool
    baseline_session_id: str
    candidate_session_id: str


class EvolutionTrial(_TrialSessions):
    baseline_runs: int
    candidate_runs: int


class EvolutionHistoryArm(TypedDict):
    passed: int
    tokens: int
    p95_ms: float


class _HistoryArms(TypedDict, total=False):
    baseline: EvolutionHistoryArm
    candidate: EvolutionHistoryArm


class EvolutionHistoryPair(_HistoryArms):
    cases: int
    trials_per_case: int


class _HistoryEvidence(TypedDict, total=False):
    candidate_version: int
    gate_verdict: Literal["PASSED", "REJECTED"]
    training: EvolutionHistoryPair
    holdout: EvolutionHistoryPair
    anchor: EvolutionHistoryPair


class EvolutionHistoryCandidate(_HistoryEvidence):
    ordinal: int


class _HistoryDecision(TypedDict, total=False):
    manual_rollback: bool
    business_receipts: TrialOutcomes


class EvolutionHistory(_HistoryDecision):
    candidates: list[EvolutionHistoryCandidate]


class _CampaignDetails(TypedDict, total=False):
    history: EvolutionHistory
    agent_suite: EvalSuiteRef
    business_feedback_reasons: dict[BusinessFeedbackReason, int]
    diagnosis_summary: str
    winning_version: int
    reason: str
    trial: EvolutionTrial
    candidates: list[dict[str, Any]]


class EvolutionCampaign(_CampaignDetails):
    campaign_id: str
    agent_id: str
    baseline_version: int
    business_feedback_count: int
    rollout_status: str
    policy: EvolutionPolicy
    created_at: str
    updated_at: str
