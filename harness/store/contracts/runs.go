package contracts

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/security/ifc"
)

// MaxRunCheckpointVersion is the highest general-purpose schema. The
// claim filter prevents a mixed fleet from repeatedly leasing and releasing
// future work or penalizing it as a crash. Absent versions are legacy v0.
// The v2 exception is scoped to restricted event batches only.
const MaxRunCheckpointVersion = 1

// Cancellation and quarantine can bypass the model driver. Strip short-lived
// replay state in the same transition, retaining every other diagnostic field.
func ClearReplayState(raw json.RawMessage) json.RawMessage {
	if !bytes.Contains(raw, []byte(`"opaque_reasoning"`)) {
		return raw
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields["opaque_reasoning"] == nil {
		return raw
	}
	delete(fields, "opaque_reasoning")
	cleaned, err := json.Marshal(fields)
	if err != nil {
		return raw
	}
	return cleaned
}

type RunStatus string

const (
	RunQueued              RunStatus = "QUEUED"
	RunRunning             RunStatus = "RUNNING"
	RunWaitingRemoteJob    RunStatus = "WAITING_REMOTE_JOB"
	RunWaitingSubagents    RunStatus = "WAITING_SUBAGENTS"
	RunWaitingTimer        RunStatus = "WAITING_TIMER"
	RunWaitingApproval     RunStatus = "WAITING_APPROVAL"
	RunCompleted           RunStatus = "COMPLETED"
	RunCompletedSuppressed RunStatus = "COMPLETED_SUPPRESSED"
	RunFailed              RunStatus = "FAILED"
	RunCanceled            RunStatus = "CANCELED"
	RunQuarantined         RunStatus = "QUARANTINED_POISON_PILL"
)

const (
	OriginUserTurn            = "USER_TURN"
	OriginProactiveCron       = "PROACTIVE_CRON"
	OriginProactiveEventBatch = "PROACTIVE_EVENT_BATCH"
	OriginMemoryWeave         = "MEMORY_WEAVE"
	KindTurn                  = "TURN"
	KindMemoryWeave           = "MEMORY_WEAVE"
)

func (r Run) IsProactive() bool {
	return r.Origin == OriginProactiveCron || r.Origin == OriginProactiveEventBatch
}

var ErrStaleLeaseFence = errors.New("stale run lease fence")

const DefaultMaxCrashTakeovers = 3

const PoisonPillError = "poison_pill_crash_limit"

type maxCrashTakeoversKey struct{}

// WithMaxCrashTakeovers configures ClaimRun on this scheduler. Zero allows no
// automatic crash takeover. Graceful releases and scheduled wakes are exempt.
func WithMaxCrashTakeovers(ctx context.Context, n int) context.Context {
	return context.WithValue(ctx, maxCrashTakeoversKey{}, n)
}

func MaxCrashTakeovers(ctx context.Context) (int, error) {
	n, ok := ctx.Value(maxCrashTakeoversKey{}).(int)
	if !ok {
		return DefaultMaxCrashTakeovers, nil
	}
	return n, ValidateCrashTakeoverLimit(n)
}

// ValidateCrashTakeoverLimit reserves the final SQL integer value for the claim
// that exceeds the configured limit and quarantines the run.
func ValidateCrashTakeoverLimit(n int) error {
	if n < 0 || n >= math.MaxInt32 {
		return fmt.Errorf("%w: max_crash_takeovers must be between 0 and %d", api.ErrInvalid, math.MaxInt32-1)
	}
	return nil
}

// RunCheckpointMetadata projects the executed blueprint revision, which can
// differ from the revision observed at admission. It never selects a policy.
func RunCheckpointMetadata(checkpoint json.RawMessage) (string, int) {
	var meta struct {
		Phase        string `json:"phase"`
		AgentVersion int32  `json:"agent_version"`
	}
	if len(checkpoint) == 0 || json.Unmarshal(checkpoint, &meta) != nil {
		return "", 0
	}
	switch meta.Phase {
	case "STEP_COMMITTED", "MODEL_TURN_SAVED", "TOOL_DISPATCHING":
	default:
		meta.Phase = ""
	}
	return meta.Phase, max(0, int(meta.AgentVersion))
}

func (r *Run) ProjectCheckpoint() {
	phase, version := RunCheckpointMetadata(r.Checkpoint)
	r.CheckpointPhase = phase
	if version > 0 {
		r.AgentVersion = version
	}
}

// QuarantineAttrs restricts lease-expiry logs to the run and hashed tenant metadata.
func (r Run) QuarantineAttrs(tenantHash []byte) []any {
	return []any{"run_id", r.ID, "lease_epoch", r.LeaseEpoch,
		"tenant_fingerprint", hex.EncodeToString(tenantHash[:8]), "checkpoint_step", r.CheckpointStep, "crash_takeover_count", r.CrashTakeoverCount}
}

// Selection has locked this row and verified that it is runnable. Only a
// previously RUNNING row can represent an outstanding lease that expired.
func AdvanceClaim(r *Run, limit int) string {
	expired := r.Status == RunRunning
	r.LeaseEpoch++
	r.Status = RunRunning
	if !expired {
		return ""
	}
	if r.CrashTakeoverCount < math.MaxInt32 {
		r.CrashTakeoverCount++
	}
	if r.CrashTakeoverCount > limit {
		r.Status = RunQuarantined
		r.LastError = PoisonPillError
		return "run.quarantined"
	}
	return "run.resuming"
}

type parentFenceKey struct{}

type dispatchLimitsKey struct{}

type DispatchLimits struct{ Workers, Waiting, Cluster int }

// WithDispatchLimits applies a shared tenant limit and queue capacity.
func WithDispatchLimits(ctx context.Context, maxWorkers, queueCapacity int) context.Context {
	return WithDispatchCapacity(ctx, maxWorkers, queueCapacity, 0)
}

// WithDispatchCapacity governs child admission and claims across replicas.
// A zero cluster limit lets independent tenants use all available executors.
// A positive cluster limit additionally bounds all live delegated work.
func WithDispatchCapacity(ctx context.Context, tenantWorkers, queueCapacity, clusterWorkers int) context.Context {
	return context.WithValue(ctx, dispatchLimitsKey{}, DispatchLimits{tenantWorkers, queueCapacity, clusterWorkers})
}

func ChildLimits(ctx context.Context) (DispatchLimits, error) {
	limits, ok := ctx.Value(dispatchLimitsKey{}).(DispatchLimits)
	if ok && (limits.Workers < 1 || limits.Workers > math.MaxInt32 || limits.Waiting < 1 ||
		limits.Cluster < 0 || limits.Cluster > math.MaxInt32) {
		return limits, api.ErrInvalid
	}
	return limits, nil
}

// WithRunFence binds a spawned child's creation transaction to its parent's current lease.
func WithRunFence(ctx context.Context, r Run) context.Context {
	return context.WithValue(ctx, parentFenceKey{}, r)
}

func ParentRunFence(ctx context.Context) (Run, bool) {
	r, ok := ctx.Value(parentFenceKey{}).(Run)
	return r, ok
}

type RunUsageStore interface {
	RecordRunUsage(context.Context, Run, string, api.RunUsage) error
}

type RunTraceTreeStore interface {
	ClaimCostAnomaly(context.Context, api.Scope, string) (bool, error)
	RunTraceNode(context.Context, api.Scope, string) (api.TraceNode, error)
	TraceTree(context.Context, api.Scope, string) (api.TraceTree, error)
}

func (r Run) AgentID() string { return r.BoundAgentID }

type Run struct {
	CostAnomalyClaimed     bool         `json:"-"`
	ParentRunID            string       `json:"-"`
	AgentVersion           int          `json:"-"`
	DelegationKind         string       `json:"-"`
	AllocatedTokenBudget   int64        `json:"-"`
	OffloadedArtifactBytes int64        `json:"-"`
	ReturnedSummaryChars   int64        `json:"-"`
	BotHopCount            int          `json:"-"`
	SelfUsage              api.RunUsage `json:"-"`
	SubtreeUsage           api.RunUsage `json:"-"`
	// IFC is private execution state. It must survive a takeover without
	// exposing the boundary or network grants in a public run response.
	TaintState ifc.State `json:"-"`
	// Admission and the most recent fenced worker invocation are distinct
	// parents. Neither is part of public run history or the model checkpoint.
	TraceParent              string `json:"-"`
	TraceState               string `json:"-"`
	RunTraceParent           string `json:"-"`
	RunTraceState            string `json:"-"`
	BoundAgentID             string `json:"-"`
	Origin                   string `json:"origin"`
	Kind                     string `json:"run_kind"`
	OriginEventSeq           uint64 `json:"origin_event_seq,omitempty"`
	TriggerExternalMessageID string `json:"trigger_external_message_id,omitempty"`
	// Only derived runs participate in the background worker pool. A zero
	// limit permits an explicitly unbounded adapter call outside the engine.
	Delegated            bool                 `json:"-"`
	DispatchLimit        int                  `json:"-"`
	ID                   string               `json:"id"`
	Owner                api.Scope            `json:"-"`
	DotID                string               `json:"dot_id"`
	SessionID            string               `json:"session_id"`
	ParentSessionID      string               `json:"parent_session_id,omitempty"`
	Mode                 harness.DispatchMode `json:"mode,omitempty"`
	Input                json.RawMessage      `json:"-"`
	Overrides            json.RawMessage      `json:"-"`
	Status               RunStatus            `json:"status"`
	LeaseOwner           string               `json:"lease_owner,omitempty"`
	LeaseEpoch           uint64               `json:"lease_epoch"`
	CachedPromptTokens   uint64               `json:"cached_prompt_tokens"`
	PersonalComputerUsed bool                 `json:"-"`
	LeaseExpiresAt       time.Time            `json:"lease_expires_at,omitzero"`
	CheckpointStep       int                  `json:"checkpoint_step"`
	CheckpointPhase      string               `json:"phase,omitempty"`
	Interaction          *Interaction         `json:"interaction,omitempty"`
	CrashTakeoverCount   int                  `json:"crash_takeover_count"`
	Checkpoint           json.RawMessage      `json:"-"`
	PendingRemoteJobID   string               `json:"pending_remote_job_id,omitempty"`
	WakeAt               time.Time            `json:"wake_at,omitzero"`
	LastError            string               `json:"last_error,omitempty"`
	CreatedAt            time.Time            `json:"created_at"`
	UpdatedAt            time.Time            `json:"updated_at"`
}

// AddCachedTokens counts each newly committed canonical event exactly once.
func (r *Run) AddCachedTokens(n uint64) error {
	if n > math.MaxInt64 || r.CachedPromptTokens > math.MaxInt64-n {
		return fmt.Errorf("%w: cached prompt token counter overflow", api.ErrInvalid)
	}
	r.CachedPromptTokens += n
	return nil
}

type RunEvent struct {
	Seq   uint64          `json:"seq_no"`
	RunID string          `json:"run_id,omitempty"`
	Type  string          `json:"type"`
	Data  json.RawMessage `json:"data,omitempty"`
}

// RunWatermark is a wake hint only. Readers resume from their own
// authorized cursor and never use it to skip journal rows.
type RunWatermark struct {
	SessionID string `json:"session_id"`
	RunID     string `json:"run_id"`
	Seq       uint64 `json:"seq"`
}

// Step commits compare the claimed CheckpointStep and advance it once. Running
// retains the current lease. Waiting states and terminal states relinquish it.
type RunStep struct {
	CalendarObservation                         *api.CalendarObservation
	CalendarOutcome                             string
	InboxItem                                   *api.ProactiveInboxItem
	BrowserAgentVersion                         int
	BrowserTraceIncomplete                      bool
	BrowserActions                              []browserflow.BrowserActionTrace
	WorkflowReceipts                            []browserflow.Receipt
	PendingMediaJob                             *MediaJob
	WorkspaceCheckpoint                         *rewind.Checkpoint
	PlanVerification                            bool
	Plan                                        *plan.Ledger
	SwarmSummary                                string
	SwarmDetailURI                              string
	SwarmDetailBytes                            int64
	DelegatedSummaryChars, DelegatedDetailBytes int64
	PrivateCachedPromptTokens                   uint64
	Status                                      RunStatus
	Checkpoint                                  json.RawMessage
	PendingRemoteJobID                          string
	WakeAt                                      time.Time
	LastError                                   string
	ExpectedHead                                uint64
	ExpectedLineageRevision                     *uint64
	Events                                      []harness.SessionEvent
	Stream                                      []RunEvent
}

type RunStore interface {
	TaintStore
	InteractionStore
	TurnQueueStore
	InnerCallStore
	CreateRun(context.Context, Run) (Run, error)
	CreateChildRun(context.Context, harness.Session, Run) (Run, error)
	GetRun(context.Context, api.Scope, string) (Run, error)
	ListRuns(context.Context, api.Scope, string, int) ([]Run, error)
	CancelRun(context.Context, api.Scope, string) (Run, error)
	ClaimRun(context.Context, string, time.Duration) (*Run, error)
	CheckRunLease(context.Context, Run) error
	CheckRunCancellation(ctx context.Context, owner api.Scope, runID, sessionID, agentID string, epoch uint64) error
	MarkPersonalComputerUsed(context.Context, Run) error
	RenewRunLease(context.Context, Run, time.Duration) error
	ReleaseRunLease(context.Context, Run) error
	CommitRunStep(context.Context, Run, RunStep) (Run, error)
	AppendRunEvent(context.Context, Run, RunEvent) error
	// AppendRunEvents commits the entire ordered batch under one run lease.
	AppendRunEvents(context.Context, Run, []RunEvent) error
	ListRunEvents(context.Context, api.Scope, string, uint64, int) ([]RunEvent, error)
}

type TaskWindow struct {
	Session            harness.Session
	Archived           bool
	LatestRun          *Run
	PendingApprovalRun *Run
}

// HistoryPage binds conversation events, the stream watermark and the active
// lineage version to one storage snapshot. These cursors have distinct scopes.
type HistoryPage struct {
	Events          []harness.SessionEvent
	StreamHead      uint64
	LineageRevision uint64
}

type WorkbenchHistoryStore interface {
	WorkbenchHistoryPage(context.Context, api.Scope, string, uint64, int) (HistoryPage, error)
	WorkbenchTasks(context.Context, api.Scope, string, int) ([]TaskWindow, error)
	WorkbenchHistory(context.Context, api.Scope, string, uint64, int) ([]harness.SessionEvent, uint64, error)
}

func NewRun(input Run) (Run, error) {
	if err := input.Owner.Validate(); err != nil {
		return Run{}, err
	}
	if input.ID == "" {
		input.ID = NewID()
	}
	if !ValidID(input.ID) || !ValidID(input.SessionID) || !json.Valid(input.Input) {
		return Run{}, api.ErrInvalid
	}
	if input.Mode == "" {
		input.Mode = harness.Immediate
	}
	if input.Mode != harness.Queued && input.Mode != harness.Immediate {
		return Run{}, api.ErrInvalid
	}
	if len(input.Overrides) == 0 {
		input.Overrides = json.RawMessage("{}")
	}
	if !json.Valid(input.Overrides) {
		return Run{}, api.ErrInvalid
	}
	if input.Origin == "" {
		input.Origin = OriginUserTurn
	}
	if input.Kind == "" {
		input.Kind = KindTurn
	}
	if (input.Kind != KindTurn && input.Kind != KindMemoryWeave) || (input.Origin == OriginMemoryWeave) != (input.Kind == KindMemoryWeave) ||
		(input.Origin != OriginUserTurn && input.Origin != OriginMemoryWeave && !input.IsProactive()) {
		return Run{}, api.ErrInvalid
	}
	if input.BotHopCount < 0 || input.AllocatedTokenBudget < 0 || len(input.DelegationKind) > 64 {
		return Run{}, api.ErrInvalid
	}
	state, err := ifc.NewState()
	if err != nil {
		return Run{}, err
	}
	return Run{ID: input.ID, Owner: input.Owner, SessionID: input.SessionID, DotID: input.DotID, ParentSessionID: input.ParentSessionID, TaintState: state, DelegationKind: input.DelegationKind, AllocatedTokenBudget: input.AllocatedTokenBudget, BotHopCount: input.BotHopCount,
		Origin: input.Origin, Kind: input.Kind, Mode: input.Mode, Input: bytes.Clone(input.Input), Overrides: bytes.Clone(input.Overrides), Status: RunQueued}, nil
}

func BindRunSession(r *Run, s harness.Session) error {
	if r.SessionID != s.ID || r.Owner != s.Owner || (r.DotID != "" && r.DotID != s.DotID) ||
		(r.ParentSessionID != "" && r.ParentSessionID != s.ParentSessionID) {
		return api.ErrInvalid
	}
	r.AgentVersion = s.AgentVersion
	r.DotID, r.ParentSessionID, r.BoundAgentID = s.DotID, s.ParentSessionID, s.AgentID
	return nil
}

func ValidWorker(worker string, ttl time.Duration) error {
	if strings.TrimSpace(worker) == "" || len(worker) > 255 || ttl < time.Millisecond {
		return api.ErrInvalid
	}
	return nil
}

func ValidStep(s RunStep) error {
	switch s.Status {
	case RunRunning, RunWaitingApproval, RunWaitingUserInput, RunCompleted, RunCompletedSuppressed, RunFailed, RunCanceled:
	case RunWaitingTimer, RunWaitingRemoteJob:
		if s.WakeAt.IsZero() && s.PendingMediaJob == nil {
			return api.ErrInvalid
		}
	default:
		return api.ErrInvalid
	}
	if s.Status == RunWaitingRemoteJob && s.PendingRemoteJobID == "" {
		return api.ErrInvalid
	}
	if len(s.Checkpoint) > 0 && !json.Valid(s.Checkpoint) {
		return api.ErrInvalid
	}
	return ValidRunEvents(s.Stream)
}

func ValidRunEvents(events []RunEvent) error {
	for _, ev := range events {
		if err := validRunEvent(ev); err != nil {
			return err
		}
	}
	return nil
}

func validRunEvent(e RunEvent) error {
	// A worker lease cannot cast a user vote or attest a business outcome.
	// Only the corresponding participant-checked writers can append these.
	if e.Type == NegativeFeedbackEvent || e.Type == api.BusinessOutcomeEvent {
		return api.ErrInvalid
	}
	if strings.TrimSpace(e.Type) == "" || len(e.Type) > 128 || e.Seq != 0 || e.RunID != "" || (len(e.Data) > 0 && !json.Valid(e.Data)) {
		return api.ErrInvalid
	}
	return nil
}

func BindRunEvent(r Run, e harness.SessionEvent) (harness.SessionEvent, error) {
	if !ValidID(e.ID) || (e.Owner != (api.Scope{}) && e.Owner != r.Owner) || (e.DotID != "" && e.DotID != r.DotID) || (e.SessionID != "" && e.SessionID != r.SessionID) {
		return e, api.ErrInvalid
	}
	e.Owner, e.DotID, e.SessionID = r.Owner, r.DotID, r.SessionID
	return e, nil
}

func RunStatusEvent(r Run) RunEvent {
	data, _ := json.Marshal(struct {
		Status             RunStatus `json:"status"`
		Step               int       `json:"checkpoint_step"`
		Epoch              uint64    `json:"lease_epoch"`
		CrashTakeoverCount int       `json:"crash_takeover_count"`
		Phase              string    `json:"phase,omitempty"`
	}{r.Status, r.CheckpointStep, r.LeaseEpoch, r.CrashTakeoverCount, r.CheckpointPhase})
	return RunEvent{Type: "run.status", Data: data}
}

func TerminalRun(s RunStatus) bool {
	return s == RunCanceled || s == RunFailed || s == RunCompleted || s == RunCompletedSuppressed || s == RunQuarantined
}

func (r *Run) CheckPrivateStep(step RunStep) error {
	if step.CalendarObservation != nil && (r.Origin != OriginProactiveCron || step.Status != RunCompletedSuppressed || step.InboxItem != nil) ||
		step.CalendarOutcome != "" && (r.Origin != OriginUserTurn || step.Status != RunCompleted) {
		return api.ErrInvalid
	}
	if step.InboxItem != nil && (!r.IsProactive() || step.Status != RunCompleted) {
		return api.ErrInvalid
	}
	if step.PlanVerification && (r.IsProactive() || step.Status != RunRunning || len(step.Events) != 0 || r.Kind == KindMemoryWeave) ||
		(step.Status == RunCompletedSuppressed || step.PrivateCachedPromptTokens > 0 && !step.PlanVerification) && !r.IsProactive() ||
		(len(step.Events) > 0 && (step.Status == RunCompletedSuppressed || r.Kind == KindMemoryWeave)) {
		return api.ErrInvalid
	}
	if r.IsProactive() {
		// An approval proposal belongs exclusively to the owner's inbox.
		// A report publishes the final assistant event and matching receipt.
		proposal := step.InboxItem != nil && step.InboxItem.Status == api.InboxPendingApproval
		if step.Status == RunCompleted && !proposal {
			if len(step.Events) != 1 || len(step.Stream) != 1 || step.Stream[0].Type != "turn.completed" {
				return api.ErrInvalid
			}
			event := step.Events[0]
			var receipt struct {
				EventID string `json:"event_id"`
			}
			if event.Role != api.Assistant || event.Modality != api.Text || strings.TrimSpace(event.Text) == "" || event.ID == "" || json.Unmarshal(step.Stream[0].Data, &receipt) != nil || receipt.EventID != event.ID {
				return api.ErrInvalid
			}
		} else if len(step.Events) != 0 || len(step.Stream) != 0 {
			return api.ErrInvalid
		}
	}
	return r.AddCachedTokens(step.PrivateCachedPromptTokens)
}
