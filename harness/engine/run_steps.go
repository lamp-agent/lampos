package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	wirecanvas "github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/durable"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// ParentGrant is the trusted delegation metadata for this specific run.
// It is never accepted as part of a user message or model tool arguments.
type RunInput struct {
	CallHandoff         *api.CallHandoff      `json:"call_handoff,omitempty"`
	InboxApproval       *store.InboxApproval  `json:"inbox_approval,omitempty"`
	DrillBinding        string                `json:"drill_binding,omitempty"`
	UntrustedInterop    bool                  `json:"untrusted_interop,omitempty"`
	Delegated           bool                  `json:"delegated,omitempty"`
	DelegationArtifacts []string              `json:"delegation_artifacts,omitempty"`
	CanvasSelection     *wirecanvas.Selection `json:"canvas_selection,omitempty"`
	EdgeWorkspace       *edgeRunTarget        `json:"edge_workspace,omitempty"`
	SwarmParentRun      string                `json:"swarm_parent_run_id,omitempty"`
	Text                string
	Images              []api.Attachment
	ParentGrant         json.RawMessage    `json:"parent_grant,omitempty"`
	Participant         *api.Participant   `json:"participant,omitempty"`
	BotHopCount         int                `json:"bot_hop_count,omitempty"`
	ExternalOrigin      *externalRunOrigin `json:"external_origin,omitempty"`
	Events              json.RawMessage    `json:"events,omitempty"`
	AnalysisOnly        bool               `json:"analysis_only,omitempty"`
	ContextMode         string             `json:"context_mode,omitempty"`
	SnapshotRevision    int64              `json:"snapshot_revision,omitempty"`
	WeaveStart          uint64             `json:"weave_start_seq,omitempty"`
	WeaveEnd            uint64             `json:"weave_end_seq,omitempty"`
	ConsolidateMemory   bool               `json:"consolidate_memory,omitempty"`
}

// externalRunOrigin binds delegated work to the room and triggering message
// whose admission authorized it. It is set from canonical run/session data.
type externalRunOrigin struct {
	SessionKey  string `json:"external_session_key"`
	MessageID   string `json:"external_message_id"`
	BotHopCount int    `json:"bot_hop_count"`
}
type externalOriginKey struct{}

type runCheckpoint struct {
	Version             uint32          `json:"checkpoint_version,omitempty"`
	OpaqueReasoning     json.RawMessage `json:"opaque_reasoning,omitempty"`
	additions           map[string]json.RawMessage
	ToolFailures        boundary.ToolFailureStreak `json:"tool_failures,omitzero"`
	ModelRoute          providers.RoutingDecision  `json:"model_route,omitzero"`
	InnerFailureCursor  int                        `json:"inner_failure_cursor,omitempty"`
	Analysis            *analysisReceipt           `json:"verified_analysis,omitempty"`
	InteropRestricted   bool                       `json:"interop_restricted,omitempty"`
	UntrustedReply      bool                       `json:"untrusted_reply,omitempty"`
	SteeredSelection    *wirecanvas.Selection      `json:"steered_selection,omitempty"`
	WorkspaceBefore     string                     `json:"workspace_before,omitempty"`
	Plan                *plan.Ledger               `json:"plan,omitempty"`
	PlanNudged          bool                       `json:"plan_nudged,omitempty"`
	PlanVerify          bool                       `json:"plan_verify,omitempty"`
	PlanReport          *plan.VerificationReport   `json:"plan_report,omitempty"`
	SwarmResult         json.RawMessage            `json:"swarm_result,omitempty"`
	SwarmDAG            *swarmDAGState             `json:"swarm_dag,omitempty"`
	DecisionClass       api.SideEffectClass        `json:"decision_class,omitempty"`
	Interaction         *store.Interaction         `json:"interaction,omitempty"`
	Decision            *store.InteractionDecision `json:"interaction_decision,omitempty"`
	InteractionSchema   json.RawMessage            `json:"interaction_schema,omitempty"`
	EffectiveArgs       string                     `json:"effective_args,omitempty"`
	EffectiveInnerArgs  string                     `json:"effective_inner_args,omitempty"`
	EffectiveInnerIndex int                        `json:"effective_inner_index,omitempty"`
	InnerEffectClass    api.SideEffectClass        `json:"inner_effect_class,omitempty"`
	ArgumentCorrection  string                     `json:"argument_correction,omitempty"`

	AgentVersion           int               `json:"agent_version,omitempty"`
	ExtensionDigest        string            `json:"extension_digest,omitempty"`
	ConnectorBindings      map[string]string `json:"connector_bindings,omitempty"`
	EvalSystemPrompt       string            `json:"eval_system_prompt,omitempty"`
	Phase                  string            `json:"phase,omitempty"`
	ToolIntent             *dispatchIntent   `json:"tool_intent,omitempty"`
	UncertainInnerIndex    *int              `json:"uncertain_inner_index,omitempty"`
	UncertainInnerArgsHash string            `json:"uncertain_inner_args_hash,omitempty"`
	UncertainInnerHash     string            `json:"uncertain_inner_hash,omitempty"`
	CodeJobIndex           int               `json:"code_job_index,omitempty"`
	RemoteFailures         uint8             `json:"remote_failures,omitempty"`
	SummarySeq             uint64
	WindowSeqs             []uint64
	OriginSeq              uint64
	OriginEventID          string                 `json:"origin_event_id,omitempty"`
	PulseStarted           bool                   `json:"pulse_started,omitempty"`
	PrivateEvents          []harness.SessionEvent `json:"private_events,omitempty"`
	ModelStep              int
	Calls                  []providers.ToolCall
	NextCall               int
	IntentEpoch            uint64
	// A job handle must survive claims which transition WAITING back to RUNNING.
	JobID   string
	Offered []string
}

func (h *DynamicHarness) Scheduler() *durable.Scheduler { return h.scheduler }
func (h *DynamicHarness) Drain(ctx context.Context) error {
	if h.scheduler == nil {
		return nil
	}
	return h.scheduler.Drain(ctx)
}

// InboxRunID keeps approval retries independent of ordinary message keys.
func InboxRunID(owner api.Scope, sessionID, itemID, key string) string {
	return dispatchID("inbox-approval", owner.TenantID, owner.UserID, sessionID, itemID, key)
}

func (h *DynamicHarness) SubmitRun(ctx context.Context, owner api.Scope, sessionID, operationID string, in TurnInput) (store.Run, error) {
	if h.scheduler == nil {
		return store.Run{}, fmt.Errorf("%w: runtime unavailable", api.ErrConflict)
	}
	if err := owner.Validate(); err != nil {
		return store.Run{}, err
	}
	if sessionID == "" || len(operationID) > 256 || strings.TrimSpace(in.Text) == "" && len(in.Images) == 0 {
		return store.Run{}, api.ErrInvalid
	}
	if in.InboxApproval != nil && (operationID == "" || len(in.Images) > 0 || in.CanvasSelection != nil) {
		return store.Run{}, api.ErrInvalid
	}
	if h := in.CallHandoff; h != nil {
		if operationID == "" || operationID != h.ActionHash || h.SessionID != sessionID || !contracts.ValidCallTask(h.CallTask, in.Text) ||
			in.InboxApproval != nil || len(in.Images) > 0 || in.CanvasSelection != nil || harness.UntrustedInterop(ctx) || !reflect.DeepEqual(in.Overrides, RunOverrides{}) {
			return store.Run{}, api.ErrInvalid
		}
		in.Overrides = callTaskOverrides(*h)
	}
	s, err := h.cfg.Store.Get(ctx, owner, sessionID)
	if err != nil {
		return store.Run{}, err
	}
	if s.Owner != owner || s.ID != sessionID || s.AppID != "" {
		return store.Run{}, api.ErrForbidden
	}
	for _, a := range in.Images {
		if !strings.HasPrefix(a.MIME, "image/") || !strings.HasPrefix(a.URI, "s3://") {
			return store.Run{}, api.ErrInvalid
		}
	}
	id := uuid()
	if operationID != "" {
		id = dispatchID("message", owner.TenantID, owner.UserID, sessionID, operationID)
		if in.InboxApproval != nil {
			id = InboxRunID(owner, sessionID, in.InboxApproval.ItemID, operationID)
		}
		if h := in.CallHandoff; h != nil {
			id = contracts.CallTaskRunID(owner, h.CallTask)
		}
		prior, err := h.submittedRun(ctx, s, id, in)
		if !errors.Is(err, store.ErrNotFound) {
			return prior, err
		}
	}
	if err := defcon.CheckWrite(); err != nil {
		return store.Run{}, err
	}
	if h.scheduler.Draining() {
		return store.Run{}, fmt.Errorf("%w: runtime unavailable", api.ErrConflict)
	}
	profile, grant, err := h.sessionProfile(ctx, s, in.Overrides)
	if err != nil {
		return store.Run{}, err
	}
	if s.ParentSessionID != "" && (h.cfg.ChildGrant != nil || h.cfg.RefreshChildGrant != nil || len(grant) > 0) {
		if h.cfg.RefreshChildGrant == nil || len(grant) == 0 {
			return store.Run{}, api.ErrUnauthorizedForAgent
		}
		grant, err = h.cfg.RefreshChildGrant(ctx, s, profile, grant)
		if err != nil {
			return store.Run{}, err
		}
		if len(grant) == 0 || bytes.Equal(bytes.TrimSpace(grant), []byte("null")) {
			return store.Run{}, api.ErrUnauthorizedForAgent
		}
	}
	if _, err := h.canvasContext(ctx, s, profile, in.CanvasSelection); err != nil {
		return store.Run{}, err
	}
	edgeWorkspace, err := h.admitEdgeWorkspace(ctx, s, profile, in.Overrides)
	if err != nil {
		return store.Run{}, err
	}
	var contextMode string
	if in.CallHandoff != nil {
		if err := checkCallGrant(*in.CallHandoff, s, profile, edgeWorkspace); err != nil {
			return store.Run{}, err
		}
		contextMode = callTaskMode
	}
	ref, err := h.cfg.DrillChaos.BindRun(ctx, owner, sessionID, id)
	if err != nil {
		return store.Run{}, err
	}
	raw, err := json.Marshal(RunInput{CallHandoff: in.CallHandoff, ContextMode: contextMode, InboxApproval: in.InboxApproval, DrillBinding: ref, UntrustedInterop: harness.UntrustedInterop(ctx), CanvasSelection: in.CanvasSelection, Text: in.Text, Images: in.Images, ParentGrant: grant, EdgeWorkspace: edgeWorkspace})
	if err != nil {
		h.cfg.DrillChaos.ForgetRun(ref)
		return store.Run{}, err
	}
	overrides, err := json.Marshal(in.Overrides)
	if err != nil {
		h.cfg.DrillChaos.ForgetRun(ref)
		return store.Run{}, err
	}
	r, err := h.cfg.Durable.CreateRun(ctx, store.Run{ID: id, Owner: owner, DotID: s.DotID, SessionID: s.ID, ParentSessionID: s.ParentSessionID, Input: raw, Overrides: overrides})
	if err != nil {
		h.cfg.DrillChaos.ForgetRun(ref)
	}
	if operationID != "" && errors.Is(err, api.ErrConflict) {
		// Another replica may have committed while this replica was resolving
		// the current grant. Return that first grant only for the same request.
		prior, lookupErr := h.submittedRun(ctx, s, id, in)
		if !errors.Is(lookupErr, store.ErrNotFound) {
			return prior, lookupErr
		}
	}
	if err == nil {
		h.NotifyRunReady(ctx, owner)
	}
	return r, err
}

func (h *DynamicHarness) submittedRun(ctx context.Context, s harness.Session, id string, in TurnInput) (store.Run, error) {
	r, err := h.cfg.Durable.GetRun(ctx, s.Owner, id)
	if err != nil {
		return store.Run{}, err
	}
	if r.ID != id || r.Owner != s.Owner || r.SessionID != s.ID || r.DotID != s.DotID || r.ParentSessionID != s.ParentSessionID {
		return store.Run{}, api.ErrForbidden
	}
	// The service-derived parent grant is outside the user request. In
	// particular, publishing another bundle cannot change a committed run.
	var admitted RunInput
	if err := json.Unmarshal(r.Input, &admitted); err != nil {
		return store.Run{}, err
	}
	if admitted.UntrustedInterop != harness.UntrustedInterop(ctx) {
		return store.Run{}, api.ErrConflict
	}
	previous := TurnInput{CallHandoff: admitted.CallHandoff, InboxApproval: admitted.InboxApproval, Text: admitted.Text, Images: admitted.Images, CanvasSelection: admitted.CanvasSelection}
	if err := json.Unmarshal(r.Overrides, &previous.Overrides); err != nil {
		return store.Run{}, err
	}
	if !reflect.DeepEqual(previous, in) {
		return store.Run{}, api.ErrConflict
	}
	return r, nil
}

type runStep struct {
	calendarApproval *api.ProactiveInboxItem
	replayGeneration uint64
	replayAllowed    bool
	toolFailed       bool
	memoryEnabled    bool
	memoryContext    json.RawMessage
	analysisSource   string
	outputArtifact   string
	browser          browserEvidence
	claimCtx         context.Context
	toolSpan         trace.Span
	pendingPlan      *plan.Ledger
	definitions      []providers.ToolDefinition
	h                *DynamicHarness
	run              store.Run
	session          harness.Session
	in               RunInput
	c                runCheckpoint
	profile          HarnessProfile
}

func (h *DynamicHarness) ExecuteRunStep(ctx context.Context, r store.Run) (result store.Run, runErr error) {
	if err := defcon.CheckWrite(); err != nil {
		return r, err
	}
	direct := durable.InvocationSpan(ctx, r) == nil
	ctx, invocation := durable.StartInvocation(ctx, r)
	if invocation != nil {
		durable.RecordInvocation(ctx, r, h.cfg.Durable, h.cfg.Logger)
	}
	if direct {
		// Scheduled checkpoints already share a timer across the claim.
		if r.ParentRunID != "" {
			defer telemetry.TimeStage(ctx, r.AgentID(), telemetry.StageTool)()
		}
		defer func() {
			r.Status = result.Status
			store.RecordTraceUsage(ctx, h.cfg.Durable, r)
			telemetry.End(invocation, runErr)
		}()
	}
	step := runStep{h: h, run: r, claimCtx: ctx}
	err := h.cfg.Admission.WithSessionWrite(ctx, r.Owner, r.SessionID, func(owned context.Context) error {
		s, err := h.cfg.Store.Get(owned, r.Owner, r.SessionID)
		if err != nil {
			return err
		}
		if s.Owner != r.Owner || s.ID != r.SessionID || s.DotID != r.DotID {
			return api.ErrForbidden
		}
		step.session = s
		correlation := sessionCorrelation(s)
		correlation.RunID = r.ID
		owned = telemetry.WithCorrelation(owned, correlation)
		if telemetry.Enabled() {
			active, span := telemetry.Start(owned, "lamp.agent.step", telemetry.Run(r.ID),
				attribute.Int("lamp.checkpoint_step", r.CheckpointStep+1))
			owned = active
			defer func() { endExecution(span, err) }()
		}
		err = step.execute(owned)
		if errors.Is(err, fault.ErrMaintenance) {
			return err
		}
		if err == nil || owned.Err() != nil || errors.Is(err, errCheckpointIO) || errors.Is(err, context.Canceled) || errors.Is(err, store.ErrStaleLeaseFence) || errors.Is(err, api.ErrConflict) {
			return err
		}
		if errors.Is(err, errInvalidCheckpoint) {
			// Keep the unactionable evidence unchanged for inspection.
			id := faultTraceID(owned)
			f := fault.ReportInvariant(owned, fault.New(fault.InternalInvariant, err), id, telemetry.ReportPanic)
			e := f.Envelope(id)
			delta := store.RunStep{Status: store.RunFailed, LastError: "invalid run checkpoint", ExpectedHead: s.LastSeq, Checkpoint: r.Checkpoint}
			if !step.proactive() {
				delta.Stream = []store.RunEvent{step.stream(RuntimeEvent{Type: "turn.failed", Code: e.Code, Fault: &e})}
			}
			next, saveErr := h.cfg.Durable.CommitRunStep(owned, r, delta)
			if saveErr != nil {
				return fmt.Errorf("%w: %w", errCheckpointIO, saveErr)
			}
			step.run = next
			return nil
		}
		// Persist a sanitized terminal failure. Provider and tool errors can
		// contain prompts, command output or service credentials.
		f := fault.Classify(err)
		code := f.Envelope("").Message
		switch {
		case errors.Is(err, errSnapshotUnavailable):
			// This is already the error-handling path. Do not return an
			// uncommitted failure for the scheduler to reclaim indefinitely.
			if step.lastRemoteFailure() {
				return step.stopRemoteRetries(owned, step.c.WorkspaceBefore != "")
			}
			return step.waitRemoteRetry(owned, step.c.JobID)
		case errors.Is(err, errInteractionWaiting):
			if step.proactive() && step.c.Interaction != nil && step.c.Interaction.RiskReason == reconciliationRequired {
				// A scheduled run has no interactive caller to dismiss a
				// reconciliation request. Preserve the unresolved operation.
				step.clearInteraction()
				return step.failWithFault(owned, fault.New(fault.PolicyViolation, api.ErrForbidden), "prior tool outcome requires reconciliation")
			}
			return step.commitInteraction(owned)
		case errors.Is(err, errRevokedWithOutstandingEffect):
			code = "agent authorization changed; prior tool outcome requires reconciliation"
		case errors.Is(err, errToolOutcomeUnknown):
			if step.proactive() {
				return step.failWithFault(owned, fault.New(fault.PolicyViolation, api.ErrForbidden), "prior tool outcome requires reconciliation")
			}
			if step.c.NextCall >= 0 && step.c.NextCall < len(step.c.Calls) {
				step.clearInteraction()
				step.waitInteraction(step.effectiveCall(step.c.Calls[step.c.NextCall]), reconciliationRequired)
				return step.commitInteraction(owned)
			}
			code = "prior outcome requires reconciliation"
		case errors.Is(err, boundary.ErrDegenerateOutput):
			return step.failWithFault(owned, fault.ModelDegeneration(err), "model_output_degenerate")
		case errors.Is(err, errToolRetryLimit):
			return step.failWithFault(owned, toolFault(err), "tool_retry_limit")
		case errors.Is(err, ErrStepLimit):
			code = "model step limit reached"
		case errors.Is(err, store.ErrFallbackLimited):
			return step.failWithFault(owned, fault.Limit(time.Second, err), "cache_fallback_limited")
		case f.Category() == fault.TransientUpstream:
			return step.failWithFault(owned, f, "upstream_unavailable")
		case f.Category() == fault.CapacityExhausted:
			return step.failWithFault(owned, f, "quota_exceeded")
		case errors.Is(err, ErrContextLimit):
			code = "context budget exceeded"
		case errors.Is(err, ErrOutputLimit):
			code = "model output limit reached"
		case errors.Is(err, ErrContentFiltered):
			code = "content filtered"
		case errors.Is(err, errSpecialistOutput):
			code = "invalid specialist output"
		case errors.Is(err, api.ErrInvalid):
			code = "invalid request"
		case errors.Is(err, api.ErrForbidden):
			code = "authorization denied"
		}
		auditToolBlock(owned, f)
		return step.failWithFault(owned, f, code)
	})
	if err == nil && r.Status == store.RunRunning {
		switch step.run.Status {
		case store.RunCompleted, store.RunFailed, store.RunCompletedSuppressed, store.RunCanceled, store.RunQuarantined:
			h.cfg.DrillChaos.ForgetRun(step.in.DrillBinding)
			h.complete(harness.WithToolRunID(ctx, r.ID), step.session, step.profile, string(step.run.Status), step.c.ModelStep)
		}
	}
	return step.run, err
}

var errRevokedWithOutstandingEffect = errors.New("agent authorization changed with outstanding effect")
var errInvalidCheckpoint = errors.New("invalid run checkpoint")
var errCheckpointIO = errors.New("run store I/O failed")
var errToolOutcomeUnknown = errors.New("uncertain tool outcome")

func (s *runStep) execute(ctx context.Context) (stepErr error) {
	defer fault.Recover(ctx, faultTraceID(ctx), telemetry.ReportPanic, &stepErr)
	var overrides RunOverrides
	if err := json.Unmarshal(s.run.Input, &s.in); err != nil {
		return err
	}
	if s.in.DrillBinding != "" {
		bound, err := s.h.cfg.DrillChaos.ResumeRun(ctx, s.in.DrillBinding, s.run.Owner, s.session.ID, s.run.ID)
		if err != nil {
			return err
		}
		ctx = bound
	}
	if (s.proactive() || s.run.Origin == store.OriginMemoryWeave) && s.in.Participant == nil {
		s.in.Participant = &api.Participant{ActorID: "lamp-scheduler", DisplayName: "lamp Scheduler", ActorType: "SYSTEM"}
	}
	if s.in.Participant != nil {
		if s.in.Participant.Validate() != nil {
			return errInvalidCheckpoint
		}
		ctx = api.WithInitiatingParticipant(ctx, *s.in.Participant)
	}
	if s.session.AppID != "" && !s.proactive() && s.run.Origin != store.OriginMemoryWeave {
		if s.in.Participant == nil || s.in.Participant.Validate() != nil {
			return errInvalidCheckpoint
		}
		origin := s.in.ExternalOrigin
		if s.run.OriginEventSeq != 0 {
			origin = &externalRunOrigin{SessionKey: s.session.ExternalSessionKey, MessageID: s.run.TriggerExternalMessageID, BotHopCount: s.in.BotHopCount}
		}
		if origin == nil || !api.ValidExternalID(origin.SessionKey) || !api.ValidExternalID(origin.MessageID) || origin.BotHopCount < 0 {
			return errInvalidCheckpoint
		}
		ctx = context.WithValue(ctx, externalOriginKey{}, *origin)
	}
	if err := json.Unmarshal(s.run.Overrides, &overrides); err != nil {
		return err
	}
	version := uint32(checkpointVersion)
	if s.in.AnalysisOnly {
		if err := s.validateBriefing(); err != nil {
			return err
		}
		version = api.BriefingCheckpointVersion
	}
	if len(s.run.Checkpoint) != 0 {
		if err := s.c.decodeVersion(s.run.Checkpoint, s.run.ID, version); err != nil {
			return err
		}
	} else if s.run.CheckpointStep != 0 {
		return errInvalidCheckpoint
	}
	if s.in.AnalysisOnly {
		if s.c.Version != api.BriefingCheckpointVersion || len(s.c.OpaqueReasoning) != 0 {
			return errInvalidCheckpoint
		}
	} else if !s.h.cfg.LegacyCheckpointWrites {
		s.c.Version = checkpointVersion
	}
	if (s.c.PulseStarted || len(s.c.PrivateEvents) > 0) && !s.proactive() {
		return errInvalidCheckpoint
	}
	p, _, err := s.h.sessionProfile(ctx, s.session, overrides)
	if err != nil {
		if errors.Is(err, api.ErrForbidden) && (s.c.ToolIntent != nil || s.c.JobID != "") {
			return errRevokedWithOutstandingEffect
		}
		return err
	}
	if s.in.Delegated && p.DelegationContract != nil {
		if err := s.h.validateDelegationInput(p, json.RawMessage(s.in.Text)); err != nil {
			if s.c.ToolIntent != nil || s.c.JobID != "" {
				return errRevokedWithOutstandingEffect
			}
			return err
		}
	}
	// Retain only an authorization ceiling for the fixed read. The personal
	// analysis profile and its passport still grant no tools to the model.
	var snapshotTools []string
	if s.in.SnapshotRevision != 0 {
		if s.in.SnapshotRevision < 1 || !s.personalPulse() || s.session.ParentSessionID != "" || s.in.UntrustedInterop {
			return api.ErrForbidden
		}
		if s.run.Origin == store.OriginProactiveEventBatch {
			if !s.ownerInbox() || s.in.ContextMode != "" || len(s.in.Events) == 0 {
				return api.ErrForbidden
			}
		} else {
			if len(s.in.Events) != 0 || s.h.cfg.PulseSnapshot == nil {
				return api.ErrForbidden
			}
			snapshotTools = p.ToolNames
		}
	}
	if s.in.CallHandoff != nil || s.in.ContextMode == callTaskMode {
		if err := s.checkCallHandoff(ctx, p, overrides); err != nil {
			return err
		}
	} else if s.in.ContextMode != "" && s.in.ContextMode != pulse.ContextIsolated && s.in.ContextMode != pulse.ContextSessionMemory {
		return api.ErrForbidden
	}
	if s.in.ContextMode == pulse.ContextSessionMemory && s.run.Origin != store.OriginProactiveEventBatch {
		return api.ErrForbidden
	}
	s.memoryEnabled = p.MemoryPolicy != "" && p.MemoryPolicy != "NONE" && canReadMemory(p)
	if s.analysisPulse() {
		p, err = s.analysisProfile(p)
		if err != nil {
			return err
		}
	}
	digest, err := p.extensionDigest(s.c.Calls, s.c.Offered)
	if err != nil {
		return err
	}
	if s.h.cfg.Agents != nil && s.c.started() && (s.c.AgentVersion != p.AgentVersion || s.c.ExtensionDigest != digest) {
		if s.c.ToolIntent != nil || s.c.JobID != "" {
			// A side effect may already have been accepted before publication.
			// Keep its receipt for reconciliation without polling or retrying.
			return errRevokedWithOutstandingEffect
		}
		return api.ErrUnauthorizedForAgent
	}
	s.c.AgentVersion = p.AgentVersion
	if !s.c.started() && s.run.Origin == store.OriginUserTurn {
		s.c.EvalSystemPrompt = p.SystemPrompt
		if capture := s.h.cfg.CaptureConnectorBindings; capture != nil && s.c.Version != 0 &&
			s.session.AppID == "" && !s.in.UntrustedInterop && !s.c.InteropRestricted {
			s.c.ConnectorBindings, err = capture(ctx, s.session.Owner, p.ToolNames)
			if err != nil {
				return err
			}
		}
	}
	ctx = tools.WithMCPBindings(ctx, s.c.ConnectorBindings)
	s.session.AgentVersion = p.AgentVersion
	s.profile = p
	if p.routingEnabled {
		s.c.ToolFailures.TrackConsecutive()
	}
	ctx = agentContext(ctx, s.session, p, s.run.ID, max(s.c.ModelStep, 1))
	if s.run.CheckpointStep == 0 && !s.c.started() {
		s.h.cfg.Logger.InfoContext(ctx, "agent invocation started")
	}
	ctx, err = startIFC(ctx, p, s.run.TaintState, max(1, s.c.ModelStep), func(saveCtx context.Context, next ifc.State) error {
		if err := s.h.cfg.Durable.SaveTaint(saveCtx, s.run, next); err != nil {
			return fmt.Errorf("%w: %w", errCheckpointIO, err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if s.c.UntrustedReply && (s.c.Decision == nil || s.c.Decision.Decision != store.Respond && s.c.Decision.Decision != store.Reject || !s.c.InteropRestricted) {
		return errInvalidCheckpoint
	}
	if s.in.UntrustedInterop || s.c.InteropRestricted {
		ctx = harness.WithUntrustedInterop(ctx)
		if err := ifc.Observe(ctx, harness.InteropSource); err != nil {
			return err
		}
	}
	if err := s.seedOwner(ctx); err != nil {
		return err
	}
	if telemetry.Enabled() {
		span := trace.SpanFromContext(ctx)
		correlation := telemetry.CorrelationFrom(ctx)
		telemetry.StampCorrelation(span, correlation)
		if s.session.Topology == "GROUP" {
			span.SetAttributes(attribute.Int("lamp.bot_hop_count", s.in.BotHopCount))
		}
		if invocation := durable.InvocationSpan(ctx, s.run); invocation != nil {
			if s.run.AgentID() == "" {
				telemetry.NameAgentInvocation(invocation, s.session.AgentID)
			}
			telemetry.StampCorrelation(invocation, correlation)
			if s.session.Topology == "GROUP" {
				invocation.SetAttributes(attribute.Int("lamp.bot_hop_count", s.in.BotHopCount))
			}
		}
		if !s.c.started() && !s.proactive() {
			span.SetAttributes(attribute.Int("lamp.input_bytes", len(s.in.Text)))
			telemetry.Content(span, "lamp.input", s.in.Text)
		}
	}
	if target := s.in.EdgeWorkspace; target != nil && !interopTainted(ctx) {
		if s.run.Origin == store.OriginUserTurn && edgeSession(s.session, p) && target.AgentID == p.AgentID && target.AgentVersion == p.AgentVersion {
			binding := edgeRunContext{Target: target.Target, Capabilities: target.Capabilities, RunID: s.run.ID, Epoch: s.run.LeaseEpoch, Owner: s.run.Owner, SessionID: s.session.ID}
			if h := s.in.CallHandoff; h != nil {
				binding.readPath = h.EdgeRead.Path
			}
			ctx = context.WithValue(ctx, edgeRunKey{}, binding)
		} else {
			return api.ErrUnauthorizedForAgent
		}
	}
	ctx, err = s.h.quotaContext(ctx, s.session, p, s.run, s.in.Participant)
	if err != nil {
		return err
	}
	if bind := s.h.cfg.BindRun; bind != nil {
		bound, stop, err := bind(ctx, s.run, p)
		if err != nil {
			return err
		}
		defer stop()
		ctx = bound
	}
	ctx = store.WithRunFence(ctx, s.run)
	if s.in.Delegated {
		ctx = withSpecialistArtifacts(ctx, s.session, s.in.DelegationArtifacts)
	}
	ctx = harness.WithToolRunID(ctx, s.run.ID)
	ctx = context.WithValue(ctx, modelStepKey{}, s.c.ModelStep)
	ctx = context.WithValue(ctx, wakeupRunKey{}, !s.proactive() && s.run.Origin != store.OriginMemoryWeave)
	if !s.proactive() && s.run.Origin != store.OriginMemoryWeave {
		ctx = context.WithValue(ctx, previewRunKey{}, true)
	}
	if !s.proactive() && s.run.Origin != store.OriginMemoryWeave {
		ctx = context.WithValue(ctx, durablePlanKey{}, true)
	}
	if s.c.Plan != nil {
		if s.c.Plan.Validate() != nil || s.c.Plan.RunID != s.run.ID || s.c.Plan.SessionID != s.session.ID || ctx.Value(durablePlanKey{}) != true {
			return errInvalidCheckpoint
		}
		ctx = context.WithValue(ctx, activePlanKey{}, planProjection{s.c.Plan, s.c.PlanVerify, s.c.PlanReport})
	}
	ctx = context.WithValue(ctx, swarmTurnKey{}, s.run.Origin != store.OriginMemoryWeave && !s.proactive())
	if s.run.Origin == store.OriginMemoryWeave {
		return s.maintainMemory(ctx)
	}
	if s.h.interactive {
		ctx = context.WithValue(ctx, interactiveRunKey{}, true)
	}
	if s.run.PersonalComputerUsed {
		comp, err := toolCompartment(ctx, s.session)
		if err != nil {
			return err
		}
		if comp.Class == traffic.DrillShadow {
			// The isolated worker starts with clean cassette state. No
			// production workspace may be resumed, even after a handoff.
			err = chaos.CheckFor(ctx, comp.TenantID, comp.UserID, chaos.SandboxWakeFail)
		} else if s.h.cfg.ResumeComputer != nil {
			err = s.h.cfg.ResumeComputer(ctx, s.run.Owner)
		}
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, store.ErrStaleLeaseFence) || errors.Is(err, api.ErrForbidden) || errors.Is(err, api.ErrInvalid) {
				return err
			}
			// Known computer downtime is a scheduled retry. Preserve the tool
			// receipt, checkpoint and crash-takeover allowance.
			return s.waitRemoteRetry(ctx, s.c.JobID)
		}
		if s.c.ToolIntent == nil {
			// Reacquiring the user's computer ends this outage. Do not
			// transfer it to an unrelated tool dispatched in a later step.
			s.c.RemoteFailures = 0
		}
	}
	var window harness.Window
	if s.contextMemoryPulse() && s.session.Topology != "GROUP" {
		window, err = s.contextPulseWindow(ctx)
	} else {
		window, err = s.executionWindow(ctx)
	}
	if err != nil {
		return err
	}
	if err := s.seedSteers(ctx, window.Events); err != nil {
		return err
	}
	if s.in.InboxApproval != nil && len(s.c.Calls) == 0 {
		ctx, err = s.withInboxDraft(ctx)
		if err != nil {
			return err
		}
		if s.calendarApproval != nil {
			return s.calendarTurn(ctx)
		}
	}
	if s.proactive() {
		if !s.c.PulseStarted {
			s.c.PulseStarted, s.c.ModelStep = true, 1
			return s.commit(ctx, store.RunStep{Status: store.RunRunning}, nil)
		}
		if s.in.SnapshotRevision != 0 {
			if s.run.Origin == store.OriginProactiveEventBatch {
				return s.publishGitHubNotification(ctx)
			}
			scan, err := s.readPulseSnapshot(ctx, snapshotTools)
			if err != nil {
				return err
			}
			if scan != nil {
				if !s.ownerInbox() || scan.Revision != s.in.SnapshotRevision {
					return api.ErrForbidden
				}
				if err := ifc.Observe(ctx, "external_events"); err != nil {
					return err
				}
				return s.commit(ctx, store.RunStep{Status: store.RunCompletedSuppressed, CalendarObservation: scan}, nil)
			}
		}
		if s.contextMemoryTools() {
			s.memoryContext, err = s.readPulseMemoryContext(ctx, window)
			if err != nil {
				return err
			}
		}
		window, err = s.pulseWindow(window)
		if err != nil {
			return err
		}
	}
	state, err := s.h.restore(ctx, s.session, window)
	if err != nil {
		return err
	}
	if !s.c.started() {
		if s.run.OriginEventSeq != 0 {
			// Ingress committed this message and reserved the run together.
			// The pinned window already contains the user event exactly once.
			last := window.Events[len(window.Events)-1]
			if last.Seq != s.run.OriginEventSeq || last.Role != api.User || last.ExternalMessageID != s.run.TriggerExternalMessageID ||
				s.in.UntrustedInterop != (last.DataSource(s.session) == harness.InteropSource) ||
				last.Participant == nil || s.in.Participant == nil || *last.Participant != *s.in.Participant || last.BotHopCount != s.in.BotHopCount {
				return errInvalidCheckpoint
			}
			s.c.OriginSeq, s.c.OriginEventID, s.c.ModelStep = last.Seq, last.ID, 1
			return s.commit(ctx, store.RunStep{Status: store.RunRunning}, []RuntimeEvent{{Type: "turn.started", EventID: last.ID}})
		}
		state.nextTurn()
		e := harness.SessionEvent{Role: api.User, Modality: api.Text, Text: s.in.Text, Media: s.in.Images}
		if len(e.Media) > 0 {
			e.Modality = api.Image
		}
		user, err := s.h.content(ctx, s.run.Owner, e)
		if err != nil {
			return err
		}
		user.UntrustedSource = s.inputSource()
		if s.delegatedInput() {
			user.TrustLevel = api.TrustedSystem
		}
		history, err := s.h.history(ctx, s.session, window)
		if err != nil {
			return err
		}
		_, defs, err := s.h.plan(ctx, s.session, p, state, false)
		if err != nil {
			return err
		}
		// Check the required turn before committing it. The optional memory
		// prefix belongs to the model step, after any steering or takeover.
		if _, err = s.h.projectBudget(ctx, s.session, append(history, user), state, p, defs, nil); err != nil {
			return err
		}
		e.Tool, err = json.Marshal(checkpoint{State: state, UntrustedSource: user.UntrustedSource, Delegated: s.delegatedInput()})
		if err != nil {
			return err
		}
		s.c.OriginSeq = s.session.LastSeq + 1
		s.c.ModelStep = 1
		return s.commit(ctx, store.RunStep{Status: store.RunRunning, Events: []harness.SessionEvent{e}}, []RuntimeEvent{{Type: "turn.started"}})
	}
	stepCtx, defs, err := s.toolPlan(ctx, p, state)
	if err != nil {
		return err
	}
	if len(s.c.Calls) > 0 {
		if s.contextMemoryTools() && s.allSearchMemoryCalls(s.c.Calls) {
			return s.runPulseSearchMemory(stepCtx, defs)
		}
		if progress := s.repeatedPage(window.Events, defs); progress != nil {
			stepCtx = context.WithValue(stepCtx, pageProgressKey{}, progress)
		}
		// Restore the scope of the original prediction after the model checkpoint.
		if p.enabled(api.MiddlewareSpeculation) {
			stepCtx = s.h.readScope(stepCtx, s.run.ID, s.c.ModelStep, s)
		}
		return s.tool(stepCtx, defs)
	}
	if s.c.ModelStep > p.MaxSteps {
		return ErrStepLimit
	}
	var model providers.ChatProvider
	if !p.routingEnabled {
		model, err = s.h.cfg.Chat(ctx, p.ModelRole)
		if err != nil {
			return err
		}
		if model == nil {
			return errors.New("chat provider unavailable")
		}
	}
	// All completed tool receipts are durable. Drain after registry/provider
	// setup so steering accepted during setup reaches this model request.
	var steers []store.AppliedSteer
	if !s.proactive() {
		steers, err = s.h.cfg.Durable.DrainSteers(ctx, s.run)
	}
	if err != nil {
		return fmt.Errorf("%w: %w", errCheckpointIO, err)
	}
	for _, applied := range steers {
		e := applied.SessionEvent
		if applied.CanvasSelection != nil {
			s.c.SteeredSelection = applied.CanvasSelection
		}
		if e.Owner != s.run.Owner || e.SessionID != s.session.ID || e.Role != api.User || e.Subtype != "STEER" {
			return errInvalidCheckpoint
		}
		if !slices.Contains(s.c.WindowSeqs, e.Seq) {
			s.c.WindowSeqs = append(s.c.WindowSeqs, e.Seq)
			window.Events = append(window.Events, e)
		}
		if err := s.seedSteers(ctx, []harness.SessionEvent{e}); err != nil {
			return err
		}
		window.Head = max(window.Head, e.Seq)
		if e.Seq > s.session.LastSeq && s.session.ActiveHeadSeqNo != nil {
			s.session.ActiveHeadSeqNo = nil
			s.session.LineageRevision++
		}
		s.session.LastSeq = max(s.session.LastSeq, e.Seq)
	}
	// A steer breaks a sequence of repeated reads before building the request.
	if progress := s.repeatedPage(window.Events, defs); progress != nil {
		ctx = context.WithValue(ctx, pageProgressKey{}, progress)
		stepCtx = context.WithValue(stepCtx, pageProgressKey{}, progress)
	}
	if !s.analysisPulse() && s.h.cfg.Continuations != nil && s.c.Version == checkpointVersion {
		s.replayGeneration, s.replayAllowed = s.h.replayMemoryGeneration(ctx, s.session)
	}
	var recallLedger *memoryLedger
	if canReadMemory(p) && (p.grants("search_memory") || p.grants("memory_search")) {
		ctx = context.WithValue(ctx, scriptMemoryOriginKey{}, s.c.OriginSeq)
		if s.feedbackRunID() != "" {
			recallLedger = &memoryLedger{origin: s.c.OriginSeq}
			ctx = context.WithValue(ctx, memoryProjectionKey{}, recallLedger)
		}
	}
	history, err := s.h.historyWithContinuations(ctx, s.session, window, s.openContinuations(ctx))
	if err != nil {
		return err
	}
	selection := s.in.CanvasSelection
	if s.c.SteeredSelection != nil {
		selection = s.c.SteeredSelection
	}
	canvasTail, err := s.h.canvasContext(ctx, s.session, p, selection)
	if err != nil {
		return err
	}
	if canvasTail != "" {
		ctx = context.WithValue(ctx, canvasTailKey{}, canvasTail)
	}
	var route providers.RoutingDecision
	if p.routingEnabled {
		ctx, err = routeContext(ctx, s.session)
		if err != nil {
			return err
		}
		// Classify the deterministic budget projection before optional memory
		// retrieval or model middleware. A route checkpoint adds no inference.
		basis := providers.ChatRequest{Tools: defs}
		if s.c.ModelRoute.Tier == "" {
			basis.Messages, err = s.h.projectBudget(ctx, s.session, history, state, p, defs, nil)
			if err != nil {
				return err
			}
		}
		route, err = s.h.selectModelRoute(ctx, p, basis, s.c.ModelRoute, s.c.ToolFailures)
		if err != nil {
			return err
		}
		if route != s.c.ModelRoute {
			// Persist the route before sending the prompt. A takeover after a
			// lost provider response must retain the selected tier.
			s.c.ModelRoute = route
			return s.commit(ctx, store.RunStep{Status: store.RunRunning}, nil)
		}
	}
	var messages []providers.Message
	if s.analysisPulse() {
		// Keep the bounded projection and provenance checks, but never attach
		// optional memory, middleware notes, or a speculative read scope.
		messages, err = s.h.projectInput(ctx, s.session, history, state, p, defs, nil)
	} else {
		messages, err = s.h.prepareModelInput(ctx, s.session, history, state, p, defs, &stepCtx, s)
	}
	if err != nil {
		return err
	}
	modelCtx := modelContext(ctx, state, p, window)
	if p.routingEnabled {
		modelCtx, model, err = s.h.routedModel(modelCtx, route)
		if err != nil {
			return err
		}
	}
	var planReport *plan.VerificationReport
	var planNeedsNudge bool
	if s.c.Plan != nil {
		r, nudge := plan.NeedsVerificationNudge(s.c.Plan, extractPlanReceipts(window.Events, s.c.OriginSeq))
		planReport, planNeedsNudge = &r, nudge
	}
	guardPlan := p.enabled(api.MiddlewareTail) && s.c.Plan != nil && planNeedsNudge && !s.c.PlanNudged && s.c.ModelStep < p.MaxSteps && (p.grants("plan_update") || p.grants("plan_write"))
	chatReq := providers.ChatRequest{Model: p.Model, Messages: messages, Tools: defs}
	memoryRefs := recallLedger.release(chatReq.Messages)
	reply, usage, err := s.streamDurableModel(ctx, modelCtx, stepCtx, p, model, chatReq, guardPlan)
	if err != nil {
		return err
	}
	if err := s.h.afterModel(stepCtx, s.session, p, len(reply.ToolCalls)); err != nil {
		return err
	}
	if err := s.h.checkAgentRevision(ctx, s.session, p); err != nil {
		return err
	}
	if s.proactive() {
		if s.contextMemoryTools() && s.canCheckpointSearchMemory(reply.ToolCalls) {
			return s.checkpointSearchMemory(ctx, reply, usage)
		}
		// An isolated analysis may end with one local decision.
		if s.analysisPulse() && len(reply.ToolCalls) > 1 {
			return api.ErrForbidden
		}
		if s.ownerInbox() && len(reply.ToolCalls) == 1 && reply.ToolCalls[0].Name == proposeOwnerAction {
			return s.proposePulse(ctx, reply.ToolCalls[0], usage)
		}
		if handled, err := s.suppressPulse(ctx, reply, usage); handled {
			return err
		}
		// Providers may return calls that were never offered. Reject those
		// before recording any tool proposal that could later be resumed.
		if s.analysisPulse() && len(reply.ToolCalls) != 0 {
			return api.ErrForbidden
		}
		if len(reply.ToolCalls) == 0 && (len(reply.Parts) == 0 || strings.TrimSpace(reply.Parts[0].Text) == "") {
			// An empty response is neither an explicit suppression nor a
			// storage failure that another worker should retry.
			return errors.New("empty proactive response")
		}
	}
	s.c.PlanVerify = false
	s.c.PlanReport = nil
	if guardPlan && len(reply.ToolCalls) == 0 {
		s.c.PlanNudged, s.c.PlanVerify = true, true
		s.c.PlanReport = planReport
		s.c.ModelStep++
		return s.commit(ctx, store.RunStep{Status: store.RunRunning, PlanVerification: true, PrivateCachedPromptTokens: uint64(usage.CachedPromptTokens)}, nil)
	}
	ev := harness.SessionEvent{Role: api.Assistant, Modality: api.Text}
	if len(reply.ToolCalls) == 0 {
		ev.Text = reply.Parts[0].Text
		if strings.TrimSpace(ev.Text) == "" {
			memoryRefs = nil
		}
		ev.Tool = answerReceipt(ctx, p.evalConfig(s.session), s.c.OriginSeq, s.proactive(), s.personalPulse(), s.reflexion(ctx, window.Events), s.feedbackRunID(), planReport, memoryRefs...)
		ev.InputTokens, ev.OutputTokens = uint64(usage.InputTokens), uint64(usage.OutputTokens)
		ev.CachedPromptTokens = uint64(usage.CachedPromptTokens)
		delta := store.RunStep{Status: store.RunCompleted}
		if api.IsSystemAgentID(s.session.AgentID) {
			answer, uri, size, err := s.specialistOutput(ctx, ev.Text)
			if err != nil {
				return err
			}
			ev.Text = answer
			if s.in.SwarmParentRun != "" {
				delta.SwarmSummary, delta.SwarmDetailURI, delta.SwarmDetailBytes = answer, uri, size
			} else {
				delta.DelegatedSummaryChars, delta.DelegatedDetailBytes = int64(utf8.RuneCountInString(answer)), size
			}
		}
		delta.Events = []harness.SessionEvent{ev}
		if s.ownerInbox() {
			delta.InboxItem = s.reportItem(ev.Text)
		}
		err := s.commit(ctx, delta, []RuntimeEvent{{Type: "turn.completed", Step: s.c.ModelStep, Text: ev.Text, PersonalPulse: s.personalPulse(), PlanVerification: planReport}})
		if err == nil && !s.analysisPulse() {
			s.h.compactCommitted(context.WithValue(ctx, postTurnMaintenanceKey{}, true), s.session)
		}
		return err
	}
	ev, err = runToolEvent(reply, activity{}, s.batchID())
	if err != nil {
		return err
	}
	ev.InputTokens, ev.OutputTokens = uint64(usage.InputTokens), uint64(usage.OutputTokens)
	ev.CachedPromptTokens = uint64(usage.CachedPromptTokens)
	s.c.Calls = reply.ToolCalls
	s.rememberContinuation(ctx, reply.Continuation)
	s.c.Offered = nil
	for _, d := range defs {
		s.c.Offered = append(s.c.Offered, d.Name)
	}
	s.c.ExtensionDigest, err = p.extensionDigest(s.c.Calls, s.c.Offered)
	if err != nil {
		return err
	}
	var events []RuntimeEvent
	for _, call := range reply.ToolCalls {
		events = append(events, RuntimeEvent{Type: "tool.call", Step: s.c.ModelStep, CallID: call.ID, ToolName: call.Name})
	}
	return s.commit(ctx, store.RunStep{Status: store.RunRunning, Events: []harness.SessionEvent{ev}}, events)
}

func (s *runStep) streamDurableModel(ctx, modelCtx, stepCtx context.Context, p HarnessProfile, model providers.ChatProvider, req providers.ChatRequest, guardPlan bool) (reply providers.Message, usage providers.Usage, err error) {
	modelCtx, cancel := context.WithCancel(modelCtx)
	defer cancel()
	batch := streamDeltaBatcher{runs: s.h.cfg.Durable, claim: s.run, cancel: cancel}
	defer func() {
		// Drain partial output even on a provider error. A failed journal
		// write takes precedence over the resulting model cancellation.
		if flushErr := batch.flush(ctx); flushErr != nil {
			err = flushErr
		}
	}()
	emit := func(e RuntimeEvent) error {
		// A specialist's final object can contain an unvalidated draft or a
		// full report. Release only the validated, bounded result after commit.
		if (guardPlan || api.IsSystemAgentID(s.session.AgentID)) && isStreamDelta(e.Type) {
			return ctx.Err()
		}
		if s.proactive() && e.Type != "model.usage" {
			return ctx.Err()
		}
		return batch.emit(ctx, s.stream(e))
	}
	if err := emit(RuntimeEvent{Type: "model.started", Step: s.c.ModelStep}); err != nil {
		return reply, usage, err
	}
	return s.h.streamWithPrefetch(modelCtx, stepCtx, s.session, p, model, req, s.c.ModelStep, emit)
}

func (s *runStep) stream(e RuntimeEvent) store.RunEvent {
	e.SessionID = s.session.ID
	b, _ := json.Marshal(e)
	return store.RunEvent{Type: e.Type, Data: b}
}

func (s *runStep) commit(ctx context.Context, delta store.RunStep, stream []RuntimeEvent) error {
	if delta.Status == store.RunCompleted && s.run.ParentSessionID != "" && !api.IsSystemAgentID(s.session.AgentID) {
		if err := s.swarmOutput(ctx, &delta); err != nil {
			return err
		}
	}
	if s.pendingPlan != nil {
		delta.Plan = s.pendingPlan
	}
	if s.proactive() && delta.Status != store.RunCompleted {
		for _, e := range delta.Events {
			if e.Modality != api.ToolUse {
				return errInvalidCheckpoint
			}
			s.c.PrivateEvents = append(s.c.PrivateEvents, e)
			delta.PrivateCachedPromptTokens += e.CachedPromptTokens
		}
		delta.Events, stream = nil, nil
	}
	newOrigin := len(delta.Events) > 0 && delta.Events[0].Role == api.User && s.c.OriginSeq == s.session.LastSeq+1
	for {
		err := s.commitAtHead(ctx, delta, stream, newOrigin)
		if err == nil {
			break
		}
		// A snapshot can lose its grant while the read or inference is
		// in flight. Its publication transaction has rolled back. Finish
		// the run with a sanitized failure instead of retrying stale work.
		if s.personalPulse() && s.in.SnapshotRevision > 0 &&
			(delta.InboxItem != nil || delta.CalendarObservation != nil) && errors.Is(err, api.ErrForbidden) {
			return err
		}
		if !errors.Is(err, api.ErrConflict) {
			return fmt.Errorf("%w: %w", errCheckpointIO, err)
		}
		latest, advanceErr := store.AdvancedCanvasHead(ctx, s.h.cfg.Store, s.session)
		if advanceErr != nil {
			return fmt.Errorf("%w: %w", errCheckpointIO, errors.Join(err, advanceErr))
		}
		s.session = latest
	}
	r := s.run
	if s.in.SwarmParentRun != "" && (r.Status == store.RunCompleted || r.Status == store.RunFailed) {
		if err := s.settleSwarmChild(ctx, s.in.SwarmParentRun, r.ID, s.session.AgentID); err != nil {
			s.h.cfg.Logger.Warn("swarm quota settlement deferred to reconciliation", "run_id", r.ID)
		}
	}
	if len(delta.Events) > 0 && s.session.ActiveHeadSeqNo != nil {
		s.session.ActiveHeadSeqNo = nil
		s.session.LineageRevision++
	}
	s.session.LastSeq += uint64(len(delta.Events))
	return nil
}

// Link a direct personal answer to its producing run in the same commit.
// Business applications already hold their own authenticated ingress receipts.
// A replay of a projected or delegated answer must not gain feedback authority.
func (s *runStep) feedbackRunID() string {
	if !s.directPersonalRun() {
		return ""
	}
	return s.run.ID
}

func (s *runStep) directPersonalRun() bool {
	r, session := s.run, s.session
	if r.Origin != store.OriginUserTurn || s.c.OriginSeq == 0 || r.ParentRunID != "" ||
		r.Owner != session.Owner || r.SessionID != session.ID || r.DotID != session.DotID ||
		session.AppID != "" || session.ParentSessionID != "" || api.IsSystemAgentID(session.AgentID) ||
		(session.Kind != harness.Primary && session.Kind != harness.Task) || strings.HasPrefix(r.Owner.TenantID, "app.") ||
		s.in.DrillBinding != "" || s.in.Participant != nil || s.c.InteropRestricted || s.delegatedInput() || s.inputSource() != "" {
		return false
	}
	return true
}

// Bind predicted sequence numbers only when attempting the database commit.
// If a human saved a canvas during inference, the caller can recalculate all
// affected receipts at the new head without dispatching the model or tool again.
func (s *runStep) commitAtHead(ctx context.Context, delta store.RunStep, stream []RuntimeEvent, newOrigin bool) error {
	delta.ExpectedHead = s.session.LastSeq
	if len(delta.Events) > 0 || delta.WorkspaceCheckpoint != nil || delta.InboxItem != nil || delta.CalendarObservation != nil {
		delta.ExpectedLineageRevision = &s.session.LineageRevision
	}
	checkpoint := s.c
	if len(delta.Events) > 0 {
		checkpoint.WindowSeqs = slices.Clip(checkpoint.WindowSeqs)
	}
	if newOrigin {
		checkpoint.OriginSeq = s.session.LastSeq + 1
	}
	for i := range delta.Events {
		e := &delta.Events[i]
		e.Owner, e.SessionID, e.DotID = s.run.Owner, s.session.ID, s.session.DotID
		e.ID = harness.RunEventID(s.run.ID, s.run.CheckpointStep+1, i)
		if s.session.AppID != "" && e.Role == api.Assistant && (s.run.OriginEventSeq != 0 || s.proactive()) {
			e.Participant = &api.Participant{ActorID: s.session.AgentID, ActorType: "AGENT", DisplayName: s.session.AgentID, ReplyToExternalMessageID: s.run.TriggerExternalMessageID}
			e.ExternalMessageID = "lamp:event:" + e.ID
			e.BotHopCount = s.in.BotHopCount + 1
		}
		e.Seq = s.session.LastSeq + uint64(i+1)
		checkpoint.WindowSeqs = append(checkpoint.WindowSeqs, e.Seq)
	}
	if cp := delta.WorkspaceCheckpoint; cp != nil {
		cp.SeqNo = s.session.ActiveHead()
		if len(delta.Events) > 0 {
			cp.SeqNo = delta.Events[len(delta.Events)-1].Seq
		}
		if !s.proactive() {
			meta, _ := json.Marshal(map[string]any{"checkpoint_id": cp.ID, "seq_no": cp.SeqNo, "step_no": cp.StepNo, "target_kind": cp.TargetKind, "files_changed_count": cp.FilesChangedCount, "lines_added": cp.LinesAdded, "lines_deleted": cp.LinesDeleted})
			delta.Stream = append(delta.Stream, store.RunEvent{Type: "agent.workspace.checkpoint", Data: meta})
		}
	}
	switch {
	case s.c.ToolIntent != nil || s.c.IntentEpoch != 0:
		checkpoint.Phase = phaseDispatching
	case len(s.c.Calls) > 0:
		checkpoint.Phase = phaseModelSaved
	default:
		checkpoint.Phase = phaseCommitted
	}
	switch delta.Status {
	case store.RunCompleted, store.RunCompletedSuppressed, store.RunFailed, store.RunCanceled:
		checkpoint.OpaqueReasoning = nil
	}
	raw, err := checkpoint.encode()
	if err != nil {
		return err
	}
	delta.Checkpoint = raw
	for _, e := range stream {
		// Proposals in a batch share one canonical assistant event. Match
		// streaming UI receipts to the same event when history is reloaded.
		if len(delta.Events) == 1 {
			e.EventID = delta.Events[0].ID
			if e.OutputArtifact != "" {
				e.OutputSeq = delta.Events[0].Seq
			}
		}
		delta.Stream = append(delta.Stream, s.stream(e))
	}
	r, err := s.h.cfg.Durable.CommitRunStep(ctx, s.run, delta)
	if err != nil {
		return err
	}
	s.run, s.c = r, checkpoint
	if delta.Status == store.RunRunning {
		var point chaos.Point
		switch checkpoint.Phase {
		case phaseModelSaved:
			point = chaos.AbortModelSaved
		case phaseDispatching:
			point = chaos.AbortToolDispatch
		}
		if point != "" && chaos.TakeFor(ctx, r.Owner.TenantID, r.Owner.UserID, point) {
			// The canonical commit already succeeded. Return at the same lost-
			// acknowledgement boundary as a disconnected worker. The scheduler
			// leaves the lease to expire; no process or other claim is stopped.
			return chaos.ErrCheckpoint
		}
	}
	return nil
}

func (s *runStep) waitRemote(ctx context.Context, job string) error {
	return s.remoteWake(ctx, job, time.Second)
}

func (s *runStep) remoteWake(ctx context.Context, job string, delay time.Duration) error {
	s.c.JobID = job
	status := store.RunWaitingRemoteJob
	if job == "" {
		status = store.RunWaitingTimer
	}
	return s.commit(ctx, store.RunStep{Status: status, PendingRemoteJobID: job, WakeAt: time.Now().Add(delay)}, nil)
}

func (s *runStep) batchID() string {
	return dispatchID("tool-batch", s.run.ID, fmt.Sprint(s.c.ModelStep))
}
