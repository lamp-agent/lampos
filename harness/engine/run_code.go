package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/builtins"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

var errCodeDiverged = errors.New("saved script tool sequence differs from replay")

// A suspended job yields the run lease. The next runtime recreates the VM
// from the saved script and reaches the same call through durable receipts.
// If a long script exhausted its total memo budget, still deliver the
// rejection to the model as the outer tool result.
type codeRejected struct{ result json.RawMessage }

func (*codeRejected) Error() string { return "inner tool rejected" }

type codeWait struct {
	jobID   string
	offline bool
}

func (*codeWait) Error() string { return "waiting for script tool job" }

type codeReplay struct {
	step    *runStep
	outer   providers.ToolCall
	journal store.InnerCallStore
	index   int
	used    []string
	// The replay VM waits for its Go invocation to return. Retain the control
	// outcome even if the VM's own deadline expired during the host operation.
	control error
}

// Include the outer tool call as two scripts can share the same saved model
// turn. A domain-separated tuple cannot alias a top-level provider call ID.
func codeKey(run string, modelStep int, outer string, index int) string {
	return store.InnerToolIdempotencyKey(run, modelStep, outer, index)
}

func (s *runStep) runCode(ctx context.Context, outer providers.ToolCall, defs []providers.ToolDefinition) error {
	journal := s.h.cfg.Durable
	if journal == nil || s.h.cfg.CodeMode == nil {
		return errors.New("durable script executor unavailable")
	}
	var req struct {
		Script string `json:"script"`
	}
	if err := builtins.ParseArgs(outer.Arguments, &req); err != nil {
		return s.toolError(ctx, outer, err)
	}
	replay := codeReplay{step: s, outer: outer, journal: journal}
	var memoryRevision *uint64
	capabilities := s.h.bindOrdinary(s.session, s.profile, defs)
	for name, tool := range capabilities {
		if !slices.Contains(s.c.Offered, name) {
			delete(capabilities, name)
			continue
		}
		tool.Invoke = func(callCtx context.Context, args json.RawMessage) (json.RawMessage, error) {
			if replay.control != nil {
				return nil, replay.control
			}
			replay.index++
			raw, err := replay.invoke(callCtx, name, args)
			if err == nil && (name == "search_memory" || name == "memory_search") {
				memoryRevision = oldestMemoryRevision(memoryRevision, raw)
			}
			// Takeover may visit a cached prefix. Replay its outcomes from the last
			// committed cursor, including recoverable errors a script caught.
			if err == nil || errors.Is(err, codemode.ErrTool) || (errors.Is(err, api.ErrInvalid) && !errors.Is(err, errCheckpointIO)) {
				if stop := replay.recordOutcome(providers.ToolCall{Name: name, Arguments: string(args)}, err != nil); stop != nil {
					err = stop
				}
			}
			if err != nil && !errors.Is(err, codemode.ErrTool) {
				replay.control = err
			}
			return raw, err
		}
		capabilities[name] = tool
	}
	seed := codeKey(s.run.ID, s.c.ModelStep, outer.ID, 0)
	result, vmErr := s.h.cfg.CodeMode.RunReplayable(ctx, req.Script, capabilities, seed, s.run.CreatedAt)
	if err := ctx.Err(); err != nil {
		return err
	}
	if replay.control != nil {
		if errors.Is(replay.control, ifc.ErrBlockedByIFCPolicy) {
			return s.toolError(ctx, outer, ifc.ErrBlockedByIFCPolicy)
		}
		var rejection *codeRejected
		if errors.As(replay.control, &rejection) {
			return s.finishTool(ctx, outer, rejection.result, activity{})
		}
		var wait *codeWait
		if errors.As(replay.control, &wait) {
			s.c.CodeJobIndex = replay.index
			if wait.offline {
				return s.waitRemoteRetry(ctx, wait.jobID)
			}
			return s.waitRemote(ctx, wait.jobID)
		}
		if errors.Is(replay.control, errToolRetryLimit) || errors.Is(replay.control, errCheckpointIO) || errors.Is(replay.control, store.ErrStaleLeaseFence) || errors.Is(replay.control, errInteractionWaiting) || errors.Is(replay.control, errSnapshotUnavailable) {
			return replay.control
		}
		if selfCorrectable(toolFault(replay.control)) {
			return s.toolError(ctx, outer, replay.control)
		}
		return replay.control
	}
	// A changed script/capability set must not silently return early while a
	// previously issued call is still present in the journal or awaiting retry.
	if err := journal.CheckInnerCallCount(ctx, s.run, s.c.ModelStep, outer.ID, replay.index); err != nil {
		return codeStoreError(err)
	}
	if s.c.Decision != nil {
		return errCodeDiverged
	}
	if vmErr != nil {
		return s.toolError(ctx, outer, vmErr)
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	if err := observeIFCOutput(ctx, outer.Name, raw); err != nil {
		return err
	}
	s.h.recordActivity(ctx, s.profile, outer, raw, replay.used, false)
	a := receipt(ctx, outer.ID)
	if a.ScriptMemory != nil {
		a.ScriptMemory = &store.ScriptMemory{Revision: memoryRevision}
	}
	output, err := s.inlineResult(ctx, outer.Name, raw)
	if err != nil {
		return err
	}
	return s.finishTool(ctx, outer, output, a)
}

func codeStoreError(err error) error {
	if errors.Is(err, api.ErrConflict) || errors.Is(err, api.ErrInvalid) {
		return errCodeDiverged
	}
	return fmt.Errorf("%w: %w", errCheckpointIO, err)
}

func (r *codeReplay) invoke(ctx context.Context, name string, args json.RawMessage) (json.RawMessage, error) {
	s := r.step
	key := codeKey(s.run.ID, s.c.ModelStep, r.outer.ID, r.index)
	call := providers.ToolCall{ID: key, Name: name, Arguments: string(args)}
	// The pre-mounted set constrains the VM. Refresh owner-scoped registry
	// access and schema validation before consulting even a completed memo.
	defs, err := s.h.available(ctx, s.session, s.profile)
	if err != nil {
		return nil, err
	}
	if err = s.h.authorize(ctx, s.session, s.profile, defs, call); err != nil {
		return nil, err
	}
	if err = s.h.checkExtensionTool(ctx, s.run.Owner, s.profile, name); err != nil {
		return nil, err
	}
	class, err := s.h.toolClass(ctx, s.run.Owner, s.profile, name)
	if err != nil {
		return nil, err
	}
	inner := store.InnerCall{ModelStep: s.c.ModelStep, OuterCallID: r.outer.ID, Index: r.index, Name: name, Arguments: args, SideEffectClass: string(class), IdempotencyKey: key}
	decisionHere := s.c.Decision != nil && s.c.UncertainInnerIndex != nil && *s.c.UncertainInnerIndex == r.index
	if decisionHere && s.c.InnerEffectClass != class {
		// The pending row belongs to the old classification. It may be
		// reconciled or rejected, never dispatched under a new class.
		inner.SideEffectClass = string(s.c.InnerEffectClass)
		if !s.matchesDecision(call) || s.c.UncertainInnerHash != store.InnerCallFingerprint(inner) {
			return nil, errCodeDiverged
		}
		if s.c.Decision.Decision != store.Reject {
			if s.c.EffectiveInnerIndex == r.index && s.c.EffectiveInnerArgs != "" {
				call.Arguments = s.c.EffectiveInnerArgs
			}
			return nil, r.pause(inner, call, defs, reconciliationRequired)
		}
		class = s.c.InnerEffectClass
	}
	cached, fresh, err := r.journal.BeginInnerCall(ctx, s.run, inner)
	if err != nil {
		return nil, codeStoreError(err)
	}
	if decisionHere && (!s.matchesDecision(call) || s.c.InnerEffectClass != class || s.c.UncertainInnerHash != store.InnerCallFingerprint(inner)) {
		return nil, errCodeDiverged
	}
	if cached.Output != nil {
		// The inner receipt can commit before the VM's next checkpoint.
		// Only clear a job belonging to this exact invocation.
		r.clearFinishedJob()
		// A rejection may already have been journaled when the VM was lost.
		if decisionHere {
			if s.c.Decision.Decision != store.Reject {
				return nil, errCodeDiverged
			}
			s.clearInteraction()
		}
		s.h.cfg.Logger.InfoContext(ctx, "replayed script tool receipt", "run_id", s.run.ID, "tool", name, "call_index", r.index)
		// URL exceptions can only come from the original search response,
		// never a truncated memo or a substituted human rejection receipt.
		if err := observeIFCOutput(ctx, name, nil); err != nil {
			return nil, err
		}
		if cached.IsError {
			return nil, codemode.ErrTool
		}
		if isBrowserCall(name) {
			var memo browserMemo
			if json.Unmarshal(cached.Output, &memo) != nil {
				return nil, errCodeDiverged
			}
			// Rejections retain the store's canonical rejection receipt.
			if memo.Output != nil {
				if s.collectAction(call, key, memo.Trace) != nil {
					return nil, errCodeDiverged
				}
				cached.Output = memo.Output
			}
		}
		r.used = append(r.used, name)
		return cached.Output, nil
	}
	if s.c.EffectiveInnerIndex == r.index && s.c.EffectiveInnerArgs != "" {
		call.Arguments = s.c.EffectiveInnerArgs
	}
	intercept, err := shadowTool(ctx, s.session, name)
	if err != nil {
		return nil, err
	}
	if intercept && !decisionHere {
		if err = s.h.authorize(ctx, s.session, s.profile, defs, call); err != nil {
			return nil, err
		}
		if err = chargeTool(ctx, key); err != nil {
			return nil, err
		}
		raw, err := s.h.shadowInvocation(ctx, s.session, s.profile, defs, call, class, key, &s.run)
		if err != nil {
			return nil, err
		}
		if err = r.journal.CompleteInnerCall(ctx, s.run, inner, raw, false); err != nil {
			if errors.Is(err, api.ErrInvalid) {
				return r.saveError(ctx, inner)
			}
			return nil, codeStoreError(err)
		}
		r.used = append(r.used, name)
		return raw, nil
	}
	if !intercept && class == api.ExternalMutation && !fresh && !(decisionHere && s.c.Decision.Decision == store.Reject) {
		complete := false
		if name == "generate_media" && s.h.cfg.Media != nil {
			_, complete, err = s.h.cfg.Media.Completed(ctx, s.session, call, key)
			if err != nil {
				return nil, err
			}
		}
		if !complete {
			return nil, r.pause(inner, call, defs, store.UncertainSideEffect)
		}
	}
	if decisionHere {
		if !store.SameToolArguments(s.c.Interaction.ProposedArgs, json.RawMessage(call.Arguments)) {
			return nil, errCodeDiverged
		}
		if s.c.Decision.Decision == store.ModifyAndApprove {
			call.Arguments = string(s.c.Decision.ModifiedArgs)
		}
	}
	// A replayed receipt is data, not a new effect. Only a live invocation
	// (including an approved retry) crosses the policy and quota boundaries.
	poll := s.remoteKind(name) && s.c.CodeJobIndex == r.index && s.c.JobID != ""
	if !poll && !(decisionHere && s.c.Decision.Decision == store.Reject) {
		if call.Arguments != string(args) {
			if err := s.h.authorize(ctx, s.session, s.profile, defs, call); err != nil {
				return nil, err
			}
		}
		reason, err := s.h.checkIFC(ctx, s.session, s.profile, defs, call)
		if err != nil {
			return nil, err
		}
		if reason != "" && !s.approvedIFC(call, reason) {
			if call.Arguments != string(args) {
				s.c.EffectiveInnerIndex, s.c.EffectiveInnerArgs = r.index, call.Arguments
			}
			telemetry.RecordIFCBlock(ctx, reason)
			return nil, r.pause(inner, call, defs, reason)
		}
	}
	if s.h.interactive && !decisionHere && s.c.EffectiveInnerIndex != r.index {
		if reason := s.h.approvalReason(name, class); reason != "" {
			return nil, r.pause(inner, call, defs, reason)
		}
	}
	if decisionHere {
		d := *s.c.Decision
		switch d.Decision {
		case store.Reject:
			raw := d.ToolResult()
			if err := r.journal.CompleteInnerCall(ctx, s.run, inner, raw, false); err != nil {
				if errors.Is(err, api.ErrInvalid) {
					return nil, &codeRejected{raw}
				}
				return nil, codeStoreError(err)
			}
			s.clearInteraction()
			r.clearFinishedJob()
			return raw, nil
		case store.Approve, store.ModifyAndApprove:
			chargeID := key
			if s.c.Interaction.RiskReason == store.UncertainSideEffect {
				chargeID += ":" + s.c.Interaction.InteractionID
			}
			if err := chargeTool(ctx, chargeID); err != nil {
				return nil, err
			}
			s.rememberArgumentEdit(ctx)
			s.c.EffectiveInnerIndex = r.index
			s.c.EffectiveInnerArgs = call.Arguments
			s.clearInteraction()
			if err := s.commit(ctx, store.RunStep{Status: store.RunRunning}, []RuntimeEvent{s.started(call)}); err != nil {
				return nil, err
			}
		default:
			return nil, errCodeDiverged
		}
	} else {
		if err := chargeTool(ctx, key); err != nil {
			return nil, err
		}
	}
	if fresh && !decisionHere {
		if err := s.h.cfg.Durable.AppendRunEvent(ctx, s.run, s.stream(s.started(call))); err != nil {
			return nil, codeStoreError(err)
		}
	}
	ctx = context.WithValue(ctx, approvedDispatchKey{}, dispatchAuthorization{call, class, s.run})
	ctx = api.WithToolIdempotencyKey(ctx, key)
	if s.remoteKind(name) && class != api.Idempotent {
		return nil, errCodeDiverged
	}
	var trace *browserflow.BrowserActionTrace
	if isBrowserCall(name) {
		ctx = harness.WithBrowserReporter(ctx, func(a browserflow.BrowserActionTrace) { trace = &a })
	}
	if !poll {
		defer s.h.afterTool(ctx, s.session, s.profile, call.Name)
	}
	// A journaled proposal awaiting its first approval has not run yet.
	// A lost reply followed by fresh IFC approval still belongs to the
	// earlier submission and retains its uncertainty.
	retry := (!fresh && !decisionHere) || (s.c.CodeJobIndex == r.index && s.c.RemoteFailures > 0)
	raw, err := r.dispatch(ctx, call, defs, key, retry)
	if err != nil {
		if errors.Is(err, errToolOutcomeUnknown) || errors.Is(err, errToolClassChanged) {
			return nil, r.pause(inner, call, defs, reconciliationRequired)
		}
		var wait *codeWait
		if errors.As(err, &wait) && wait.offline && s.lastRemoteFailure() && !s.proactive() {
			// Stop inside the replay so the interaction addresses the actual
			// nested command. Never offer a replay of the whole script.
			s.c.RemoteFailures = max(s.c.RemoteFailures, s.remoteFailureLimit())
			s.c.CodeJobIndex, s.c.JobID = r.index, wait.jobID
			return nil, r.pause(inner, call, defs, reconciliationRequired)
		}
		if errors.As(err, &wait) || errors.Is(err, store.ErrStaleLeaseFence) || errors.Is(err, errSnapshotUnavailable) || errors.Is(err, errCheckpointIO) {
			return nil, err
		}
		if class == api.ExternalMutation && uncertainDispatch(err) {
			return nil, r.pause(inner, call, defs, store.UncertainSideEffect)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if f := toolFault(err); f.Category() != fault.CognitiveRecoverable {
			if f.Category() == fault.TransientUpstream && class != api.ExternalMutation && s.c.RemoteFailures < 2 {
				if s.lastRemoteFailure() && class == api.ReadOnly {
					return nil, errToolRetryLimit
				}
				return nil, &codeWait{offline: true}
			}
			return nil, f
		}
		return r.saveError(ctx, inner)
	}
	if !json.Valid(raw) {
		if class == api.ExternalMutation {
			return nil, r.pause(inner, call, defs, store.UncertainSideEffect)
		}
		return nil, fault.New(fault.InternalInvariant, nil)
	}
	raw, err = s.h.inline(ctx, s.session, name, raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errCheckpointIO, err)
	}
	memo := raw
	if isBrowserCall(name) {
		if s.collectAction(call, key, trace) != nil {
			return nil, errCodeDiverged
		}
		memo, err = json.Marshal(browserMemo{Output: raw, Trace: trace})
		if err != nil {
			return nil, err
		}
	}
	if err = r.journal.CompleteInnerCall(ctx, s.run, inner, memo, false); err != nil {
		if errors.Is(err, api.ErrInvalid) {
			// The operation returned, but the aggregate receipt budget cannot
			// hold its payload. Persist the failure before exposing it to JS.
			return r.saveError(ctx, inner)
		}
		return nil, codeStoreError(err)
	}
	r.clearFinishedJob()
	r.used = append(r.used, name)
	return raw, nil
}

// Replaying a memoized result is not a second tool execution.
func (r *codeReplay) dispatch(ctx context.Context, call providers.ToolCall, defs []providers.ToolDefinition, key string, retry bool) (raw json.RawMessage, err error) {
	s := r.step
	if intercept, e := shadowTool(ctx, s.session, call.Name); e != nil {
		return nil, e
	} else if intercept {
		class, e := s.h.toolClass(ctx, s.session.Owner, s.profile, call.Name)
		if e != nil {
			return nil, e
		}
		return s.h.shadowInvocation(ctx, s.session, s.profile, defs, call, class, key, &s.run)
	}
	if telemetry.Enabled() {
		active, span := startTool(ctx, s.session, call)
		defer telemetry.TimeStage(ctx, s.session.AgentID, telemetry.StageTool)()
		ctx = active
		span.SetAttributes(telemetry.Step(s.c.ModelStep))
		defer func() {
			toolOutput(span, call.Name, raw)
			endExecution(span, err)
		}()
	}
	if s.remoteKind(call.Name) {
		raw, err = r.remote(ctx, call, key, retry)
		if err == nil {
			err = observeIFCOutput(ctx, call.Name, raw)
		}
		return raw, err
	}
	permit := ctx.Value(approvedDispatchKey{}).(dispatchAuthorization)
	finish, err := s.h.mutation(ctx, s.session, permit.class, key)
	if err != nil {
		return nil, err
	}
	defer finish()
	return s.h.invoke(ctx, s.session, harness.SessionEvent{}, s.profile, defs, call)
}

// A later inner call has its own retry budget. Never clear an outstanding job
// while replaying a different, earlier cached call.
func (r *codeReplay) clearFinishedJob() {
	c := &r.step.c
	if c.CodeJobIndex == r.index {
		c.CodeJobIndex, c.JobID, c.RemoteFailures = 0, "", 0
	}
}

func (r *codeReplay) saveError(ctx context.Context, inner store.InnerCall) (json.RawMessage, error) {
	// IsError carries the outcome. Use a one-byte valid JSON value so even
	// the last available byte in the journal can record a definitive result.
	if err := r.journal.CompleteInnerCall(ctx, r.step.run, inner, json.RawMessage("0"), true); err != nil {
		return nil, codeStoreError(err)
	}
	r.clearFinishedJob()
	return nil, codemode.ErrTool
}

func (r *codeReplay) pause(inner store.InnerCall, c providers.ToolCall, defs []providers.ToolDefinition, reason string) error {
	s := r.step
	index := inner.Index
	s.c.UncertainInnerIndex = &index
	s.c.UncertainInnerHash = store.InnerCallFingerprint(inner)
	s.c.UncertainInnerArgsHash = store.InnerArgumentsHash(inner.Arguments)
	s.c.InnerEffectClass = api.SideEffectClass(inner.SideEffectClass)
	s.definitions = defs
	return s.waitInteraction(c, reason)
}
func (r *codeReplay) remote(ctx context.Context, c providers.ToolCall, key string, retry bool) (json.RawMessage, error) {
	s := r.step
	jobID := ""
	if s.c.CodeJobIndex == r.index {
		jobID = s.c.JobID
	}
	job, err := s.remoteReceipt(ctx, c, jobAttempt{op: key, jobID: jobID, replay: retry})
	s.h.cfg.Logger.InfoContext(ctx, "script remote tool request", "run_id", s.run.ID, "call_sha256", toolCallDigest(c.ID),
		"tool", c.Name, "call_index", r.index, "poll", jobID != "", "received", err == nil)
	if err != nil {
		if errors.Is(err, errCheckpointIO) || errors.Is(err, errSnapshotUnavailable) || errors.Is(err, store.ErrStaleLeaseFence) {
			return nil, err
		}
		if toolFault(err).Category() == fault.TransientUpstream {
			return nil, &codeWait{jobID: jobID, offline: true}
		}
		return nil, err
	}
	switch job.Status {
	case hands.JobRunning:
		return nil, &codeWait{jobID: job.ID}
	case hands.JobInterrupted:
		return nil, errToolOutcomeUnknown
	case hands.JobCanceled:
		return nil, api.ErrRunCanceled
	case hands.JobSucceeded:
		if isBrowserCall(c.Name) && job.Trace != nil {
			harness.ReportBrowserAction(ctx, *job.Trace)
		}
		return s.remoteOutput(c, job)
	case hands.JobFailed:
		return nil, codemode.ErrTool
	default:
		return nil, errToolOutcomeUnknown
	}
}
