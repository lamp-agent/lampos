package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/builtins"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/codes"
)

func (s *runStep) tool(ctx context.Context, defs []providers.ToolDefinition) (toolErr error) {
	if s.c.NextCall < 0 || s.c.NextCall >= len(s.c.Calls) {
		return api.ErrInvalid
	}
	s.definitions = defs
	proposed := s.c.Calls[s.c.NextCall]
	c := s.effectiveCall(proposed)
	if s.proactive() && c.Name == suppressProactive {
		return s.toolError(ctx, c, api.ErrInvalid)
	}
	decision := s.c.Decision
	decided := decision != nil && s.c.UncertainInnerIndex == nil
	if decided {
		if !s.matchesDecision(proposed) {
			return errInvalidCheckpoint
		}
		if decision.Decision == store.Reject || decision.Decision == store.Respond {
			var result activity
			if s.c.UntrustedReply {
				result.UntrustedSource = harness.InteropSource
			}
			return s.finishTool(ctx, c, decision.ToolResult(), result)
		}
		if decision.Decision != store.Approve && decision.Decision != store.ModifyAndApprove {
			return errInvalidCheckpoint
		}
		if !store.SameToolArguments(s.c.Interaction.ProposedArgs, json.RawMessage(c.Arguments)) {
			return errInvalidCheckpoint
		}
		if decision.Decision == store.ModifyAndApprove {
			c.Arguments = string(decision.ModifiedArgs)
		}
	}
	pending := s.c.ToolIntent != nil || s.c.IntentEpoch != 0
	intercept, err := shadowTool(ctx, s.session, c.Name)
	if err != nil {
		return err
	}
	if pending && (s.c.ToolIntent.Route == shadowRoute) != intercept {
		return errInvalidCheckpoint
	}
	if pending && !decided && !intercept {
		// Resolve an outstanding effect before reporting a grant/schema change.
		// Its prior execution can remain uncertain even after access is revoked.
		if err := s.prepareTool(ctx, proposed); err != nil {
			return err
		}
	}
	barrier, err := s.h.chain().SkillBarrier(ctx, s.c.Calls)
	if err != nil {
		return err
	}
	deferCall := c.Name != "load_skills" && barrier
	if deferCall {
		return s.finishTool(ctx, c, json.RawMessage(deferredForGuidance), activity{})
	}
	if !slices.Contains(s.c.Offered, c.Name) {
		return s.toolError(ctx, c, api.ErrForbidden)
	}
	if err := s.h.authorize(ctx, s.session, s.profile, defs, c); err != nil {
		if errors.Is(err, fault.ErrMaintenance) {
			return err
		}
		if pending {
			// A grant may be revoked while the accepted job is still running.
			// Preserve the outstanding receipt without polling across that boundary.
			return errToolOutcomeUnknown
		}
		return s.toolError(ctx, c, err)
	}
	if !pending && decided && decision.Decision == store.ModifyAndApprove {
		// Resolve the dispatch class and job route from the approved edit.
		s.c.EffectiveArgs = c.Arguments
	}
	if intercept {
		key := api.ToolIdempotencyKey(s.run.ID, s.c.ModelStep, c.ID)
		class, err := s.h.toolClass(ctx, s.session.Owner, s.profile, c.Name)
		if err != nil {
			return err
		}
		if !pending {
			if err := chargeTool(ctx, key); err != nil {
				return err
			}
			s.c.ToolIntent = &dispatchIntent{Class: class, Route: shadowRoute, Key: key, RequestHash: toolFingerprint(proposed)}
			s.c.IntentEpoch = s.run.LeaseEpoch
			if err := s.commit(ctx, store.RunStep{Status: store.RunRunning}, []RuntimeEvent{s.started(c)}); err != nil {
				return err
			}
		} else if s.c.ToolIntent.Class != class {
			return errInvalidCheckpoint
		}
		raw, err := s.h.shadowInvocation(ctx, s.session, s.profile, defs, c, class, key, &s.run)
		if err != nil {
			return s.toolError(ctx, c, err)
		}
		return s.finishTool(ctx, c, raw, activity{})
	}
	// Polling a previously accepted job and consuming a resolved barrier do
	// not submit work. Every new dispatch (including retries and edits) does.
	poll := s.c.JobID != "" && (s.remoteKind(c.Name) || videoCall(c))
	if !poll && !(c.Name == "spawn_swarm" && len(s.c.SwarmResult) != 0) {
		// The registered analyst receives an uploaded artifact on stdin.
		// Freeze its untrusted provenance before intent review or dispatch.
		if s.session.AgentID == analystSpecialist && c.Name == "run_skill_script" {
			if err := observeIFCOutput(ctx, "read_artifact", nil); err != nil {
				return err
			}
		}
		reason, err := s.h.checkIFC(ctx, s.session, s.profile, defs, c)
		if errors.Is(err, ifc.ErrBlockedByIFCPolicy) {
			return s.toolError(ctx, c, ifc.ErrBlockedByIFCPolicy)
		}
		if err != nil {
			return err
		}
		if reason != "" && !s.approvedIFC(c, reason) {
			// Keep the original model call for the write-ahead fingerprint.
			// A second prompt must show and later dispatch the edited values.
			s.c.EffectiveArgs = c.Arguments
			class, err := s.dispatchClass(ctx, c)
			if err != nil {
				return err
			}
			s.c.DecisionClass = class
			telemetry.RecordIFCBlock(ctx, reason)
			return s.waitInteraction(c, reason)
		}
	}
	if !pending || decided {
		if c.Name == "ask_user" {
			if err := chargeTool(ctx, api.ToolIdempotencyKey(s.run.ID, s.c.ModelStep, c.ID)); err != nil {
				return err
			}
		} else if err := s.prepareTool(ctx, proposed); err != nil {
			if errors.Is(err, api.ErrInvalid) || errors.Is(err, api.ErrForbidden) {
				return s.toolError(ctx, c, err)
			}
			return err
		}
	}
	if telemetry.Enabled() {
		ctx, s.toolSpan = startTool(ctx, s.session, c)
		defer telemetry.TimeStage(ctx, s.session.AgentID, telemetry.StageTool)()
		s.toolSpan.SetAttributes(telemetry.Step(s.c.ModelStep))
		defer func() { endExecution(s.toolSpan, toolErr) }()
	}
	if c.Name == "ask_user" {
		return s.ask(ctx, c)
	}
	intent := s.c.ToolIntent
	if intent.Route != jobRoute && intent.Class != api.ReadOnly && s.h.mutations != nil {
		finish, err := s.h.mutation(ctx, s.session, intent.Class, intent.Key)
		if err != nil {
			return err
		}
		ctx, finish = bindStepMutation(ctx, finish)
		defer finish()
	}
	if !poll {
		defer s.h.afterTool(ctx, s.session, s.profile, c.Name)
	}
	ctx = api.WithToolIdempotencyKey(ctx, intent.Key)
	ctx = context.WithValue(ctx, approvedDispatchKey{}, dispatchAuthorization{c, intent.Class, s.run})
	if builtins.IsCanvasTool(c.Name) {
		return s.executeCanvasTool(ctx, c)
	}
	if builtins.IsWakeupTool(c.Name) {
		return s.handleWakeup(ctx, c)
	}
	if videoCall(c) {
		return s.videoJob(ctx, c)
	}
	if c.Name == "plan_write" || c.Name == "plan_update" {
		return s.updatePlan(ctx, c)
	}
	switch intent.Route {
	case jobRoute:
		return s.remote(ctx, c)
	case codeRoute:
		return s.runCode(ctx, c, defs)
	}
	originID := s.c.OriginEventID
	if originID == "" {
		originID = dispatchID("run-event", s.run.ID, "1", "0")
	}
	if c.Name == "spawn_swarm" {
		return s.spawnSwarm(ctx, c, originID)
	}
	origin := harness.SessionEvent{ID: originID, Seq: s.c.OriginSeq, Owner: s.run.Owner, DotID: s.session.DotID, SessionID: s.session.ID}
	ctx = s.trackPlanWrites(ctx)
	var used []string
	callCtx := context.WithValue(ctx, notesKey{}, &used)
	var action *browserflow.BrowserActionTrace
	if isBrowserCall(c.Name) {
		callCtx = harness.WithBrowserReporter(callCtx, func(a browserflow.BrowserActionTrace) { action = &a })
	}
	raw, err := s.h.invoke(callCtx, s.session, origin, s.profile, defs, c)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, errToolClassChanged) {
			return s.parkTool(c, false)
		}
		if errors.Is(err, store.ErrStaleLeaseFence) || errors.Is(err, errCheckpointIO) {
			return err
		}
		if intent.Class == api.ExternalMutation && uncertainDispatch(err) {
			// A transport failure can arrive after a remote operation took
			// effect. Returning an ordinary tool error would invite a retry.
			return s.parkTool(c, true)
		}
		return s.toolError(ctx, c, err)
	}
	if !json.Valid(raw) {
		if intent.Class == api.ExternalMutation {
			return s.parkTool(c, true)
		}
		return fault.New(fault.InternalInvariant, nil)
	}
	if isBrowserCall(c.Name) && s.collectAction(c, intent.Key, action) != nil {
		return s.parkTool(c, false)
	}
	s.h.recordActivity(ctx, s.profile, c, raw, used, true)
	out, err := s.inlineResult(ctx, c.Name, raw)
	if err != nil {
		return err
	}
	if c.Name == "expose_port" || c.Name == "edge_expose_port" {
		var ready RuntimeEvent
		if c.Name == "edge_expose_port" {
			ready, err = edgePreviewEvent(s.session, s.profile, s.in.EdgeWorkspace, c.ID, raw)
		} else {
			ready, err = previewEvent(s.session, s.profile, c.ID, raw)
		}
		if err != nil {
			return s.toolError(ctx, c, err)
		}
		return s.finishTool(ctx, c, out, receipt(ctx, c.ID), ready)
	}
	return s.finishTool(ctx, c, out, receipt(ctx, c.ID))
}
func (s *runStep) toolError(ctx context.Context, c providers.ToolCall, err error) error {
	if s.toolSpan != nil {
		s.toolSpan.SetStatus(codes.Error, "tool_error")
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	f := toolFault(err)
	auditToolBlock(ctx, f)
	if !selfCorrectable(f) {
		if f.Category() == fault.TransientUpstream && s.c.RemoteFailures < 2 && s.c.ToolIntent != nil && s.c.ToolIntent.Class != api.ExternalMutation {
			return s.waitRemoteRetry(ctx, s.c.JobID)
		}
		return f
	}
	s.toolFailed = true
	return s.finishTool(ctx, c, toolFeedback(ctx, f), activity{})
}

func (s *runStep) finishTool(ctx context.Context, c providers.ToolCall, output json.RawMessage, a activity, extra ...RuntimeEvent) error {
	return s.finishToolStep(ctx, c, output, a, store.RunStep{Status: store.RunRunning}, extra...)
}

func (s *runStep) finishToolStep(ctx context.Context, c providers.ToolCall, output json.RawMessage, a activity, delta store.RunStep, extra ...RuntimeEvent) error {
	if s.toolSpan != nil {
		toolOutput(s.toolSpan, c.Name, output)
	}
	if s.c.WorkspaceBefore != "" {
		cp, err := s.captureWorkspace(ctx, "after", s.c.WorkspaceBefore)
		if err != nil {
			return err
		}
		delta.WorkspaceCheckpoint = cp
		s.c.WorkspaceBefore = ""
	}
	if a.UntrustedSource == "" {
		a.UntrustedSource = ifcToolSource(ctx, c.Name)
	}
	if a.UntrustedSource != "" || ifc.Snapshot(ctx).IsTainted || s.run.Origin != store.OriginUserTurn || s.delegatedInput() || s.inputSource() != "" {
		a.VerifiedTool = ""
	}
	e, err := runToolEventWithOutput(providers.Message{Role: api.Tool, ToolCallID: c.ID, Parts: []providers.Part{{Text: string(output)}}}, a, s.batchID(), s.planOutput(ctx, output))
	if err != nil {
		return err
	}
	status := RuntimeEvent{Type: "tool.result", Step: s.c.ModelStep, CallID: c.ID, ToolName: c.Name, Result: output}
	status.OutputArtifact = s.outputArtifact
	if a.PrivateMemoryResult {
		status.Result, status.OutputArtifact = privateMemoryResult(), ""
	}
	s.clearInteraction()
	s.c.EffectiveArgs = ""
	s.c.EffectiveInnerArgs = ""
	s.c.EffectiveInnerIndex = 0
	s.c.NextCall++
	s.c.JobID = ""
	s.c.IntentEpoch = 0
	s.c.ToolIntent = nil
	s.c.UncertainInnerIndex = nil
	s.c.UncertainInnerHash = ""
	s.c.UncertainInnerArgsHash = ""
	// Inner tool receipts already advanced the run's streak in execution order.
	// Synthetic skill barriers do not describe a dispatched tool.
	if s.c.InnerFailureCursor == 0 && string(output) != deferredForGuidance && s.c.ToolFailures.Record(c.Name, c.Arguments, s.toolFailed) {
		e := faultEnvelope(ctx, toolFault(errToolRetryLimit))
		delta.Status, delta.LastError = store.RunFailed, "tool_retry_limit"
		extra = append(extra, RuntimeEvent{Type: "turn.failed", Code: "tool_retry_limit", Fault: &e, Step: s.c.ModelStep})
	}
	s.c.InnerFailureCursor = 0
	s.c.CodeJobIndex = 0
	s.c.RemoteFailures = 0
	if s.c.NextCall == len(s.c.Calls) {
		s.c.Calls = nil
		s.c.Offered = nil
		s.c.ExtensionDigest = ""
		s.c.NextCall = 0
		s.c.ModelStep++
	}
	delta.Events = []harness.SessionEvent{e}
	s.browser.attach(&delta, s.profile.AgentVersion)
	// A crash immediately after commit can no longer recover this key.
	// Remote job fences have a separate lifetime tied to terminal receipts.
	finishStepMutation(ctx)
	err = s.commit(ctx, delta, append([]RuntimeEvent{status}, extra...))
	if err == nil && s.browser.receipt != nil {
		s.browser.workflow.metric(ctx, *s.browser.receipt)
	}
	return err
}
