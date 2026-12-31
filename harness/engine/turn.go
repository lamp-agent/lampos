package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/compaction"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

var ErrStepLimit = errors.New("maximum model steps reached")
var ErrContextLimit = errors.New("current turn exceeds context budget")
var ErrOutputLimit = errors.New("model stopped at its output token limit")
var ErrContentFiltered = errors.New("model stopped because of content filtering")

func (d TurnDriver) RunTurn(ctx context.Context, req TurnRequest) error {
	h := d.Harness
	if req.Overrides.TargetEdgeDeviceID != "" || req.Overrides.TargetMountID != "" {
		return fmt.Errorf("%w: edge workspace requires a durable turn", api.ErrForbidden)
	}
	if h == nil || (strings.TrimSpace(req.Text) == "" && len(req.Images) == 0) {
		return fmt.Errorf("%w: empty turn", api.ErrInvalid)
	}
	if err := req.Owner.Validate(); err != nil {
		return err
	}
	scope, err := traffic.ForRequest(ctx, req.Owner.TenantID, req.Owner.UserID)
	if err != nil {
		return err
	}
	if scope.Class == traffic.DrillShadow {
		ctx, err = traffic.WithContext(ctx, scope)
		if err != nil {
			return err
		}
	}
	if req.SessionID == "" {
		return fmt.Errorf("%w: missing session ID", api.ErrInvalid)
	}
	var completedStep int
	err = h.cfg.Admission.WithSessionWrite(ctx, req.Owner, req.SessionID, func(owned context.Context) error {
		return h.runTurnLocked(owned, req, &completedStep)
	})
	if err != nil {
		return err
	}
	// The coordinator may report loss of ownership after the callback exits.
	// Never publish terminal success until it has confirmed the outcome.
	if req.Emit != nil {
		return req.Emit(RuntimeEvent{Type: "turn.completed", SessionID: req.SessionID, Step: completedStep})
	}
	return ctx.Err()
}

func (h *DynamicHarness) runTurnLocked(ctx context.Context, req TurnRequest, completedStep *int) (turnErr error) {
	defer fault.Recover(ctx, faultTraceID(ctx), telemetry.ReportPanic, &turnErr)
	s, err := h.cfg.Store.Get(ctx, req.Owner, req.SessionID)
	if err != nil {
		return err
	}
	if s.Owner != req.Owner || s.ID != req.SessionID || s.AppID != "" {
		return api.ErrForbidden
	}
	p, _, err := h.sessionProfile(ctx, s, req.Overrides)
	if err != nil {
		return err
	}
	if err := defcon.CheckWrite(); err != nil {
		return err
	}
	s.AgentVersion = p.AgentVersion
	if req.delegated && p.DelegationContract != nil {
		if err := h.validateDelegationInput(p, json.RawMessage(req.Text)); err != nil {
			return err
		}
	}
	runID := uuid()
	if req.delegated {
		runID = dispatchID("delegated-run", s.ID)
	}
	ctx = telemetry.WithCorrelation(ctx, telemetry.Correlation{RunID: runID})
	ctx = agentContext(ctx, s, p, runID, 1)
	if harness.ToolRunID(ctx) == "" {
		ctx = harness.WithToolRunID(ctx, runID)
	}
	defer func() {
		status := "COMPLETED"
		if turnErr != nil {
			status = "FAILED"
		}
		h.complete(ctx, s, p, status, *completedStep)
	}()
	if h.prefetch != nil {
		var stop context.CancelFunc
		ctx, stop = context.WithCancel(ctx)
		defer stop()
	}
	var stepSpan trace.Span
	if telemetry.Enabled() {
		active, span := startAgent(ctx)
		ctx = active
		span.SetAttributes(telemetry.Run(runID), attribute.Int("lamp.input_bytes", len(req.Text)))
		telemetry.Content(span, "lamp.input", req.Text)
		defer func() {
			if stepSpan != nil {
				telemetry.End(stepSpan, turnErr)
			}
			telemetry.End(span, turnErr)
		}()
	}
	ctx, err = startIFC(ctx, p, ifc.State{}, 1, nil)
	if err != nil {
		return err
	}
	if err := seedTurnOwner(ctx, s, req); err != nil {
		return err
	}
	ctx, err = h.quotaContext(ctx, s, p, store.Run{ID: runID, CreatedAt: time.Now()}, nil)
	if err != nil {
		return err
	}
	var model providers.ChatProvider
	if !p.routingEnabled {
		model, err = h.cfg.Chat(ctx, p.ModelRole)
		if err != nil {
			return err
		}
		if model == nil {
			return fmt.Errorf("%w: missing chat provider", api.ErrInvalid)
		}
	}
	if h.cfg.Compact != nil {
		// Durable summaries use the session's default budget. Overrides only
		// change the model input assembled from canonical events below.
		base, err := h.ResolveExecutionSpec(ctx, s, RunOverrides{SkillNames: []string{}})
		if err != nil {
			return err
		}
		if err = h.cfg.Compact(ctx, s, base); err != nil {
			return err
		}
		s, err = h.cfg.Store.Get(ctx, req.Owner, s.ID)
		if err != nil {
			return err
		}
	}
	window, err := h.recallWindow(ctx, req.Owner, s.ID, s.AgentID)
	if err != nil {
		return err
	}
	if window.Head != s.LastSeq || window.LineageRevision != s.LineageRevision {
		return fmt.Errorf("%w: recalled head changed", api.ErrConflict)
	}
	messages, err := h.history(ctx, s, window)
	if err != nil {
		return err
	}
	event := harness.SessionEvent{Role: api.User, Modality: api.Text, Text: req.Text, Media: req.Images}
	state, err := h.restore(ctx, s, window)
	if err != nil {
		return err
	}
	state.nextTurn()
	event.Tool, err = json.Marshal(checkpoint{State: state, UntrustedSource: turnSource(ctx, req), Delegated: req.delegated})
	if err != nil {
		return err
	}
	if len(req.Images) > 0 {
		event.Modality = api.Image
	}
	userMessage, err := h.content(ctx, req.Owner, event)
	if err != nil {
		return err
	}
	userMessage.UntrustedSource = turnSource(ctx, req)
	if req.delegated {
		userMessage.TrustLevel = api.TrustedSystem
	}
	messages = append(messages, userMessage)
	stepCtx, defs, err := h.plan(ctx, s, p, state, false)
	if err != nil {
		return err
	}
	replayGen, replayAllowed := h.replayMemoryGeneration(ctx, s)
	input, err := h.prepareModelInput(ctx, s, messages, state, p, defs, &stepCtx, nil)
	if err != nil {
		return err
	}
	origin, err := h.append(ctx, &s, event)
	if err != nil {
		return err
	}
	emit := func(e RuntimeEvent) error {
		e.SessionID = s.ID
		if req.Emit != nil {
			return req.Emit(e)
		}
		return ctx.Err()
	}
	if err := emit(RuntimeEvent{Type: "turn.started"}); err != nil {
		return err
	}
	var streak boundary.ToolFailureStreak
	if p.routingEnabled {
		streak.TrackConsecutive()
	}
	var route providers.RoutingDecision
	for step := 1; step <= p.MaxSteps; step++ {
		ctx = telemetry.WithCorrelation(ctx, telemetry.Correlation{StepNo: step})
		ifc.SetStep(ctx, step)
		if err := ctx.Err(); err != nil {
			return err
		}
		if step > 1 {
			generation, ok := h.replayMemoryGeneration(ctx, s)
			if !ok || !replayAllowed || replayGen != generation {
				for i := range messages {
					messages[i].Continuation = nil
				}
			}
			replayGen, replayAllowed = generation, ok
			stepCtx, defs, err = h.plan(ctx, s, p, state, false)
			if err != nil {
				return err
			}
			input, err = h.prepareModelInput(context.WithValue(ctx, modelStepKey{}, step), s, messages, state, p, defs, &stepCtx, nil)
			if err != nil {
				return err
			}
		}
		modelCtx := ctx
		if telemetry.Enabled() {
			stepCtx, stepSpan = telemetry.Start(stepCtx, "lamp.agent.step", telemetry.Step(step), telemetry.Run(runID))
			agentAttributes(stepSpan, s)
			modelCtx = trace.ContextWithSpan(ctx, stepSpan)
		}
		stepCtx = context.WithValue(stepCtx, modelStepKey{}, step)
		modelCtx = modelContext(modelCtx, state, p, window)
		chatReq := providers.ChatRequest{Model: p.Model, Messages: input, Tools: defs}
		if p.routingEnabled {
			modelCtx, err = routeContext(modelCtx, s)
			if err != nil {
				return err
			}
			route, err = h.selectModelRoute(modelCtx, p, chatReq, route, streak)
			if err != nil {
				return err
			}
			modelCtx, model, err = h.routedModel(modelCtx, route)
			if err != nil {
				return err
			}
		}
		reply, usage, err := h.streamWithPrefetch(modelCtx, stepCtx, s, p, model, chatReq, step, emit)
		if err != nil {
			return err
		}
		if err := h.afterModel(stepCtx, s, p, len(reply.ToolCalls)); err != nil {
			return err
		}
		if err := h.checkAgentRevision(ctx, s, p); err != nil {
			return err
		}
		calls := reply.ToolCalls
		if len(calls) == 0 {
			_, err = h.append(ctx, &s, harness.SessionEvent{
				Role: api.Assistant, Modality: api.Text, Text: reply.Parts[0].Text, Tool: evalReceipt(ctx, p.evalConfig(s), origin.Seq, false, ""),
				InputTokens: uint64(usage.InputTokens), OutputTokens: uint64(usage.OutputTokens), CachedPromptTokens: uint64(usage.CachedPromptTokens),
			})
			if err != nil {
				return err
			}
			if !h.compactCommitted(ctx, s) {
				if emitErr := emit(RuntimeEvent{Type: "compaction.pending", Step: step}); emitErr != nil {
					return emitErr
				}
			}
			*completedStep = step
			return nil
		}
		msg, err := toolEvent(reply)
		if err != nil {
			return err
		}
		msg.InputTokens = uint64(usage.InputTokens)
		msg.OutputTokens = uint64(usage.OutputTokens)
		msg.CachedPromptTokens = uint64(usage.CachedPromptTokens)
		if _, err = h.append(ctx, &s, msg); err != nil {
			return err
		}
		messages = append(messages, reply)
		for _, c := range calls {
			if err = emit(RuntimeEvent{Type: "tool.call", Step: step, CallID: c.ID, ToolName: c.Name}); err != nil {
				return err
			}
		}
		results, err := h.executeBatch(stepCtx, s, origin, p, defs, calls, &streak)
		if err != nil {
			return err
		}
		for i, r := range results {
			call := calls[i]
			response := providers.Message{Role: api.Tool, ToolCallID: call.ID, Parts: []providers.Part{{Text: string(r)}}}
			a := receipt(stepCtx, call.ID)
			a.UntrustedSource = ifcToolSource(stepCtx, call.Name)
			if a.UntrustedSource != "" || ifc.Snapshot(stepCtx).IsTainted || req.delegated || turnSource(stepCtx, req) != "" || s.AppID != "" {
				a.VerifiedTool = ""
			}
			response.UntrustedSource = a.UntrustedSource
			msg, err = toolResultEvent(response, a)
			if err != nil {
				return err
			}
			saved, err := h.append(ctx, &s, msg)
			if err != nil {
				return err
			}
			a.sourceSeq = saved.Seq
			state.apply(call.ID, a, h.cfg.LeaseTTLTurns)
			messages = append(messages, response)
			if a.PrivateMemoryResult {
				countEvaluationSearch(ctx, a, r)
				r = privateMemoryResult()
			}
			if err = emit(RuntimeEvent{Type: "tool.result", Step: step, CallID: call.ID, ToolName: call.Name, Result: r}); err != nil {
				return err
			}
		}
		if stepSpan != nil {
			telemetry.End(stepSpan, nil)
			stepSpan = nil
		}
	}
	return ErrStepLimit
}

// streamModelStep is the single provider protocol boundary for both turn drivers.
func streamModelStep(ctx context.Context, model providers.ChatProvider, req providers.ChatRequest, step int, emit func(RuntimeEvent) error, hint func(providers.ToolCall)) (providers.Message, providers.Usage, error) {
	var text strings.Builder
	var calls []providers.ToolCall
	var continuation *providers.Continuation
	var finish string
	var usage providers.Usage
	err := MeteredCompactor(model).Stream(ctx, req, func(delta providers.ChatDelta) error {
		if delta.FinishReason != "" {
			finish = delta.FinishReason
		}
		if len(delta.ToolCalls) > 0 {
			calls = append([]providers.ToolCall(nil), delta.ToolCalls...)
			continuation = delta.Continuation
		}
		if delta.Usage != nil {
			next := *delta.Usage
			if err := next.ValidateAfter(usage); err != nil {
				return err
			}
			usage = next
			if err := emit(RuntimeEvent{Type: "model.usage", Step: step, Usage: delta.Usage}); err != nil {
				return err
			}
		}
		if hint != nil && len(delta.ReadyTools) > 0 && (delta.FinishReason == "" || delta.FinishReason == "tool_calls") {
			// Inspect the entire frame first. A later load_skills entry
			// defers every sibling, even one listed before it in this frame.
			if i := slices.IndexFunc(delta.ReadyTools, func(t providers.ToolDelta) bool { return t.Name == "load_skills" }); i >= 0 {
				hint(delta.ReadyTools[i].ToolCall)
				hint = nil
			} else if i := slices.IndexFunc(delta.ToolCalls, func(c providers.ToolCall) bool { return c.Name == "load_skills" }); i >= 0 {
				hint(delta.ToolCalls[i])
				hint = nil
			} else {
				for _, ready := range delta.ReadyTools {
					hint(ready.ToolCall)
				}
			}
		}
		if delta.PublicSummary != "" {
			if err := emit(RuntimeEvent{Type: "assistant.thinking.delta", Step: step, Text: delta.PublicSummary}); err != nil {
				return err
			}
		}
		if delta.Text != "" {
			text.WriteString(delta.Text)
			return emit(RuntimeEvent{Type: "text.delta", Step: step, Text: delta.Text})
		}
		return ctx.Err()
	})
	if err != nil {
		return providers.Message{}, usage, fmt.Errorf("stream model step %d: %w", step, err)
	}
	switch finish {
	case "length":
		return providers.Message{}, usage, fmt.Errorf("model step %d: %w", step, ErrOutputLimit)
	case "content_filter":
		return providers.Message{}, usage, fmt.Errorf("model step %d: %w", step, ErrContentFiltered)
	}
	reply := providers.Message{Role: api.Assistant, ToolCalls: calls}
	if text.Len() > 0 {
		reply.Parts = []providers.Part{{Text: text.String()}}
	}
	if len(calls) == 0 {
		if finish == "tool_calls" || text.Len() == 0 {
			return providers.Message{}, usage, errors.New("incomplete assistant turn")
		}
	} else {
		if finish != "tool_calls" && finish != "stop" {
			return providers.Message{}, usage, fmt.Errorf("incomplete model tool batch: %q", finish)
		}
		if err := validateCalls(calls); err != nil {
			return providers.Message{}, usage, err
		}
		reply.Continuation = continuation
	}
	return reply, usage, nil
}

func (h *DynamicHarness) compactCommitted(ctx context.Context, s harness.Session) bool {
	if h.cfg.Compact == nil {
		return true
	}
	base, err := h.ResolveExecutionSpec(ctx, s, RunOverrides{SkillNames: []string{}})
	if err == nil {
		err = h.cfg.Compact(ctx, s, base)
	}
	if err != nil {
		// The new event already committed. Retry maintenance on the next
		// turn rather than reporting that the model response failed.
		h.cfg.Logger.WarnContext(ctx, "post-turn compaction pending", "session_id", s.ID, "error_kind", fmt.Sprintf("%T", err))
		return false
	}
	return true
}

func toolEvent(msg providers.Message) (harness.SessionEvent, error) {
	return runToolEvent(msg, activity{}, "")
}

func (h *DynamicHarness) content(ctx context.Context, owner api.Scope, e harness.SessionEvent) (providers.Message, error) {
	m := providers.Message{Role: e.Role, ContinuesTurn: e.Subtype == "STEER"}
	if e.Text != "" {
		m.Parts = append(m.Parts, providers.Part{Text: e.Text})
	}
	if e.Modality == api.Image {
		for _, attachment := range e.Media {
			if h.cfg.MediaURL == nil || !strings.HasPrefix(attachment.MIME, "image/") {
				return m, fmt.Errorf("%w: image resolver required", api.ErrInvalid)
			}
			url, err := h.cfg.MediaURL(ctx, owner, attachment)
			if err != nil {
				return m, err
			}
			if url == "" {
				return m, fmt.Errorf("%w: empty media URL", api.ErrInvalid)
			}
			m.Parts = append(m.Parts, providers.Part{ImageURL: url})
		}
	}
	return m, nil
}

func (h *DynamicHarness) history(ctx context.Context, session harness.Session, w harness.Window) ([]providers.Message, error) {
	return h.historyWithContinuations(ctx, session, w, nil)
}

func (h *DynamicHarness) historyWithContinuations(ctx context.Context, session harness.Session, w harness.Window, continuations map[string]*providers.Continuation) ([]providers.Message, error) {
	w.Events = h.refreshScriptMemory(ctx, session, w.Events)
	var out []providers.Message
	var tags = make(map[int]string)
	if w.Summary != nil {
		summary := providers.Message{Role: api.System, CacheBreakpoint: true, UntrustedSource: w.Summary.DataSource(session), Parts: []providers.Part{{Text: w.Summary.Text}}}
		if summary.UntrustedSource != "" {
			// A model-generated record of external data is never a system
			// instruction. Preserve the summary slot without starting a turn.
			summary.Role, summary.ContinuesTurn = api.User, true
		}
		out = append(out, summary)
	}
	for _, e := range w.Events {
		if e.Modality == api.ToolUse {
			var payload eventPayload
			if err := json.Unmarshal(e.Tool, &payload); err != nil {
				return nil, fmt.Errorf("tool event %s: %w", e.ID, err)
			}
			msg := payload.Message
			if msg.Role == api.Assistant && len(msg.ToolCalls) > 0 && e.SourceSessionID == "" {
				// Call IDs can be reused. Only this run's committed batch is eligible.
				msg.Continuation = continuations[payload.BatchID]
			}
			msg.UntrustedSource = payload.Activity.UntrustedSource
			trackMemoryTool(ctx, e, payload, &msg)
			// Sessions created before artifact storage may contain large inline
			// responses. The store derives a stable URI from the scope and bytes.
			if msg.Role == api.Tool {
				for i := range msg.Parts {
					if len(msg.Parts[i].Text) <= h.cfg.MaxInlineToolBytes {
						continue
					}
					value, err := h.inline(ctx, session, "historical_tool", json.RawMessage(msg.Parts[i].Text))
					if err != nil {
						return nil, err
					}
					msg.Parts[i].Text = string(value)
				}
			}
			if msg.Role == api.Assistant || msg.Role == api.Tool {
				if payload.BatchID != "" {
					tags[len(out)] = payload.BatchID
				}
				out = append(out, msg)
			}
			continue
		}
		m, err := h.content(ctx, session.Owner, e)
		if err != nil {
			return nil, err
		}
		m.UntrustedSource, m.TrustLevel = e.Provenance(session)
		if session.Topology == "GROUP" && e.Participant != nil && (m.Role == api.User || m.Role == api.Assistant) {
			// The message body is a JSON string value. Embedded newlines, quotes,
			// or an entire second claimed speaker record remain part of that value.
			header, err := json.Marshal(struct {
				Speaker   *api.Participant `json:"speaker"`
				MessageID string           `json:"message_id"`
				Body      string           `json:"body"`
			}{e.Participant, e.ExternalMessageID, e.Text})
			if err != nil {
				return nil, err
			}
			if e.Text == "" {
				m.Parts = append([]providers.Part{{Text: string(header)}}, m.Parts...)
			} else {
				m.Parts[0].Text = string(header)
			}
		}
		if len(m.Parts) > 0 {
			out = append(out, m)
		}
	}
	return completeHistory(joinRunTools(out, tags)), nil
}

// A disconnected previous run can leave a durable assistant tool-call batch
// without all results. Exclude that batch from replay while retaining its
// original evidence in the append-only event log.
func completeHistory(in []providers.Message) []providers.Message {
	out := make([]providers.Message, 0, len(in))
	for i := 0; i < len(in); {
		m := in[i]
		i++
		if m.Role == api.Tool {
			continue
		}
		if m.Role != api.Assistant || len(m.ToolCalls) == 0 {
			out = append(out, m)
			continue
		}
		end := i
		for end < len(in) && in[end].Role == api.Tool {
			end++
		}
		valid := end-i == len(m.ToolCalls)
		if valid {
			for k, c := range m.ToolCalls {
				if c.ID != in[i+k].ToolCallID {
					valid = false
					break
				}
			}
		}
		if valid {
			out = append(out, m)
			out = append(out, in[i:end]...)
		}
		i = end
	}
	return out
}

func project(messages []providers.Message, p HarnessProfile, defs []providers.ToolDefinition) ([]providers.Message, error) {
	return projectWithCompaction(context.Background(), messages, p, defs, nil)
}

func projectWithCompaction(ctx context.Context, messages []providers.Message, p HarnessProfile, defs []providers.ToolDefinition, offload compaction.Offloader) ([]providers.Message, error) {
	var prefix []providers.Message
	var opening []providers.Message
	var turns [][]providers.Message
	for _, m := range messages {
		if m.StartsUserTurn() {
			turns = append(turns, nil)
		}
		if len(turns) == 0 {
			if len(opening) == 0 && (m.Role == api.System || m.CacheBreakpoint) {
				prefix = append(prefix, m)
			} else {
				opening = append(opening, m)
			}
			continue
		}
		last := len(turns) - 1
		turns[last] = append(turns[last], m)
	}
	if len(turns) > p.MaxRecentTurns {
		turns = turns[len(turns)-p.MaxRecentTurns:]
	}
	b, err := json.Marshal(defs)
	if err != nil {
		return nil, err
	}
	remaining := p.MaxContextTokens - (len(b)+2)/3
	if remaining <= 0 {
		return nil, ErrContextLimit
	}
	var out []providers.Message
	n := len(turns)
	if n > 0 {
		last := compaction.EstimateMessages(turns[n-1])
		if last > remaining {
			var retain func(string) bool
			if !p.RecentOnlyCompaction {
				retain = p.grants
			}
			compacted, ok := compaction.CompactActiveTurnWithReferences(ctx, turns[n-1], remaining, offload, retain)
			if !ok {
				return nil, ErrContextLimit
			}
			turns[n-1] = compacted
			last = compaction.EstimateMessages(compacted)
			if last > remaining {
				return nil, ErrContextLimit
			}
		}
		remaining -= last
		n--
	}
	if cost := compaction.EstimateMessages(prefix); cost <= remaining {
		out = append(out, prefix...)
		remaining -= cost
	}
	for n > 0 {
		cost := compaction.EstimateMessages(turns[n-1])
		if cost > remaining {
			break
		}
		remaining -= cost
		n--
	}
	// A greeting or early assistant transcript precedes the first user-led
	// turn. The opening keeps its commit order and uses the remaining tokens.
	if compaction.EstimateMessages(opening) <= remaining {
		out = append(out, opening...)
	}
	for _, turn := range turns[n:] {
		out = append(out, turn...)
	}
	return out, nil
}

// Calls can commit final transcripts between durable tool steps. In model
// history, each completed batch must be adjacent to its own results even when
// a different turn reused the same provider call ID. SQL order is unchanged.
func joinRunTools(messages []providers.Message, tags map[int]string) []providers.Message {
	if len(tags) == 0 {
		return messages
	}
	results := make(map[string][]providers.Message)
	for i, m := range messages {
		if tag := tags[i]; tag != "" && m.Role == api.Tool {
			results[tag] = append(results[tag], m)
		}
	}
	out := make([]providers.Message, 0, len(messages))
	for i, m := range messages {
		tag := tags[i]
		if tag != "" && m.Role == api.Tool {
			continue
		}
		out = append(out, m)
		if tag != "" && m.Role == api.Assistant {
			out = append(out, results[tag]...)
		}
	}
	return out
}
