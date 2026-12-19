package engine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evaltrace"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/middleware"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

type StreamDriver struct {
	Harness *DynamicHarness
}

// CallMedia samples the current visual track and archives turn-bound media.
type CallMedia interface {
	SetMode(providers.CallMode) error
	Input(context.Context, providers.RealtimeEvent) (providers.RealtimeEvent, bool, error)
	Observe(providers.RealtimeEvent) error
	Attachments(context.Context, string, api.Role, *time.Duration) ([]api.Attachment, error)
	Committed(string, api.Role)
}

type CallRequest struct {
	evalConfig        *evaltrace.AgentConfig
	Media             CallMedia
	Owner             api.Scope
	SessionID, CallID string
	Mode              providers.CallMode
	SyncCallContext   bool
	RealtimeSoftQuota bool
	Overrides         RunOverrides
	Options           providers.RealtimeOptions
}

// Run owns both sessions for the duration of the bridge. Client media can never
// introduce model-side control or tool-call events.
func (d StreamDriver) Run(ctx context.Context, req CallRequest, client providers.RealtimeSession) (runErr error) {
	h := d.Harness
	if client == nil {
		return fmt.Errorf("%w: missing client stream", api.ErrInvalid)
	}
	var closeOnce sync.Once
	closeClient := func(cause error) {
		closeOnce.Do(func() {
			if failed, ok := client.(interface {
				CloseWithError(error) error
			}); ok && cause != nil && !errors.Is(cause, io.EOF) {
				_ = failed.CloseWithError(cause)
			} else {
				_ = client.Close()
			}
		})
	}
	defer func() {
		closeClient(runErr)
	}()
	if h == nil || h.cfg.Realtime == nil || req.CallID == "" || (req.Mode != providers.Voice && req.Mode != providers.Video) {
		return fmt.Errorf("%w: realtime configuration", api.ErrInvalid)
	}
	if err := req.Owner.Validate(); err != nil {
		return err
	}
	s, err := h.cfg.Store.Get(ctx, req.Owner, req.SessionID)
	if err != nil {
		return err
	}
	if s.ID != req.SessionID || s.Owner != req.Owner || s.Kind != harness.Primary {
		return api.ErrForbidden
	}
	if req.Overrides.TargetEdgeDeviceID != "" || req.Overrides.TargetMountID != "" {
		return fmt.Errorf("%w: edge workspace requires a durable turn", api.ErrForbidden)
	}
	p, err := h.ResolveExecutionSpec(ctx, s, req.Overrides)
	if err != nil {
		return err
	}
	s.AgentVersion = p.AgentVersion
	if harness.ToolRunID(ctx) == "" {
		ctx = harness.WithToolRunID(ctx, dispatchID("browser-call", s.ID, req.CallID))
	}
	ctx = agentContext(ctx, s, p, harness.ToolRunID(ctx), 1)
	ctx, err = h.quotaContext(ctx, s, p, store.Run{ID: harness.ToolRunID(ctx), CreatedAt: time.Now()}, nil)
	if err != nil {
		return err
	}
	m := meter(ctx)
	limited := m != nil && (m.limits.TokenLimited() || m.limits.MaxRunSteps > 0)
	if limited && !req.RealtimeSoftQuota {
		return fmt.Errorf("%w: realtime provider cannot enforce per-response inference limits", api.ErrQuotaExceeded)
	}
	if telemetry.Enabled() {
		active, span := startAgent(ctx)
		ctx = active
		defer func() { telemetry.End(span, runErr) }()
	}
	ctx, err = startIFC(ctx, p, ifc.State{}, 1, nil)
	if err != nil {
		return err
	}
	defer func() {
		status := "COMPLETED"
		if runErr != nil && !errors.Is(runErr, io.EOF) {
			status = "FAILED"
		}
		h.complete(ctx, s, p, status, 1)
	}()
	config := p.evalConfig(s)
	req.evalConfig = &config
	opts := req.Options
	opts.Budget = nil
	if p.scoped {
		req.SyncCallContext = req.SyncCallContext && p.syncCallContext
	}
	if h.cfg.Agents != nil {
		opts.Instructions = p.SystemPrompt + "\n" + opts.Instructions
	}
	if p.Persona != "" {
		opts.Instructions += "\nUser persona preference: " + p.Persona
	}
	defer h.auditCall(ctx, s, req)()
	opts.Mode = req.Mode
	opts.RequireTurnAck = true
	opts.Context = nil
	state := newView()
	live := &callHistory{}
	var history []providers.Message
	var window harness.Window
	if req.SyncCallContext {
		window, err = h.recallWindow(ctx, s.Owner, s.ID, s.AgentID)
		if err != nil {
			return err
		}
		if window.LineageRevision != s.LineageRevision {
			return api.ErrConflict
		}
		state, err = h.restore(ctx, s, window)
		if err != nil {
			return err
		}
		history, err = h.history(ctx, s, window)
		if err != nil {
			return err
		}
		err = h.chain().BeforeContext(ctx, hookEvent(ctx, s), p.disabledMiddleware, middleware.ContextBuild{
			Recall: func(c context.Context) error {
				var readErr error
				history, readErr = h.recallCallMemory(c, s, window, p, history)
				return readErr
			},
		})
	} else {
		// An unsynchronized call has no primary memory or document projection.
		err = h.chain().BeforeContext(ctx, hookEvent(ctx, s), p.disabledMiddleware, middleware.ContextBuild{})
	}
	if err != nil {
		return err
	}
	_, opts.Tools, err = h.plan(ctx, s, p, state, true)
	if err != nil {
		return err
	}
	if req.SyncCallContext {
		opts.Context, err = h.projectInput(ctx, s, history, state, p, opts.Tools, live)
		if err != nil {
			return err
		}
		if opts.OnSpeculativeTranscript == nil && canReadMemory(p) && h.sessionMemory(s) != nil {
			specSession := s
			specProfile := p
			opts.OnSpeculativeTranscript = func(pctx context.Context, partial string) {
				if allowed, aerr := h.personalMemoryAllowed(pctx, specSession); aerr != nil || !allowed {
					return
				}
				_, _ = h.relevantMemory(pctx, specSession, specProfile, []string{partial})
			}
		}
	}
	provider, err := h.cfg.Realtime(ctx, p.RealtimeRole)
	if err != nil {
		return err
	}
	if provider == nil {
		return errors.New("no realtime provider")
	}
	if limited {
		capable, ok := provider.(providers.RealtimeBudgetProvider)
		if !ok || !capable.SupportsRealtimeBudget() {
			return fmt.Errorf("%w: realtime provider cannot reconcile usage", api.ErrQuotaExceeded)
		}
		budget := &callBudget{meter: m}
		if err := budget.reserve(ctx); err != nil {
			return err
		}
		defer budget.release(ctx)
		opts.Budget = budget
	}
	bridge, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := h.checkAgentRevision(bridge, s, p); err != nil {
		return err
	}
	up, err := provider.Open(modelContext(bridge, state, p, window), opts)
	if err != nil {
		return err
	}
	if pending, ok := client.(interface{ Ready(context.Context) error }); ok {
		if err := pending.Ready(bridge); err != nil {
			_ = up.Close()
			return err
		}
	}
	var sendMu sync.Mutex
	send := func(event providers.RealtimeEvent) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return up.Send(bridge, event)
	}
	var replace func(context.Context, []providers.ToolOutputEdit) error
	if editor, ok := up.(providers.RealtimeHistoryEditor); ok {
		replace = func(ctx context.Context, edits []providers.ToolOutputEdit) error {
			sendMu.Lock()
			defer sendMu.Unlock()
			return editor.ReplaceToolOutputs(ctx, edits)
		}
	}
	return h.pumpCall(bridge, up, client, send, replace, req, s, p, opts, state, live, closeClient)
}

func durableCallEventID(sessionID, callID, turnID string, role api.Role) string {
	b := sha256.Sum256([]byte(sessionID + "\x00" + callID + "\x00" + turnID + "\x00" + string(role)))
	b[6] = b[6]&15 | 80
	b[8] = b[8]&63 | 128
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func (h *DynamicHarness) withCallWrite(ctx context.Context, opened *harness.Session, run func(context.Context, *harness.Session) error) error {
	return h.cfg.Admission.WithSessionWrite(ctx, opened.Owner, opened.ID, func(owned context.Context) error {
		current, err := h.cfg.Store.Get(owned, opened.Owner, opened.ID)
		if err != nil {
			return err
		}
		if current.Owner != opened.Owner || current.ID != opened.ID || current.DotID != opened.DotID || current.Kind != harness.Primary {
			return api.ErrForbidden
		}
		if h.cfg.Agents != nil && (current.AgentID != opened.AgentID || current.AgentVersion != opened.AgentVersion) {
			return api.ErrUnauthorizedForAgent
		}
		if current.LineageRevision != opened.LineageRevision {
			return api.ErrConflict
		}
		if err := run(owned, &current); err != nil {
			return err
		}
		// Opening a call at a rewound head may cause its own first final to start
		// a new tail. Subsequent finals belong to that same conversation lineage.
		opened.LineageRevision = current.LineageRevision
		return nil
	})
}

func (h *DynamicHarness) downstream(ctx, toolCtx context.Context, work <-chan callWork, up providers.RealtimeSession, watch *callTasks, send func(providers.RealtimeEvent) error, replace func(context.Context, []providers.ToolOutputEdit) error, req CallRequest, s harness.Session, p HarnessProfile, defs []providers.ToolDefinition, state *viewState, live *callHistory) error {
	var origin harness.SessionEvent
	var speakingItem string
	var streak boundary.ToolFailureStreak
	type completed struct {
		source    string
		call      providers.ToolCall
		result    providers.ToolResult
		submitted bool
		turn      int
	}
	seen := map[string]completed{}
	confirmedTurns := make(map[string]bool)
	setTools := func(next []providers.ToolDefinition) error {
		if reflect.DeepEqual(defs, next) {
			return nil
		}
		if err := send(providers.RealtimeEvent{Kind: providers.UpdateTools, Tools: next}); err != nil {
			return err
		}
		defs = next
		return nil
	}
	refresh := func(ctx context.Context, current harness.Session) error {
		if err := live.refresh(ctx, replace, visibleLeases(state, p), state.Turn, h.cfg.KeepFullToolTurns); err != nil {
			return err
		}
		_, next, err := h.plan(ctx, current, p, state, true)
		if err != nil {
			return err
		}
		return setTools(next)
	}
	for {
		var item callWork
		select {
		case <-ctx.Done():
			return ctx.Err()
		case next, ok := <-work:
			if !ok {
				return nil
			}
			item = next
		}
		if item.stop != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case stopped := <-item.stop:
				item.event = stopped
				item.played = &stopped.Offset
			}
		}
		e := item.event
		var err error
		if e.Kind == providers.SpeechStart {
			speakingItem = e.TurnID
			origin = harness.SessionEvent{}
			if err := ifc.SetOwnerPrompts(ctx, nil); err != nil {
				return err
			}
		}
		freshUserTurn := e.Kind == providers.TranscriptFinal && e.Role == api.User && e.TurnID != "" && strings.TrimSpace(e.Text) != "" && !confirmedTurns[e.TurnID] && (speakingItem == "" || speakingItem == e.TurnID)
		if !req.SyncCallContext && freshUserTurn {
			state.nextTurn()
			if err := refresh(ctx, s); err != nil {
				return err
			}
		}
		if e.Kind == providers.TranscriptFinal && e.Role == api.Assistant {
			if err := h.afterModel(ctx, s, p, 0); err != nil {
				return err
			}
		}
		if e.Kind == providers.TranscriptFinal && req.SyncCallContext {
			if e.TurnID == "" || strings.TrimSpace(e.Text) == "" || (e.Role != api.User && e.Role != api.Assistant) {
				return fmt.Errorf("%w: incomplete final transcript", api.ErrInvalid)
			}
			req.Mode = e.Mode
			var media []api.Attachment
			if req.Media != nil {
				media, err = req.Media.Attachments(ctx, e.TurnID, e.Role, item.played)
				if err != nil {
					return err
				}
			}
			err := h.withCallWrite(ctx, &s, func(owned context.Context, current *harness.Session) error {
				saved, err := h.commitCallFinal(owned, current, req, e.Role, e.TurnID, e.Text, media, e.TTFAMilliseconds())
				if err != nil {
					return err
				}
				if e.Role == api.User && (speakingItem == "" || speakingItem == e.TurnID) {
					origin = saved
				}
				if req.Media != nil {
					req.Media.Committed(e.TurnID, e.Role)
				}
				if e.Role == api.User && toolCtx.Err() == nil {
					window, err := h.recallWindow(owned, s.Owner, s.ID, s.AgentID)
					if err != nil {
						return err
					}
					state, err = h.restore(owned, *current, window)
					if err != nil {
						return err
					}
					return refresh(owned, *current)
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
		if freshUserTurn {
			confirmedTurns[e.TurnID] = true
			streak = boundary.ToolFailureStreak{}
		}
		if e.Kind == providers.TranscriptFinal && e.Role == api.User {
			// A late retransmit of the prior turn cannot authorize an action
			// while the new speaker's transcript is still pending.
			if (speakingItem == "" || speakingItem == e.TurnID) && s.AppID == "" {
				if err := ifc.SetOwnerPrompts(ctx, []string{e.Text}); err != nil {
					return err
				}
			}
			if ack, ok := up.(providers.RealtimeTurnAcknowledger); ok && toolCtx.Err() == nil {
				if err := ack.AcknowledgeUserTurn(toolCtx, e.TurnID); err != nil && toolCtx.Err() == nil {
					return err
				}
			}
		}
		if e.Kind == providers.ToolCallReady || e.Kind == providers.ToolBatchReady {
			if toolCtx.Err() != nil {
				continue
			}
			calls := e.ToolCalls
			if e.Kind == providers.ToolCallReady && e.ToolCall != nil {
				calls = []providers.ToolCall{*e.ToolCall}
			}
			if len(calls) == 0 {
				return fmt.Errorf("%w: empty realtime tool batch", api.ErrInvalid)
			}
			h.normalizeToolCalls(defs, calls)
			if err := validateCalls(calls); err != nil {
				return err
			}
			if err := h.afterModel(toolCtx, s, p, len(calls)); err != nil {
				return err
			}
			barrier, err := h.chain().SkillBarrier(toolCtx, calls)
			if err != nil {
				return err
			}
			var pending []providers.ToolCall
			var firstSpawnID string
			for _, call := range calls {
				if old, ok := seen[call.ID]; ok {
					if old.call != call {
						return fmt.Errorf("%w: realtime call replay changed", api.ErrConflict)
					}
					continue
				}
				if barrier && call.Name != "load_skills" {
					seen[call.ID] = completed{call: call, result: providers.ToolResult{CallID: call.ID, Output: json.RawMessage(deferredForGuidance)}, turn: state.Turn}
					continue
				}
				if firstSpawnID == "" && call.Name == "spawn_subagent" && p.grants(call.Name) {
					firstSpawnID = call.ID
				}
				pending = append(pending, call)
			}
			if len(seen)+len(pending) > 2048 {
				return fmt.Errorf("%w: maximum call tool operations", api.ErrInvalid)
			}
			if len(pending) > 0 {
				err = h.withCallWrite(toolCtx, &s, func(owned context.Context, current *harness.Session) error {
					if req.SyncCallContext {
						window, err := h.recallWindow(owned, s.Owner, s.ID, s.AgentID)
						if err != nil {
							return err
						}
						state, err = h.restore(owned, *current, window)
						if err != nil {
							return err
						}
					}
					stepCtx, currentDefs, err := h.plan(owned, *current, p, state, true)
					if err != nil {
						return err
					}
					batchOrigin := origin
					if firstSpawnID != "" && batchOrigin.ID == "" {
						// A private call or pending ASR still needs a committed source.
						// Keep that marker local to this model decision.
						saved, err := h.append(owned, current, harness.SessionEvent{
							ID:   durableCallEventID(s.ID, req.CallID, firstSpawnID, api.System),
							Role: api.System, Modality: api.SystemEvent, Text: "Call requested task delegation",
						})
						if err != nil {
							return err
						}
						batchOrigin = saved
					}
					results, err := h.executeBatch(stepCtx, *current, batchOrigin, p, currentDefs, pending, &streak)
					if err != nil {
						return err
					}
					var hasActivity bool
					for _, c := range pending {
						a := receipt(stepCtx, c.ID)
						if len(a.Loaded)+len(a.Unloaded)+len(a.Mounted)+len(a.Used) > 0 {
							hasActivity = true
						}
					}
					if req.SyncCallContext && hasActivity {
						msg, err := toolEvent(providers.Message{Role: api.Assistant, ToolCalls: pending})
						if err != nil {
							return err
						}
						msg.ID = durableCallEventID(s.ID, req.CallID, "tool-batch:"+pending[0].ID, api.Assistant)
						if _, err = h.append(owned, current, msg); err != nil {
							return err
						}
					}
					for i, call := range pending {
						a := receipt(stepCtx, call.ID)
						a.UntrustedSource = ifcToolSource(stepCtx, call.Name)
						// Only text turns can establish an authenticated owner workflow.
						a.VerifiedTool = ""
						if req.SyncCallContext && hasActivity {
							msg, err := toolResultEvent(providers.Message{Role: api.Tool, ToolCallID: call.ID, Parts: []providers.Part{{Text: string(results[i])}}}, a)
							if err != nil {
								return err
							}
							msg.ID = durableCallEventID(s.ID, req.CallID, "tool-result:"+call.ID, api.Tool)
							saved, err := h.append(owned, current, msg)
							if err != nil {
								return err
							}
							a.sourceSeq = saved.Seq
						}
						state.apply(call.ID, a, h.cfg.LeaseTTLTurns)
						var outcome struct {
							Status string `json:"status"`
						}
						_ = json.Unmarshal(results[i], &outcome)
						seen[call.ID] = completed{call: call, source: a.UntrustedSource, result: providers.ToolResult{CallID: call.ID, Output: results[i], IsError: outcome.Status == "ERROR"}, turn: state.Turn}
					}
					if hasActivity {
						return refresh(owned, *current)
					}
					if err := live.refresh(owned, replace, visibleLeases(state, p), state.Turn, h.cfg.KeepFullToolTurns); err != nil {
						return err
					}
					return setTools(currentDefs)
				})
				if toolCtx.Err() != nil {
					continue
				}
				if err != nil {
					return err
				}
			}
			if toolCtx.Err() != nil {
				continue
			}
			for _, call := range calls {
				entry := seen[call.ID]
				r := entry.result
				obs := toolObservation{call: call, turn: entry.turn, text: string(r.Output), source: entry.source}
				projected, _ := obs.project(visibleLeases(state, p), state.Turn, h.cfg.KeepFullToolTurns)
				if entry.source != "" {
					if err := ifc.Observe(ctx, entry.source); err != nil {
						return err
					}
					projected = ifc.Wrap(ctx, entry.source, projected)
					r.ProjectedText = true
				}
				if projected != obs.text {
					r.Output = json.RawMessage(projected)
					if !json.Valid(r.Output) {
						r.Output, _ = json.Marshal(projected)
					}
				}
				if err = send(providers.RealtimeEvent{Kind: providers.ToolResultSubmit, ToolResult: &r}); err != nil {
					return err
				}
				if watch != nil && !entry.submitted && call.Name == "spawn_subagent" && !r.IsError {
					var child struct {
						ID string `json:"session_id"`
					}
					if json.Unmarshal(r.Output, &child) == nil && child.ID != "" {
						watch.track(child.ID)
					}
				}
				if !entry.submitted {
					live.submitted(obs, projected)
					entry.submitted = true
					seen[call.ID] = entry
				}
			}
			continue
		}
	}
}
