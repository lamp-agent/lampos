package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/speculative"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/providers"
)

type readScopeKey struct{}

type readBatch struct {
	runID    string
	step     int
	claim    *store.Run
	lifetime context.Context
}

// Keep the result inside the requesting model step and lease. A durable
// model step releases its session writer before the formal tool step, so a
// worker uses the longer-lived claim context and a copy of the lease fence.
func (h *DynamicHarness) readScope(ctx context.Context, runID string, step int, s *runStep) context.Context {
	if h.prefetch == nil {
		return ctx
	}
	b := readBatch{runID: runID, step: step, lifetime: ctx}
	if s != nil {
		b.claim = &store.Run{ID: s.run.ID, Owner: s.run.Owner, SessionID: s.run.SessionID,
			DotID: s.run.DotID, LeaseEpoch: s.run.LeaseEpoch, LeaseOwner: s.run.LeaseOwner}
		b.lifetime = s.claimCtx
	}
	return context.WithValue(ctx, readScopeKey{}, b)
}

// Pure local adapters may opt in. READ_ONLY alone does not authorize opening
// a desktop, launching MCP, creating a passport or charging an embedding.
type PrefetchRegistry interface {
	PrefetchSafe(name string) bool
}

func (h *DynamicHarness) readRequest(ctx context.Context, s harness.Session, p HarnessProfile, defs []providers.ToolDefinition, c providers.ToolCall) (speculative.Request, bool) {
	if repeatsPage(ctx, c) {
		return speculative.Request{}, false
	}
	if shadow, err := shadowTool(ctx, s, c.Name); shadow || err != nil {
		return speculative.Request{}, false
	}
	b, ok := ctx.Value(readScopeKey{}).(readBatch)
	if defcon.Current() >= defcon.ShedLuxury || !ok || h.prefetch == nil || b.lifetime == nil || c.ID == "" || c.Name == "" || len(c.Arguments) > 256<<10 || h.approvalReason(c.Name, api.ReadOnly) != "" || highImpact(c.Name, api.ReadOnly) || !p.grants(c.Name) {
		return speculative.Request{}, false
	}
	i := slices.IndexFunc(defs, func(d providers.ToolDefinition) bool { return d.Name == c.Name })
	if i < 0 || defs[i].RemoteHTTP {
		return speculative.Request{}, false
	}
	if _, remote := p.remoteTools[c.Name]; remote {
		return speculative.Request{}, false
	}
	switch c.Name {
	case "web_search", "web_fetch", "read_artifact", "canvas_read":
	case "memory_search", "search_memory":
		if h.cfg.MemoryEmbedding != nil || h.cfg.MemoryReranker != nil || h.cfg.MemoryForSession != nil {
			return speculative.Request{}, false
		}
	default:
		safe, ok := h.cfg.Tools.(PrefetchRegistry)
		if builtin(c.Name) || strings.HasPrefix(c.Name, "mcp_") || !ok || !safe.PrefetchSafe(c.Name) {
			return speculative.Request{}, false
		}
	}
	class, err := h.toolClass(ctx, s.Owner, p, c.Name)
	if err != nil || class != api.ReadOnly {
		return speculative.Request{}, false
	}
	var epoch uint64
	if b.claim != nil {
		epoch = b.claim.LeaseEpoch
	}
	return speculative.Request{
		Owner: s.Owner, SessionID: s.ID, AgentID: s.AgentID, RunID: b.runID, Step: b.step,
		Profile:  fmt.Sprintf("%d/%d/%s", p.AgentVersion, p.authorizationVersion, p.MemoryPolicy),
		Snapshot: fmt.Sprintf("%d/%d", s.LineageRevision, epoch),
		Name:     c.Name, Arguments: c.Arguments, Effect: class,
		Generation: func(ctx context.Context) (uint64, bool, error) {
			return h.mutations.MutationGeneration(ctx, s.Owner, s.ID)
		},
	}, true
}

func (h *DynamicHarness) validateRead(ctx context.Context, b readBatch, s harness.Session, p HarnessProfile, defs []providers.ToolDefinition, c providers.ToolCall) error {
	if err := h.authorize(ctx, s, p, defs, c); err != nil {
		return err
	}
	if b.claim != nil {
		if err := h.cfg.Durable.CheckRunLease(ctx, *b.claim); err != nil {
			return err
		}
	}
	class, err := h.toolClass(ctx, s.Owner, p, c.Name)
	if err != nil {
		return err
	}
	if class != api.ReadOnly {
		return errToolClassChanged
	}
	if c.Name == "canvas_read" {
		db := h.canvasStore()
		if db == nil {
			return api.ErrForbidden
		}
		return store.AuthorizeSessionParticipant(ctx, db, s)
	}
	if c.Name == "memory_search" || c.Name == "search_memory" {
		allowed, err := h.personalMemoryAllowed(ctx, s)
		if err != nil {
			return err
		}
		if !allowed || !canReadMemory(p) {
			return api.ErrForbidden
		}
	}
	return nil
}

func (h *DynamicHarness) streamWithPrefetch(ctx, stepCtx context.Context, s harness.Session, p HarnessProfile, model providers.ChatProvider, req providers.ChatRequest, step int, emit func(RuntimeEvent) error) (reply providers.Message, usage providers.Usage, err error) {
	// Projection and admission can outlive a publication. Check before releasing
	// the previous revision's prompt or tool definitions to the provider.
	if err = h.checkAgentRevision(ctx, s, p); err != nil {
		return reply, usage, err
	}
	defer func() {
		if err == nil {
			h.normalizeToolCalls(req.Tools, reply.ToolCalls)
		} else if errors.Is(err, boundary.ErrDegenerateOutput) {
			err = fault.ModelDegeneration(err)
		}
	}()
	b, ok := stepCtx.Value(readScopeKey{}).(readBatch)
	if !ok || b.lifetime == nil {
		return streamModelStep(ctx, model, req, step, emit, nil)
	}
	// Hints carry no spend authority or reference to a mutable run checkpoint.
	// Only the final, authorized invocation can consume a result or taint a run.
	work, err := ifc.WithTracker(b.lifetime, ifc.Snapshot(stepCtx), step, nil)
	if err != nil || ifc.Err(stepCtx) != nil {
		return streamModelStep(ctx, model, req, step, emit, nil)
	}
	if actor, ok := api.InitiatingParticipant(stepCtx); ok {
		work = api.WithInitiatingParticipant(work, actor)
	}
	work = context.WithValue(work, meterKey{}, (*runMeter)(nil))
	work = harness.WithToolSession(work, s)
	defs := req.Tools
	hints := make(map[providers.ToolCall]*speculative.InFlightPromise)
	barrier := false
	hint := func(c providers.ToolCall) {
		if c.Name == "load_skills" {
			barrier = true
			for _, p := range hints {
				p.Cancel()
			}
			return
		}
		if barrier || len(hints) >= min(p.MaxToolConcurrency, 16) || ctx.Err() != nil || !json.Valid([]byte(c.Arguments)) {
			return
		}
		request, ok := h.readRequest(stepCtx, s, p, defs, c)
		if !ok {
			return
		}
		promise := h.prefetch.Prefetch(work, request, func(readCtx context.Context) (json.RawMessage, error) {
			if err := h.validateRead(readCtx, b, s, p, defs, c); err != nil {
				return nil, err
			}
			switch c.Name {
			case "read_artifact":
				return h.readArtifact(readCtx, s, c.Arguments)
			case "memory_search", "search_memory":
				return h.memoryTool(readCtx, s, p, c)
			case "canvas_read":
				return h.readCanvasTool(readCtx, s, c)
			default:
				return h.operational(readCtx, s, p, c)
			}
		})
		if promise != nil {
			hints[c] = promise
		}
	}
	reply, usage, err = streamModelStep(ctx, model, req, step, emit, hint)
	barrier = barrier || slices.ContainsFunc(reply.ToolCalls, func(c providers.ToolCall) bool { return c.Name == "load_skills" })
	for c, promise := range hints {
		if err != nil || barrier || !slices.ContainsFunc(reply.ToolCalls, func(final providers.ToolCall) bool {
			return c.ID == final.ID && c.Name == final.Name && store.SameToolArguments(json.RawMessage(c.Arguments), json.RawMessage(final.Arguments))
		}) {
			promise.Cancel()
		}
	}
	return reply, usage, err
}

func (h *DynamicHarness) joinRead(ctx context.Context, s harness.Session, p HarnessProfile, defs []providers.ToolDefinition, c providers.ToolCall) (json.RawMessage, error) {
	request, ok := h.readRequest(ctx, s, p, defs, c)
	if !ok {
		return nil, nil
	}
	b := ctx.Value(readScopeKey{}).(readBatch)
	// Make the last authority check part of the generation sample. A write
	// concurrent with a slow grant lookup must already be visible at that sample.
	generation := request.Generation
	request.Generation = func(check context.Context) (uint64, bool, error) {
		if err := h.validateRead(check, b, s, p, defs, c); err != nil {
			return 0, false, err
		}
		return generation(check)
	}
	if raw, hit := h.prefetch.Join(ctx, request); hit {
		return raw, nil
	}
	// A wait can cross a revocation or loss of the run lease, even if a failed
	// promise caused a miss and the ordinary adapter must now execute.
	if err := h.validateRead(ctx, b, s, p, defs, c); err != nil {
		return nil, err
	}
	return nil, nil
}
