package engine

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	temporal "github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

// Split realtime binds memory reads and writes to the canonical session on the brain.
func (h *DynamicHarness) sessionMemory(s harness.Session) harness.AgentMemoryStore {
	if h.cfg.MemoryForSession != nil {
		return h.cfg.MemoryForSession(s)
	}
	return h.cfg.Memory
}

func canReadMemory(p HarnessProfile) bool {
	return p.MemoryPolicy == registry.GlobalAndAgent || p.MemoryPolicy == registry.AgentOnly
}

func (h *DynamicHarness) personalMemoryAllowed(ctx context.Context, s harness.Session) (bool, error) {
	if s.Topology == "GROUP" || interopTainted(ctx) {
		return false, nil
	}
	if s.AppID == "" {
		return true, nil
	}
	if actor, ok := api.InitiatingParticipant(ctx); ok && (actor.ActorType != "HUMAN" || actor.ActorID != s.Owner.UserID) {
		return false, nil
	}
	// Delegated business sessions have no external room key and carry the
	// DIRECT storage default. Their original room determines who sees results.
	seen := make(map[string]bool)
	for s.ParentSessionID != "" {
		if seen[s.ParentSessionID] {
			return false, api.ErrInvalid
		}
		seen[s.ParentSessionID] = true
		parent, err := h.cfg.Store.Get(ctx, s.Owner, s.ParentSessionID)
		if err != nil {
			return false, err
		}
		if parent.DotID != s.DotID || parent.AppID != s.AppID || parent.Topology == "GROUP" {
			return false, nil
		}
		s = parent
	}
	return true, nil
}

func (h *DynamicHarness) searchMemories(ctx context.Context, s harness.Session, p HarnessProfile, query string, history ...bool) ([]harness.Memory, error) {
	return h.searchMemoryRange(ctx, s, p, query, len(history) > 0 && history[0], nil)
}

func (h *DynamicHarness) searchMemoryRange(ctx context.Context, s harness.Session, p HarnessProfile, query string, history bool, window *harness.MemoryRange) ([]harness.Memory, error) {
	if !window.Valid() {
		return nil, api.ErrInvalid
	}
	if !canReadMemory(p) {
		return nil, registry.ErrUnauthorizedForAgent
	}
	allowed, err := h.personalMemoryAllowed(ctx, s)
	if err != nil || !allowed {
		return nil, err
	}
	return h.searchRankedMemories(ctx, s, p, temporal.Query{Text: query, IncludeSupersededHistory: history, Range: window}, nil)
}

func (h *DynamicHarness) searchPersonalMemories(ctx context.Context, s harness.Session, p HarnessProfile, query string, history bool) ([]harness.Memory, error) {
	return h.searchRankedMemories(ctx, s, p, temporal.Query{Text: query, IncludeSupersededHistory: history}, nil)
}

func (h *DynamicHarness) searchRankedMemories(ctx context.Context, s harness.Session, p HarnessProfile, q temporal.Query, warm *draftRecall) ([]harness.Memory, error) {
	memory := h.sessionMemory(s)
	if memory == nil {
		return nil, api.ErrInvalid
	}
	defer telemetry.TimeStage(ctx, s.AgentID, telemetry.StageMemory)()
	id, _, err := api.NormalizeAgentRef(s.AgentID, s.AgentVersion)
	if err != nil {
		return nil, err
	}
	global := p.MemoryPolicy == registry.GlobalAndAgent
	var rows []harness.Memory
	if h.cfg.TemporalMemory != nil {
		if !q.SkipAccessTracking && defcon.Current() < defcon.ShedLuxury {
			q.Reranker = h.cfg.MemoryReranker
		}
		if defcon.Current() < defcon.CoreSurvival && h.cfg.MemoryEmbedding != nil {
			present, e := h.cfg.TemporalMemory.HasVectors(ctx, s, global, q.IncludeSupersededHistory)
			if e != nil {
				return nil, e
			}
			if present {
				v, _, e := h.cfg.MemoryEmbedding.Embed(ctx, []string{q.Text})
				switch {
				case e == nil && len(v) == 1:
					q.Embedding = v[0]
				case e == nil:
					return nil, api.ErrInvalid
				case ctx.Err() != nil:
					return nil, ctx.Err()
				case errors.Is(e, providers.ErrUnavailable) || fault.CanRetry(fault.Transport(e)):
					// Transient failures of the optional vector route leave
					// lexical ranking available within the caller's scope.
				default:
					return nil, e
				}
			}
		}
		if warm != nil && (len(q.Embedding) == 0 || warm.current(ctx, memory, s)) {
			q.LexicalIDs = warm.LexicalIDs
		}
		rows, err = h.cfg.TemporalMemory.HybridSearch(ctx, s, global, q)
		// Do not reuse a ranking across a concurrent fact update, including a
		// write during vector inference. Reuse the paid embedding on fallback.
		if q.LexicalIDs != nil && ctx.Err() == nil {
			if err != nil || !warm.current(ctx, memory, s) {
				q.LexicalIDs = nil
				rows, err = h.cfg.TemporalMemory.HybridSearch(ctx, s, global, q)
			} else {
				recordRecallHit(ctx)
			}
		}
	} else if ranged, ok := memory.(harness.TemporalAgentMemoryStore); ok && (q.Range != nil || q.IncludeSupersededHistory) {
		rows, err = ranged.SearchAgentRange(ctx, s.Owner, s.DotID, id, global, q.Text, q.IncludeSupersededHistory, q.Range)
	} else if q.Range != nil {
		// A custom backend that cannot filter before its LIMIT must not
		// silently return facts outside the requested interval.
		return nil, api.ErrInvalid
	} else {
		rows, err = memory.SearchAgent(ctx, s.Owner, s.DotID, id, global, q.Text)
	}
	if err != nil {
		return nil, err
	}
	for _, m := range rows {
		isGlobal := m.Scope == harness.UserGlobal && m.AgentID == ""
		isAgent := m.Scope == harness.AgentScoped && m.AgentID == id
		if m.Owner != s.Owner || m.DotID != s.DotID || !(global && isGlobal || isAgent) {
			return nil, registry.ErrUnauthorizedForAgent
		}
	}
	return rows, nil
}

var saveMemoryDefinition = providers.ToolDefinition{Name: "save_memory", Description: "Save a user fact or preference. It stays with this agent by default. USER_GLOBAL makes it available to other agents of this user.", Parameters: json.RawMessage(`{"type":"object","properties":{"fact":{"type":"string","minLength":1,"maxLength":8192},"scope":{"type":"string","enum":["AGENT_SCOPED","USER_GLOBAL"]}},"required":["fact"],"additionalProperties":false}`)}

func (h *DynamicHarness) saveMemory(ctx context.Context, s harness.Session, origin harness.SessionEvent, p HarnessProfile, c providers.ToolCall) (json.RawMessage, error) {
	memory := h.sessionMemory(s)
	if memory == nil || !canReadMemory(p) || origin.Participant != nil && (origin.Participant.ActorType != "HUMAN" || origin.Participant.ActorID != s.Owner.UserID) {
		return nil, registry.ErrUnauthorizedForAgent
	}
	allowed, err := h.personalMemoryAllowed(ctx, s)
	if err != nil {
		return nil, err
	}
	if !allowed {
		return nil, registry.ErrUnauthorizedForAgent
	}
	var q struct {
		Fact  string `json:"fact"`
		Scope string `json:"scope"`
	}
	if err := parseArgs(c.Arguments, &q); err != nil {
		return nil, err
	}
	if strings.TrimSpace(q.Fact) == "" || utf8.RuneCountInString(q.Fact) > 8192 {
		return nil, api.ErrInvalid
	}
	if q.Scope == "" {
		q.Scope = harness.AgentScoped
	}
	id, _, err := api.NormalizeAgentRef(s.AgentID, s.AgentVersion)
	if err != nil {
		return nil, err
	}
	switch q.Scope {
	case harness.AgentScoped:
	case harness.UserGlobal:
		if p.MemoryPolicy != registry.GlobalAndAgent {
			return nil, registry.ErrUnauthorizedForAgent
		}
		id = ""
	default:
		return nil, api.ErrInvalid
	}
	key := api.ToolIdempotencyKeyFromContext(ctx)
	if key == "" {
		key = c.ID
	}
	fact := harness.Memory{ID: dispatchID("memory", s.Owner.TenantID, s.Owner.UserID, s.ID, origin.ID, key), Owner: s.Owner, DotID: s.DotID, AgentID: id, Scope: q.Scope, Fact: q.Fact}
	// An explicit save can paraphrase the owner. Bind the original statement
	// so an evidence-time query and a later deletion cover the same event.
	// Unsynced call-side prompts have no committed event to attribute.
	if origin.Seq != 0 && origin.SessionID == s.ID {
		fact.SourceSessionID, fact.SourceStart, fact.SourceEnd = s.ID, origin.Seq, origin.Seq
	}
	now := time.Now().UTC()
	fact.ValidFrom, fact.IngestedAt = now, &now
	if err = memory.Put(ctx, fact); err != nil {
		return nil, err
	}
	return json.Marshal(map[string]string{"id": fact.ID, "scope": q.Scope})
}
