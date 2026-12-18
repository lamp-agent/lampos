package store

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
)

// MemorySearchLimit bounds interactive context expansion independently of session size.
const MemorySearchLimit = 50

func validateFact(f harness.Memory) error {
	if err := f.Owner.Validate(); err != nil {
		return err
	}
	scope := f.Scope
	if scope != harness.UserGlobal && scope != harness.AgentScoped ||
		scope == harness.UserGlobal && f.AgentID != "" || scope == harness.AgentScoped && !api.ValidAgentID(f.AgentID) {
		return api.ErrInvalid
	}
	if !validID(f.ID) || !validID(f.DotID) || strings.TrimSpace(f.Fact) == "" || !utf8.ValidString(f.Fact) || len(f.Fact) > 65535 {
		return fmt.Errorf("%w: memory requires UUID identities and a nonempty UTF-8 fact of at most 65535 bytes", api.ErrInvalid)
	}
	// A tool save can cite only its single committed origin. Multi-event
	// ranges are assigned by the separately fenced weaver.
	if f.SourceSessionID != "" || f.SourceStart != 0 || f.SourceEnd != 0 {
		if !validID(f.SourceSessionID) || f.SourceStart == 0 || f.SourceStart != f.SourceEnd {
			return api.ErrInvalid
		}
	}
	return nil
}

func checkFactOrigin(f harness.Memory, s harness.Session, page []harness.SessionEvent) error {
	if s.Owner != f.Owner || s.DotID != f.DotID || s.Topology == "GROUP" || (f.AgentID != "" && s.AgentID != f.AgentID) ||
		len(page) != 1 || page[0].SourceSessionID != "" || page[0].Seq != f.SourceStart {
		return api.ErrForbidden
	}
	if _, trust := page[0].Provenance(s); trust != api.TrustedOwner {
		return api.ErrForbidden
	}
	return nil
}

func (m *Memory) Put(ctx context.Context, f harness.Memory) error {
	if err := validateFact(f); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.putFactLocked(f)
}

func (m *Memory) putFactLocked(f harness.Memory) error {
	primary := m.sessions[m.primaries[f.Owner]]
	if primary == nil || primary.session.DotID != f.DotID {
		return ErrNotFound
	}
	if f.SourceSessionID != "" {
		source, err := m.find(f.Owner, f.SourceSessionID)
		if err != nil {
			return err
		}
		if err := checkFactOrigin(f, source.session, source.eventPage(f.SourceStart-1, 1)); err != nil {
			return err
		}
	}
	if m.studio != nil {
		if _, retired := m.studio.forgotten[f.ID]; retired {
			return api.ErrConflict
		}
	}
	if old, ok := m.facts[f.ID]; ok && (old.SupersededAt != nil || old.Owner != f.Owner || old.DotID != f.DotID || old.AgentID != f.AgentID || old.Scope != f.Scope ||
		old.SourceSessionID != f.SourceSessionID || old.SourceStart != f.SourceStart || old.SourceEnd != f.SourceEnd) {
		return api.ErrConflict
	}
	if m.facts == nil {
		m.facts = make(map[string]harness.Memory)
	}
	f.Citation = ""
	m.facts[f.ID] = f
	m.bumpMemoryGenerationLocked(f.Owner)
	return nil
}

func (m *Memory) bumpMemoryGenerationLocked(owner api.Scope) {
	if m.memoryGen == nil {
		m.memoryGen = make(map[api.Scope]uint64)
	}
	m.memoryGen[owner]++
	m.bumpMutationLocked(owner)
}

func (m *Memory) SearchAgent(ctx context.Context, owner api.Scope, dotID, agentID string, includeGlobal bool, query string) ([]harness.Memory, error) {
	return m.SearchAgentRange(ctx, owner, dotID, agentID, includeGlobal, query, false, nil)
}

func (c *Cached) SearchAgentRange(ctx context.Context, owner api.Scope, dotID, agentID string, includeGlobal bool, query string, history bool, window *harness.MemoryRange) ([]harness.Memory, error) {
	if temporal, ok := c.Repository.(harness.TemporalAgentMemoryStore); ok {
		return temporal.SearchAgentRange(ctx, owner, dotID, agentID, includeGlobal, query, history, window)
	}
	if window != nil || history {
		return nil, api.ErrInvalid
	}
	return c.SearchAgent(ctx, owner, dotID, agentID, includeGlobal, query)
}

func (m *Memory) SearchAgentRange(ctx context.Context, owner api.Scope, dotID, agentID string, includeGlobal bool, query string, history bool, window *harness.MemoryRange) ([]harness.Memory, error) {
	if !api.ValidAgentID(agentID) || !window.Valid() {
		return nil, api.ErrInvalid
	}
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	primary := m.sessions[m.primaries[owner]]
	if primary == nil || primary.session.DotID != dotID {
		return nil, ErrNotFound
	}
	out := make([]harness.Memory, 0)
	for _, f := range m.facts {
		visible := includeGlobal && f.Scope == harness.UserGlobal || f.AgentID == agentID && f.Scope == harness.AgentScoped
		if f.Owner != owner || f.DotID != dotID || !visible || (!history && f.SupersededAt != nil) || !matchMemoryTime(f, window) || !strings.Contains(f.Fact, query) {
			continue
		}
		if f.SupersededByID != "" {
			next := m.facts[f.SupersededByID]
			if next.Owner != owner || next.DotID != dotID || next.Scope != f.Scope || next.AgentID != f.AgentID {
				f.SupersededByID = ""
			}
		}
		if anchors := m.evidenceLocked(owner, f.ID); len(anchors) > 0 {
			f.Citation = memory.Citation(anchors[0])
		}
		out = append(out, f)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	if len(out) > MemorySearchLimit {
		out = out[:MemorySearchLimit]
	}
	return out, nil
}

func matchMemoryTime(f harness.Memory, window *harness.MemoryRange) bool {
	if window == nil {
		return true
	}
	switch window.Axis {
	case "valid":
		return !f.ValidFrom.IsZero() && f.ValidFrom.Before(window.Until) &&
			(f.ValidTo == nil || f.ValidTo.After(window.From)) &&
			(f.SupersededAt == nil || f.SupersededAt.After(window.From))
	case "recorded":
		return f.IngestedAt != nil && !f.IngestedAt.Before(window.From) && f.IngestedAt.Before(window.Until)
	}
	// The ephemeral fixture has no durable event timestamps.
	return false
}
