package memstore

import (
	"context"
	"sort"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (m *Memory) Put(ctx context.Context, f harness.Memory) error {
	if err := contracts.ValidateFact(f); err != nil {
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
		return contracts.ErrNotFound
	}
	if f.SourceSessionID != "" {
		source, err := m.find(f.Owner, f.SourceSessionID)
		if err != nil {
			return err
		}
		if err := contracts.CheckFactOrigin(f, source.session, source.eventPage(f.SourceStart-1, 1)); err != nil {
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
		return nil, contracts.ErrNotFound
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
			f.Citation = memory.SelectCitation(query, anchors)
		}
		out = append(out, f)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	if len(out) > contracts.MemorySearchLimit {
		out = out[:contracts.MemorySearchLimit]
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

func (m *Memory) MemoryGeneration(ctx context.Context, s harness.Session) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	h, err := m.find(s.Owner, s.ID)
	if err != nil || h.session.DotID != s.DotID || h.session.AgentID != s.AgentID || h.session.LineageRevision != s.LineageRevision || h.session.Topology == "GROUP" {
		return 0, contracts.ErrNotFound
	}
	return m.memoryGen[s.Owner], nil
}
