package store

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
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
	primary := m.sessions[m.primaries[f.Owner]]
	if primary == nil || primary.session.DotID != f.DotID {
		return ErrNotFound
	}
	if old, ok := m.facts[f.ID]; ok && (old.Owner != f.Owner || old.DotID != f.DotID || old.AgentID != f.AgentID || old.Scope != f.Scope) {
		return api.ErrConflict
	}
	if m.facts == nil {
		m.facts = make(map[string]harness.Memory)
	}
	m.facts[f.ID] = f
	if m.memoryGen == nil {
		m.memoryGen = make(map[api.Scope]uint64)
	}
	m.memoryGen[f.Owner]++
	m.bumpMutationLocked(f.Owner)
	return nil
}

func (m *Memory) SearchAgent(ctx context.Context, owner api.Scope, dotID, agentID string, includeGlobal bool, query string) ([]harness.Memory, error) {
	if !api.ValidAgentID(agentID) {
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
		if f.Owner == owner && f.DotID == dotID && ((includeGlobal && f.Scope == harness.UserGlobal) || (f.AgentID == agentID && f.Scope == harness.AgentScoped)) && strings.Contains(f.Fact, query) {
			out = append(out, f)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	if len(out) > MemorySearchLimit {
		out = out[:MemorySearchLimit]
	}
	return out, nil
}
