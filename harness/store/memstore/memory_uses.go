package memstore

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type recentAnswer struct {
	id string
	at time.Time
}

func (m *Memory) recentAnswers(owner api.Scope) ([]recentAnswer, map[string]bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	recent := make([]recentAnswer, 0, memory.RecentRunLimit+1)
	for _, r := range m.runs {
		if r.Owner != owner || r.Origin != contracts.OriginUserTurn || r.Status != contracts.RunCompleted || r.Kind != contracts.KindTurn || r.ParentSessionID != "" {
			continue
		}
		candidate := recentAnswer{r.ID, r.UpdatedAt}
		i, _ := slices.BinarySearchFunc(recent, candidate, func(a, b recentAnswer) int {
			if n := b.at.Compare(a.at); n != 0 {
				return n
			}
			return strings.Compare(b.id, a.id)
		})
		if i < memory.RecentRunLimit {
			recent = slices.Insert(recent, i, candidate)
			recent = recent[:min(len(recent), memory.RecentRunLimit)]
		}
	}
	ids := map[string]bool{}
	for _, c := range recent {
		if h := m.sessions[m.runs[c.id].SessionID]; h != nil {
			ids[h.session.AgentID] = true
		}
	}
	return recent, ids
}

func (m *Memory) ListMemoryUses(ctx context.Context, owner api.Scope, id string, history bool) (api.MemoryUses, error) {
	out := api.MemoryUses{Items: []api.MemoryUse{}, RecentRunLimit: memory.RecentRunLimit}
	if err := owner.Validate(); err != nil {
		return out, err
	}
	if !contracts.ValidID(id) {
		return out, contracts.ErrNotFound
	}
	recent, ids := m.recentAnswers(owner)
	agents := m.AgentRegistry()
	bindings, err := agents.Bindings(ctx, owner)
	if err != nil {
		return out, err
	}
	var needed []string
	for _, b := range bindings {
		if ids[b.AgentID] {
			needed = append(needed, b.AgentID)
		}
	}
	// Match registry-before-session locking used by lineage edits. Repeat
	// the visibility check under both locks before returning any locators.
	read := func(current map[string]registry.Snapshot) error {
		m.mu.RLock()
		defer m.mu.RUnlock()
		fact, ok := m.facts[id]
		if !ok || fact.Owner != owner || !history && fact.SupersededAt != nil {
			return contracts.ErrNotFound
		}
		revision := memory.FactRevision(id, fact.Fact)
		for _, candidate := range recent {
			r := m.runs[candidate.id]
			h := m.sessions[r.SessionID]
			if r.Owner != owner || r.DotID != fact.DotID || r.Status != contracts.RunCompleted || h == nil || h.archived || h.drill != nil {
				continue
			}
			s := h.session
			version, ok := current[s.AgentID]
			if !ok || s.Owner != owner || s.DotID != fact.DotID || s.AppID != "" || s.Topology == "GROUP" || s.ParentSessionID != "" ||
				api.IsSystemAgentID(s.AgentID) || !allowsMemoryUse(version.Version, fact) {
				continue
			}
			ev, ok := m.byEvent[harness.RunEventID(r.ID, r.CheckpointStep, 0)]
			if !ok || ev.Role != api.Assistant || ev.Modality != api.Text || ev.Call != nil || ev.SessionID != s.ID ||
				ev.SourceSessionID != "" || !h.includes(s.ActiveHead(), ev.Seq) {
				continue
			}
			via := memory.AnswerSource(ev.Tool, r.ID, ev.Seq, id, revision)
			if via == "" {
				continue
			}
			out.Items = append(out.Items, api.MemoryUse{RunID: r.ID, SessionID: s.ID, AgentID: s.AgentID,
				AnswerSeq: ev.Seq, AnsweredAt: r.UpdatedAt, Via: via})
			if len(out.Items) == memory.MaxRecentUses {
				break
			}
		}
		return ctx.Err()
	}
	if len(needed) > 0 {
		err = agents.WithInstalledAgents(ctx, owner, needed, read)
	} else {
		err = read(nil)
	}
	return out, err
}

func allowsMemoryUse(v registry.Version, fact harness.Memory) bool {
	if fact.Scope == harness.UserGlobal {
		if v.MemoryPolicy != registry.GlobalAndAgent {
			return false
		}
	} else if fact.Scope != harness.AgentScoped || fact.AgentID != v.AgentID || (v.MemoryPolicy != registry.GlobalAndAgent && v.MemoryPolicy != registry.AgentOnly) {
		return false
	}
	for _, name := range []string{"search_memory", "memory_search"} {
		if slices.Contains(v.ToolPolicy.AlwaysLoadedTools, name) || slices.Contains(v.ToolPolicy.AllowedTools, name) {
			return true
		}
	}
	return false
}
