package memstore

import (
	"context"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func sameStudioScope(a, b harness.Memory) bool {
	return a.Owner == b.Owner && a.DotID == b.DotID && a.Scope == b.Scope && a.AgentID == b.AgentID && storedStudioKind(a.Kind) == storedStudioKind(b.Kind)
}

func studioDuplicateKey(text string) string {
	text = strings.Join(strings.Fields(strings.ToLower(text)), " ")
	if strings.HasSuffix(text, "。") {
		return strings.TrimSuffix(text, "。")
	}
	return strings.TrimSuffix(text, ".")
}

// CorrectFact closes the old interval and its equivalent observations. Keep
// their evidence on the original rows. The owner's new assertion stands alone.
func (m *Memory) CorrectFact(ctx context.Context, owner api.Scope, id string, c api.MemoryCorrection) (contracts.StudioMemoryRecord, error) {
	var out contracts.StudioMemoryRecord
	if owner.Validate() != nil || !contracts.ValidID(id) || !c.Valid() {
		return out, api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return out, err
	}
	old, ok := m.facts[id]
	if !ok || old.Owner != owner {
		return out, contracts.ErrNotFound
	}
	if memory.FactRevision(id, old.Fact) != c.ExpectedRevision {
		return out, api.ErrConflict
	}
	if old.Fact == c.Fact {
		return out, api.ErrInvalid
	}
	if old.SupersededAt != nil {
		next, found := m.facts[old.SupersededByID]
		if old.RetractionReason != "owner_correction" || !found || next.SupersededAt != nil || !sameStudioScope(old, next) || next.Fact != c.Fact {
			return out, api.ErrConflict
		}
		m.checkStudioSourceLocked(&next)
		return contracts.StudioMemoryRecord{Memory: next, Salience: m.studioSalienceLocked(next.ID), EvidenceCount: len(m.evidenceLocked(owner, next.ID))}, nil
	}
	now := time.Now().UTC()
	boundary := now
	if old.ValidFrom.After(now) {
		boundary = old.ValidFrom
	}
	next := harness.Memory{ID: contracts.NewID(), Owner: owner, DotID: old.DotID, Scope: old.Scope, AgentID: old.AgentID, Kind: storedStudioKind(old.Kind), Fact: c.Fact, ValidFrom: boundary, IngestedAt: &now}
	if err := contracts.ValidateFact(next); err != nil {
		return out, err
	}
	if err := m.putFactLocked(next); err != nil {
		return out, err
	}
	score := m.studioSalienceLocked(id)
	m.studioStateLocked().salience[next.ID] = score
	old.SupersededAt, old.SupersededByID, old.RetractionReason = &boundary, next.ID, "owner_correction"
	m.facts[id] = old
	key := studioDuplicateKey(old.Fact)
	if key != "" {
		for k, f := range m.facts {
			if k != next.ID && f.SupersededAt == nil && !f.ValidFrom.After(boundary) && sameStudioScope(old, f) && studioDuplicateKey(f.Fact) == key {
				f.SupersededAt, f.SupersededByID, f.RetractionReason = &boundary, id, "duplicate"
				m.facts[k] = f
			}
		}
	}
	return contracts.StudioMemoryRecord{Memory: next, Salience: score}, nil
}
