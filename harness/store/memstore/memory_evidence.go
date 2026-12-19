package memstore

import (
	"context"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type evidenceKey struct {
	owner    api.Scope
	memoryID string
}

func cloneEvidence(a api.EvidenceAnchor) api.EvidenceAnchor {
	a.BBoxJSON = slices.Clone(a.BBoxJSON)
	if a.PageNumber != nil {
		page := *a.PageNumber
		a.PageNumber = &page
	}
	if a.StartMS != nil && a.EndMS != nil {
		start, end := *a.StartMS, *a.EndMS
		a.StartMS, a.EndMS = &start, &end
	}
	return a
}

func (m *Memory) evidenceLocked(owner api.Scope, id string) []api.EvidenceAnchor {
	if m.studio == nil {
		return nil
	}
	return m.studio.anchors[evidenceKey{owner, id}]
}

func (m *Memory) mergeEvidenceLocked(owner api.Scope, id, winner string) {
	anchors := m.evidenceLocked(owner, id)
	if len(anchors) == 0 {
		return
	}
	for i := range anchors {
		anchors[i].MemoryID = winner
	}
	all := append(m.evidenceLocked(owner, winner), anchors...)
	slices.SortFunc(all, func(a, b api.EvidenceAnchor) int {
		if cmp := b.CreatedAt.Compare(a.CreatedAt); cmp != 0 {
			return cmp
		}
		return strings.Compare(b.EvidenceID, a.EvidenceID)
	})
	m.studio.anchors[evidenceKey{owner, winner}] = all
	delete(m.studio.anchors, evidenceKey{owner, id})
}

func (m *Memory) CreateMemoryEvidence(ctx context.Context, owner api.Scope, in api.CreateMemoryEvidenceRequest) (api.EvidenceAnchor, error) {
	if err := ctx.Err(); err != nil {
		return api.EvidenceAnchor{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	a, err := memory.NewEvidenceAnchor(owner, in)
	if err != nil {
		return api.EvidenceAnchor{}, err
	}
	if fact, ok := m.facts[a.MemoryID]; !ok || fact.Owner != owner || fact.SupersededAt != nil {
		return api.EvidenceAnchor{}, memory.ErrEvidenceTarget
	}
	key := evidenceKey{owner, a.MemoryID}
	st := m.studioStateLocked()
	st.anchors[key] = append([]api.EvidenceAnchor{cloneEvidence(a)}, st.anchors[key]...)
	m.bumpMemoryGenerationLocked(owner)
	return a, nil
}

func (m *Memory) ListMemoryEvidence(ctx context.Context, owner api.Scope, id string) ([]api.EvidenceAnchor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if owner.Validate() != nil || !contracts.ValidID(id) {
		return nil, api.ErrInvalid
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	anchors := m.evidenceLocked(owner, id)
	out := make([]api.EvidenceAnchor, len(anchors))
	for i, a := range anchors {
		out[i] = cloneEvidence(a)
	}
	return out, nil
}
