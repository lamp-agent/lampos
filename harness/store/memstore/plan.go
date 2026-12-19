package memstore

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (m *Memory) LatestPlan(ctx context.Context, owner api.Scope, sessionID, runID string) (*plan.Ledger, error) {
	if err := owner.Validate(); err != nil {
		return nil, api.ErrInvalid
	}
	if !contracts.ValidID(sessionID) || (runID != "" && !contracts.ValidID(runID)) {
		return nil, contracts.ErrNotFound
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	sess := m.sessions[sessionID]
	if sess == nil || sess.session.Owner != owner {
		return nil, contracts.ErrNotFound
	}
	if runID != "" {
		r, ok := m.runs[runID]
		if !ok || r.Owner != owner || r.SessionID != sessionID {
			return nil, contracts.ErrNotFound
		}
		if ps := m.plans[runID]; len(ps) > 0 {
			cp := copyPlan(&ps[len(ps)-1])
			return &cp, nil
		}
		return nil, nil
	}
	var best *contracts.Run
	for id, r := range m.runs {
		if r.Owner != owner || r.SessionID != sessionID || len(m.plans[id]) == 0 {
			continue
		}
		if best == nil || r.CreatedAt.After(best.CreatedAt) || (r.CreatedAt.Equal(best.CreatedAt) && r.ID > best.ID) {
			candidate := r
			best = &candidate
		}
	}
	if best == nil {
		return nil, nil
	}
	ps := m.plans[best.ID]
	cp := copyPlan(&ps[len(ps)-1])
	return &cp, nil
}
