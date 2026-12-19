package contracts

import (
	"context"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/plan"
)

type PlanLedger = plan.Ledger

type PlanReader interface {
	LatestPlan(ctx context.Context, owner api.Scope, sessionID, runID string) (*plan.Ledger, error)
}

func ValidatePlanRevision(r Run, l *plan.Ledger, prior int) error {
	if l.RunID != r.ID || l.SessionID != r.SessionID || r.Origin == OriginMemoryWeave || r.Origin == OriginProactiveCron || r.Origin == OriginProactiveEventBatch {
		return api.ErrInvalid
	}
	if l.Revision != prior+1 {
		return api.ErrConflict
	}
	return l.Validate()
}

func (s RunStep) PlanEvents(head uint64) []RunEvent {
	if s.Plan == nil {
		return s.Stream
	}
	// The stream has its own sequence space. Keep the canonical boundary in
	// the private receipt so a point-in-time export can follow conversation lineage.
	data, _ := json.Marshal(struct {
		*plan.Ledger
		CanonicalSeq uint64 `json:"canonical_seq"`
	}{s.Plan, head})
	return append([]RunEvent{{Type: "agent.plan.updated", Data: data}}, s.Stream...)
}
