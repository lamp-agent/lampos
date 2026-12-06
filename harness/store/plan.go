package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/plan"
)

func validatePlanRevision(r Run, l *plan.Ledger, prior int) error {
	if l.RunID != r.ID || l.SessionID != r.SessionID || r.Origin == OriginMemoryWeave || r.Origin == OriginProactiveCron || r.Origin == OriginProactiveEventBatch {
		return api.ErrInvalid
	}
	if l.Revision != prior+1 {
		return api.ErrConflict
	}
	return l.Validate()
}

func copyPlan(l *plan.Ledger) plan.Ledger {
	copy := *l
	copy.Items = slices.Clone(l.Items)
	return copy
}

func appendPlan(ctx context.Context, tx *sql.Tx, r Run, l *plan.Ledger) error {
	var prior int
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(revision),0) FROM session_plans WHERE session_id=$1 AND run_id=$2", r.SessionID, r.ID).Scan(&prior); err != nil {
		return pgError(err)
	}
	if err := validatePlanRevision(r, l, prior); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO session_plans(session_id,run_id,revision,goal) VALUES($1,$2,$3,$4)", r.SessionID, r.ID, l.Revision, l.Goal); err != nil {
		return pgError(err)
	}
	items, _ := json.Marshal(l.Items)
	_, err := tx.ExecContext(ctx, `INSERT INTO session_plan_items(session_id,run_id,revision,item_id,position,title,status,required,assigned_agent_id,acceptance_criteria,outcome_note)
 SELECT $1,$2,$3,item_id,position,title,status,required,assigned_agent_id,COALESCE(acceptance_criteria,''),COALESCE(outcome_note,'')
 FROM jsonb_to_recordset($4::jsonb) AS i(item_id text,position integer,title text,status text,required boolean,assigned_agent_id text,acceptance_criteria text,outcome_note text)`, r.SessionID, r.ID, l.Revision, string(items))
	return pgError(err)
}

func (s RunStep) planEvents(head uint64) []RunEvent {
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
