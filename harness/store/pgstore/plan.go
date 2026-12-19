package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func appendPlan(ctx context.Context, tx *sql.Tx, r contracts.Run, l *plan.Ledger) error {
	var prior int
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(revision),0) FROM session_plans WHERE session_id=$1 AND run_id=$2", r.SessionID, r.ID).Scan(&prior); err != nil {
		return pgError(err)
	}
	if err := contracts.ValidatePlanRevision(r, l, prior); err != nil {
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
