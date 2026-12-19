package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (p *Postgres) LatestPlan(ctx context.Context, owner api.Scope, sessionID, runID string) (*plan.Ledger, error) {
	if err := owner.Validate(); err != nil {
		return nil, api.ErrInvalid
	}
	if !contracts.ValidID(sessionID) || (runID != "" && !contracts.ValidID(runID)) {
		return nil, contracts.ErrNotFound
	}
	digest := contracts.TenantDigest(owner.TenantID)
	var exists int
	if err := p.db.QueryRowContext(ctx, `SELECT 1 FROM sessions WHERE id=$3 AND dot_id=(`+pgOwnedDot+`)`, digest, owner.UserID, sessionID).Scan(&exists); errors.Is(err, sql.ErrNoRows) {
		return nil, contracts.ErrNotFound
	} else if err != nil {
		return nil, pgError(err)
	}
	if runID != "" {
		if err := p.db.QueryRowContext(ctx, `SELECT 1 FROM agent_runs WHERE id=$4 AND session_id=$3 AND dot_id=(`+pgOwnedDot+`)`, digest, owner.UserID, sessionID, runID).Scan(&exists); errors.Is(err, sql.ErrNoRows) {
			return nil, contracts.ErrNotFound
		} else if err != nil {
			return nil, pgError(err)
		}
	}
	var l plan.Ledger
	err := p.db.QueryRowContext(ctx, `SELECT p.session_id::text,p.run_id::text,p.revision,p.goal
 FROM session_plans p JOIN agent_runs r ON r.session_id=p.session_id AND r.id=p.run_id
 WHERE p.session_id=$1 AND r.dot_id=(SELECT d.id FROM dots d JOIN users u ON u.id=d.user_id WHERE u.tenant_id=$2 AND u.subject=$3 AND NOT u.erasing)
 AND ($4='' OR p.run_id=NULLIF($4,'')::uuid)
 ORDER BY r.created_at DESC,r.id DESC,p.revision DESC LIMIT 1`, sessionID, digest, owner.UserID, runID).Scan(&l.SessionID, &l.RunID, &l.Revision, &l.Goal)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, pgError(err)
	}
	rows, err := p.db.QueryContext(ctx, `SELECT item_id,position,title,status,required,COALESCE(assigned_agent_id,''),acceptance_criteria,outcome_note
 FROM session_plan_items WHERE session_id=$1 AND run_id=$2 AND revision=$3 ORDER BY position`, l.SessionID, l.RunID, l.Revision)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	for rows.Next() {
		var it plan.Item
		if err := rows.Scan(&it.ID, &it.Position, &it.Title, &it.Status, &it.Required, &it.AssignedAgent, &it.Criteria, &it.Note); err != nil {
			return nil, pgError(err)
		}
		l.Items = append(l.Items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, pgError(err)
	}
	return &l, nil
}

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
