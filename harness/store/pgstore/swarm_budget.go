package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (p *Postgres) RecordSwarmBudget(ctx context.Context, claim contracts.Run, group string, payload json.RawMessage) error {
	if !contracts.ValidBudget(group, payload) {
		return api.ErrInvalid
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	r, err := pgLockLease(ctx, tx, claim)
	if err != nil {
		return err
	}
	if r.CheckpointStep != claim.CheckpointStep {
		return api.ErrConflict
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO swarm_budget_intents(group_id,parent_id,checkpoint_step,payload) VALUES($1,$2,$3,$4)
 ON CONFLICT(group_id) DO UPDATE SET payload=excluded.payload WHERE swarm_budget_intents.parent_id=excluded.parent_id AND swarm_budget_intents.checkpoint_step=excluded.checkpoint_step AND swarm_budget_intents.payload=excluded.payload`, group, r.ID, r.CheckpointStep, string(payload))
	if err != nil {
		return pgError(err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return api.ErrConflict
	}
	if err = pgCheckExpiry(ctx, tx, r.LeaseExpiresAt); err != nil {
		return err
	}
	return pgError(tx.Commit())
}

func (p *Postgres) PendingSwarmBudgets(ctx context.Context, limit int) ([]contracts.SwarmBudgetWork, error) {
	if limit < 1 || limit > 256 {
		return nil, api.ErrInvalid
	}
	lane := contracts.WorkerCompartment(ctx)
	rows, err := p.db.QueryContext(ctx, `WITH claim AS (
 SELECT j.ctid FROM swarm_budget_jobs j JOIN swarm_budget_intents i ON i.group_id=j.group_id JOIN agent_runs r ON r.id=i.parent_id
 WHERE `+pgWorkerScope+` AND (j.retry_at IS NULL OR j.retry_at<=statement_timestamp())
 ORDER BY coalesce(j.retry_at,j.queued_at),j.group_id,j.child_id LIMIT $4 FOR UPDATE OF j SKIP LOCKED
)
 UPDATE swarm_budget_jobs j SET retry_at=clock_timestamp()+interval '5 seconds' FROM claim,swarm_budget_intents i WHERE j.ctid=claim.ctid AND i.group_id=j.group_id RETURNING j.group_id,coalesce(j.child_id::text,''),i.payload`, lane.Class, lane.TenantID, lane.UserID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.SwarmBudgetWork
	for rows.Next() {
		var v contracts.SwarmBudgetWork
		if err := rows.Scan(&v.GroupID, &v.ChildRunID, &v.Payload); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func (p *Postgres) AckSwarmBudget(ctx context.Context, group, child string) error {
	if !contracts.ValidID(group) || child != "" && !contracts.ValidID(child) {
		return api.ErrInvalid
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Serialize final cleanup with the other child acknowledgments.
	lane := contracts.WorkerCompartment(ctx)
	var owned bool
	err = tx.QueryRowContext(ctx, `SELECT true FROM swarm_budget_intents i JOIN agent_runs r ON r.id=i.parent_id
		WHERE `+pgWorkerScope+` AND i.group_id=$4 FOR UPDATE OF i`, lane.Class, lane.TenantID, lane.UserID, group).Scan(&owned)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, "DELETE FROM swarm_budget_jobs WHERE group_id=$1 AND child_id IS NOT DISTINCT FROM NULLIF($2,'')::uuid", group, child)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n > 0 {
		_, err = tx.ExecContext(ctx, `DELETE FROM swarm_budget_intents i WHERE group_id=$1 AND NOT EXISTS(SELECT FROM swarm_budget_jobs WHERE group_id=i.group_id)
 AND NOT EXISTS(SELECT FROM swarm_members m JOIN agent_runs r ON r.id=m.child_run_id WHERE m.swarm_group_id=i.group_id AND r.status NOT IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL'))`, group)
		if err != nil {
			return fmt.Errorf("finish swarm allocation: %w", err)
		}
	}
	return tx.Commit()
}
