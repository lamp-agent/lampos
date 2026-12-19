package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

func (p *Postgres) IsSwarmMember(ctx context.Context, o api.Scope, run string) (bool, error) {
	if o.Validate() != nil || !contracts.ValidID(run) {
		return false, api.ErrInvalid
	}
	var ok bool
	err := p.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM swarm_members m JOIN agent_runs r ON r.id=m.child_run_id JOIN users u ON u.id=r.user_id WHERE r.id=$1 AND u.tenant_id=$2 AND u.subject=$3)`, run, contracts.TenantDigest(o.TenantID), o.UserID).Scan(&ok)
	return ok, err
}

// StartSwarm uses the same session creation, admission limits, and current
// delegation checks as single-child spawning. No partial group is visible.
func (p *Postgres) StartSwarm(ctx context.Context, parent contracts.Run, q contracts.SwarmRequest) error {
	if err := defcon.CheckWrite(); err != nil {
		return err
	}
	if err := q.Validate(parent, defcon.Current().Fanout(64)); err != nil {
		return err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	locked, err := pgLockLease(ctx, tx, parent)
	if err != nil {
		return err
	}
	if parent.CheckpointStep != locked.CheckpointStep {
		return api.ErrConflict
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO swarm_groups(id,parent_run_id,parent_session_id,parent_step_no,parent_tool_call_id,join_policy,quorum_count,timeout_at,status)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,'RUNNING')`, q.GroupID, parent.ID, parent.SessionID, parent.CheckpointStep, q.ToolCallID, q.Policy, q.Quorum, q.TimeoutAt)
	if err != nil {
		return pgError(err)
	}
	// Match the single-child lock order: IDs, pool admission, registry bindings.
	ids := make([]string, 0, len(q.Children))
	for _, c := range q.Children {
		ids = append(ids, c.Run.ID)
	}
	slices.Sort(ids)
	for _, id := range ids {
		if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(1279348049,hashtext($1))", id); err != nil {
			return err
		}
	}
	limits, err := contracts.ChildLimits(ctx)
	if err != nil {
		return err
	}
	if _, err = pgLockDispatch(ctx, tx, parent.Owner.TenantID, limits, false); err != nil {
		return err
	}
	room, err := pgSession(ctx, tx, parent.Owner, parent.SessionID, " FOR SHARE")
	if err != nil {
		return err
	}
	source, err := pgSelectAgent(ctx, tx, parent.Owner, room.AgentID)
	if err != nil {
		return err
	}
	// Re-read after the definition lock fences concurrent publish or rollback.
	room, err = pgSession(ctx, tx, parent.Owner, parent.SessionID, "")
	if err != nil {
		return err
	}
	if room.AgentVersion != q.ParentVersion() {
		return api.ErrConflict
	}
	ctx = contracts.WithRunFence(ctx, parent)
	for i, c := range q.Children {
		var active, behavior []byte
		err = tx.QueryRowContext(ctx, `SELECT active.handoff_agent_ids,behavior.handoff_agent_ids FROM session_events e JOIN sessions s ON s.id=e.session_id JOIN agent_versions behavior ON behavior.agent_id=s.agent_id AND behavior.version=$3
 JOIN agent_versions active ON active.agent_id=s.agent_id AND active.version=$4 WHERE e.id=$1 AND s.id=$2 AND e.role='user'`, c.Session.SpawnedFromEventID, parent.SessionID, q.ParentVersion(), source.version).Scan(&active, &behavior)
		if errors.Is(err, sql.ErrNoRows) {
			return api.ErrForbidden
		}
		if err != nil {
			return pgError(err)
		}
		if !grantedByBoth(active, behavior, c.Session) {
			return api.ErrForbidden
		}
		if _, err = p.createRunTx(ctx, tx, &c.Session, c.Run); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO swarm_members(swarm_group_id,position,task_key,child_run_id,child_session_id,target_agent_id,max_token_budget)
   VALUES($1,$2,$3,$4,$5,$6,$7)`, q.GroupID, i, c.TaskKey, c.Run.ID, c.Session.ID, c.Session.AgentID, c.MaxTokens)
		if err != nil {
			return pgError(err)
		}
	}
	phase, version := contracts.RunCheckpointMetadata(q.Checkpoint)
	_, err = tx.ExecContext(ctx, `UPDATE agent_runs SET status='WAITING_SUBAGENTS',lease_owner=NULL,lease_expires_at=NULL,checkpoint_step=checkpoint_step+1,checkpoint=$2,checkpoint_phase=$3,agent_version=coalesce(nullif($4::integer,0),agent_version),updated_at=clock_timestamp() WHERE id=$1`, parent.ID, string(q.Checkpoint), phase, version)
	if err != nil {
		return pgError(err)
	}
	updated, err := pgRunByID(ctx, tx, parent.ID)
	if err != nil {
		return err
	}
	if err = pgRunEvent(ctx, tx, updated, contracts.RunStatusEvent(updated)); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `SELECT lamp_swarm_event(parent_session_id,parent_run_id,'swarm.updated',lamp_swarm_snapshot(g)) FROM swarm_groups g WHERE id=$1`, q.GroupID)
	if err != nil {
		return err
	}
	if err = pgCheckExpiry(ctx, tx, locked.LeaseExpiresAt); err != nil {
		return err
	}
	return pgError(tx.Commit())
}

func pgSwarmOutput(ctx context.Context, tx *sql.Tx, r contracts.Run, s contracts.RunStep) error {
	if err := contracts.ValidateSwarmOutput(s); err != nil {
		return err
	}
	if s.DelegatedSummaryChars != 0 || s.DelegatedDetailBytes != 0 {
		if !api.IsSystemAgentID(r.AgentID()) || r.ParentSessionID == "" {
			return api.ErrInvalid
		}
		res, err := tx.ExecContext(ctx, "UPDATE agent_runs SET returned_summary_chars=$2,offloaded_artifact_bytes=$3 WHERE id=$1 AND NOT EXISTS(SELECT FROM swarm_members WHERE child_run_id=$1)", r.ID, s.DelegatedSummaryChars, s.DelegatedDetailBytes)
		if err != nil {
			return pgError(err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return api.ErrInvalid
		}
		return nil
	}
	if s.SwarmSummary == "" && s.SwarmDetailURI == "" {
		return nil
	}
	if !contracts.TerminalRun(s.Status) {
		return api.ErrInvalid
	}
	res, err := tx.ExecContext(ctx, "UPDATE swarm_members SET summary_text=$2,detail_artifact_uri=$3 WHERE child_run_id=$1", r.ID, s.SwarmSummary, s.SwarmDetailURI)
	if err != nil {
		return pgError(err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return api.ErrInvalid
	}
	_, err = tx.ExecContext(ctx, "UPDATE agent_runs SET returned_summary_chars=char_length($2),offloaded_artifact_bytes=$3 WHERE id=$1", r.ID, s.SwarmSummary, s.SwarmDetailBytes)
	return pgError(err)
}

func (p *Postgres) ExpireSwarms(ctx context.Context, limit int) (int, error) {
	var n int
	lane := contracts.WorkerCompartment(ctx)
	err := p.db.QueryRowContext(ctx, "SELECT lamp_expire_swarms($1,$2,$3,$4)", limit, lane.Class, lane.TenantID, lane.UserID).Scan(&n)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return n, err
}
