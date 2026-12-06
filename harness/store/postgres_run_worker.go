package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// A claimed row stays locked until its status event is published. Older
// nonterminal work blocks newer runs in the same session and queued siblings.
const pgDispatchUsage = `SELECT count(*) FILTER (WHERE status='RUNNING') AS active,
	count(*) FILTER (WHERE status='QUEUED' AND mode='immediate') AS reserved,
	count(*) FILTER (WHERE status='QUEUED' AND mode='queued') AS waiting
	FROM agent_runs r WHERE dispatch_limit IS NOT NULL AND status IN ('QUEUED','RUNNING') AND r.traffic_class=$1 AND ($1='LIVE' OR (` + pgWorkerScope + `))`

func (p *Postgres) ClaimRun(ctx context.Context, worker string, ttl time.Duration) (*Run, error) {
	if err := validWorker(worker, ttl); err != nil {
		return nil, err
	}
	if defcon.Current() >= defcon.SafeReadonly {
		return nil, nil
	}
	limit, err := maxCrashTakeovers(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var r Run
	level := defcon.Current()
	lane := workerCompartment(ctx)
	var tenantHash []byte
	err = tx.QueryRowContext(ctx, `WITH load AS (`+pgDispatchUsage+`) SELECT r.id,r.session_id,r.status,r.mode,COALESCE(r.dispatch_limit,0),
		r.lease_epoch,r.checkpoint_step,r.checkpoint_phase,r.crash_takeover_count,u.tenant_id,s.agent_id,r.origin FROM agent_runs r
		JOIN sessions s ON s.id=r.session_id JOIN users u ON u.id=r.user_id CROSS JOIN load
		WHERE s.status='ACTIVE' AND `+pgWorkerScope+` AND `+pgNotPending+` AND (r.status='QUEUED'
			OR (r.status='RUNNING' AND r.lease_expires_at<=clock_timestamp()))
		AND ($4 OR r.run_kind <> 'MEMORY_WEAVE' OR r.status='RUNNING'
			OR ($5 AND r.input @> '{"consolidate_memory":true}'))
		AND (r.dispatch_limit IS NULL OR r.dispatch_limit=0 OR r.status='RUNNING'
			OR (load.active<r.dispatch_limit AND (r.mode='immediate' OR load.active+load.reserved<r.dispatch_limit)))
		AND NOT EXISTS (SELECT 1 FROM agent_runs older JOIN sessions sibling ON sibling.id=older.session_id
			WHERE older.id<>r.id AND sibling.status='ACTIVE'
			AND (older.status='RUNNING' OR
				(ROW(older.run_kind='MEMORY_WEAVE',older.enqueue_no)<ROW(r.run_kind='MEMORY_WEAVE',r.enqueue_no)
				 AND NOT (r.status='RUNNING' AND r.run_kind='MEMORY_WEAVE')))
			AND older.status NOT IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL')
            AND NOT EXISTS(SELECT 1 FROM session_turn_queue q WHERE q.id=older.id AND q.status='PENDING')
			AND (older.session_id=r.session_id OR (r.mode='queued' AND older.mode='queued'
				AND NOT EXISTS (SELECT 1 FROM swarm_members sm WHERE sm.child_run_id IN (r.id,older.id))
				AND older.parent_session_id=r.parent_session_id)))
		ORDER BY (r.run_kind='MEMORY_WEAVE'),r.enqueue_no LIMIT 1 FOR NO KEY UPDATE OF r SKIP LOCKED`,
		lane.Class, lane.TenantID, lane.UserID, level < defcon.ShedLuxury, level < defcon.CoreSurvival).Scan(&r.ID, &r.SessionID, &r.Status, &r.Mode,
		&r.dispatchLimit, &r.LeaseEpoch, &r.CheckpointStep, &r.CheckpointPhase, &r.CrashTakeoverCount, &tenantHash, &r.agentID, &r.Origin)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, pgError(err)
	}
	if r.dispatchLimit > 0 && r.Status != RunRunning {
		// A new slot must have a consistent view of reservations across
		// replicas. Orphans already own their slot and take only a row lock.
		var scheduling bool
		if err := tx.QueryRowContext(ctx, "SELECT pg_try_advisory_xact_lock("+pgDispatchLockArgs+")", lane.DrillID, lane.TenantID+"."+lane.UserID).Scan(&scheduling); err != nil {
			return nil, pgError(err)
		}
		if !scheduling {
			return nil, nil
		}
		var active, reserved, waiting int
		if err := tx.QueryRowContext(ctx, pgDispatchUsage, lane.Class, lane.TenantID, lane.UserID).Scan(&active, &reserved, &waiting); err != nil {
			return nil, pgError(err)
		}
		if active >= r.dispatchLimit || (r.Mode == "queued" && active+reserved >= r.dispatchLimit) {
			return nil, nil
		}
	}
	// Serialize claims, quarantine and queue advancement with session admission.
	var sessionID string
	if err := tx.QueryRowContext(ctx, "SELECT id FROM sessions WHERE id=$1 AND status='ACTIVE' FOR UPDATE", r.SessionID).Scan(&sessionID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, pgError(err)
	}
	recovery := advanceClaim(&r, limit)
	_, err = tx.ExecContext(ctx, `UPDATE agent_runs SET status=$2,lease_epoch=$3,crash_takeover_count=$4,wake_at=NULL,
		lease_owner=CASE WHEN $2='RUNNING' THEN $5 END,
		lease_expires_at=CASE WHEN $2='RUNNING' THEN clock_timestamp()+$6::bigint*interval '1 microsecond' END,
		last_error=CASE WHEN $2='QUARANTINED_POISON_PILL' THEN $7 ELSE last_error END,updated_at=clock_timestamp()
		WHERE id=$1`, r.ID, r.Status, r.LeaseEpoch, r.CrashTakeoverCount, worker, ttl.Microseconds(), poisonPillError)
	if err != nil {
		return nil, pgError(err)
	}
	status := runStatusEvent(r)
	if recovery != "" {
		if err := pgRunEvent(ctx, tx, r, RunEvent{Type: recovery, Data: status.Data}); err != nil {
			return nil, err
		}
	}
	if err := pgRunEvent(ctx, tx, r, status); err != nil {
		return nil, err
	}
	if r.Status == RunQuarantined {
		if err := pgEndTurn(ctx, tx, r); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, pgError(err)
	}
	if r.Status == RunQuarantined {
		r.recordTerminal(ctx)
		logQuarantined(ctx, r, tenantHash)
		return nil, nil
	}
	// Loading a pathological checkpoint can itself kill the runtime. Commit
	// the new fence and crash count before fetching any input or tool payload.
	leased, err := scanRun(p.db.QueryRowContext(ctx, pgRuns+` WHERE r.id=$1 AND r.status='RUNNING' AND
		r.lease_epoch=$2 AND r.lease_owner=$3 AND r.lease_expires_at>clock_timestamp()`, r.ID, r.LeaseEpoch, worker))
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var text string
	err = p.db.QueryRowContext(ctx, "SELECT content FROM session_turn_queue WHERE id=$1 AND status='DISPATCHED'", leased.ID).Scan(&text)
	if err == nil {
		if err := applyQueuedText(&leased, text); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, pgError(err)
	}
	return &leased, nil
}

// The server clock is authoritative. Recheck at the end of a transaction as
// acquiring a session or journal row can take longer than the remaining TTL.
func pgCheckExpiry(ctx context.Context, tx *sql.Tx, expiry time.Time) error {
	var valid bool
	if err := tx.QueryRowContext(ctx, "SELECT clock_timestamp() < $1::timestamptz", expiry).Scan(&valid); err != nil {
		return pgError(err)
	}
	if !valid {
		return ErrStaleLeaseFence
	}
	return nil
}

func pgLockLease(ctx context.Context, tx *sql.Tx, claim Run) (Run, error) {
	if !mayWorkFor(ctx, claim.Owner) {
		return Run{}, ErrStaleLeaseFence
	}
	// Heartbeats, token deltas and memo receipts only need this fence. Avoid
	// transferring the run's model input and checkpoint on every write.
	if err := claim.Owner.Validate(); err != nil {
		return Run{}, err
	}
	if !validID(claim.ID) || !validID(claim.DotID) || !validID(claim.SessionID) || claim.LeaseOwner == "" {
		return Run{}, ErrStaleLeaseFence
	}
	locked := Run{ID: claim.ID, Owner: claim.Owner, SessionID: claim.SessionID, DotID: claim.DotID, Status: RunRunning, LeaseOwner: claim.LeaseOwner, LeaseEpoch: claim.LeaseEpoch}
	err := tx.QueryRowContext(ctx, `SELECT r.checkpoint_step,r.lease_expires_at,r.origin,r.run_kind,r.cached_prompt_tokens FROM agent_runs r
		JOIN users u ON u.id=r.user_id WHERE r.id=$1 AND u.tenant_id=$2 AND u.subject=$3 AND r.session_id=$4
		AND r.dot_id=$5 AND r.lease_owner=$6 AND r.lease_epoch=$7 AND r.status='RUNNING'
		FOR NO KEY UPDATE OF r`, claim.ID, tenantDigest(claim.Owner.TenantID), claim.Owner.UserID, claim.SessionID, claim.DotID, claim.LeaseOwner, claim.LeaseEpoch).Scan(&locked.CheckpointStep, &locked.LeaseExpiresAt, &locked.Origin, &locked.Kind, &locked.CachedPromptTokens)
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, ErrStaleLeaseFence
	}
	if err != nil {
		return Run{}, pgError(err)
	}
	if err := pgCheckExpiry(ctx, tx, locked.LeaseExpiresAt); err != nil {
		return Run{}, err
	}
	return locked, nil
}

func (p *Postgres) CheckRunLease(ctx context.Context, claim Run) error {
	if !mayWorkFor(ctx, claim.Owner) {
		return ErrStaleLeaseFence
	}
	// A single statement pins both identity and time to the same database view.
	var valid bool
	if err := claim.Owner.Validate(); err != nil {
		return err
	}
	if !validID(claim.ID) || !validID(claim.SessionID) || !validID(claim.DotID) || claim.LeaseOwner == "" {
		return ErrStaleLeaseFence
	}
	err := p.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM agent_runs r JOIN users u ON u.id=r.user_id
		JOIN sessions s ON s.id=r.session_id WHERE r.id=$1 AND u.tenant_id=$2 AND u.subject=$3
		AND r.session_id=$4 AND r.dot_id=$5 AND r.lease_owner=$6 AND r.lease_epoch=$7
		AND r.status='RUNNING' AND s.status='ACTIVE' AND r.lease_expires_at>clock_timestamp())`, claim.ID,
		tenantDigest(claim.Owner.TenantID), claim.Owner.UserID, claim.SessionID, claim.DotID, claim.LeaseOwner, claim.LeaseEpoch).Scan(&valid)
	if err != nil {
		return pgError(err)
	}
	if !valid {
		return ErrStaleLeaseFence
	}
	return nil
}

// The runtime commits this intent before sending an acquire to computerd.
// Later claims can then re-pin the workspace before entering the model.
func (p *Postgres) MarkPersonalComputerUsed(ctx context.Context, claim Run) error {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	locked, err := pgLockLease(ctx, tx, claim)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE agent_runs SET personal_computer_used=true,updated_at=clock_timestamp()
		WHERE id=$1 AND NOT personal_computer_used`, locked.ID); err != nil {
		return pgError(err)
	}
	if err := pgCheckExpiry(ctx, tx, locked.LeaseExpiresAt); err != nil {
		return err
	}
	return pgError(tx.Commit())
}

func (p *Postgres) RenewRunLease(ctx context.Context, claim Run, ttl time.Duration) error {
	if err := validWorker(claim.LeaseOwner, ttl); err != nil {
		return err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	locked, err := pgLockLease(ctx, tx, claim)
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE agent_runs SET
		lease_expires_at=clock_timestamp()+$2::bigint*interval '1 microsecond',updated_at=clock_timestamp()
		WHERE id=$1 AND lease_expires_at>clock_timestamp()`, locked.ID, ttl.Microseconds())
	if err != nil {
		return pgError(err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows != 1 {
		return ErrStaleLeaseFence
	}
	return pgError(tx.Commit())
}

func (p *Postgres) ReleaseRunLease(ctx context.Context, claim Run) error {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	locked, err := pgLockLease(ctx, tx, claim)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE agent_runs SET status='QUEUED',lease_owner=NULL,lease_expires_at=NULL,
		updated_at=clock_timestamp() WHERE id=$1`, locked.ID)
	if err != nil {
		return pgError(err)
	}
	_, err = pgCommitWorkerStatus(ctx, tx, locked)
	return err
}

func (p *Postgres) AppendRunEvent(ctx context.Context, claim Run, event RunEvent) error {
	if err := validRunEvent(event); err != nil {
		return err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	locked, err := pgLockLease(ctx, tx, claim)
	if err != nil {
		return err
	}
	if err := pgRunEvent(ctx, tx, locked, event); err != nil {
		return err
	}
	if err := pgCheckExpiry(ctx, tx, locked.LeaseExpiresAt); err != nil {
		return err
	}
	return pgError(tx.Commit())
}

func (p *Postgres) CommitRunStep(ctx context.Context, claim Run, step RunStep) (out Run, failure error) {
	defer func() { telemetry.RecordCanonicalWriteFailure(ctx, claim.Owner, failure) }()
	if err := validStep(step); err != nil {
		return Run{}, err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return Run{}, err
	}
	defer tx.Rollback()
	locked, err := pgLockLease(ctx, tx, claim)
	if err != nil {
		return Run{}, err
	}
	if locked.CheckpointStep != claim.CheckpointStep {
		return Run{}, api.ErrConflict
	}
	if err := locked.checkPrivateStep(step); err != nil {
		return Run{}, err
	}
	session, err := pgSession(ctx, tx, locked.Owner, locked.SessionID, " FOR UPDATE")
	if err != nil {
		return Run{}, err
	}
	if err := pgCheckExpiry(ctx, tx, locked.LeaseExpiresAt); err != nil {
		return Run{}, err
	}
	if (len(step.Events) > 0 || step.WorkspaceCheckpoint != nil) && session.LastSeq != step.ExpectedHead {
		return Run{}, api.ErrConflict
	}
	if step.ExpectedLineageRevision != nil && session.LineageRevision != *step.ExpectedLineageRevision {
		return Run{}, api.ErrConflict
	}
	if step.BrowserTraceIncomplete || len(step.BrowserActions) != 0 || len(step.WorkflowReceipts) != 0 {
		if err := pgSaveBrowserEvidence(ctx, tx, locked, session, step); err != nil {
			return Run{}, err
		}
	}
	workspaceHead := session.ActiveHead()
	for _, raw := range step.Events {
		event, err := bindRunEvent(locked, raw)
		if err != nil {
			return Run{}, err
		}
		stored, err := pgAppendInTx(ctx, tx, session, event, session.LastSeq)
		if err != nil {
			return Run{}, err
		}
		if stored.Seq > session.LastSeq {
			if err := locked.addCachedTokens(stored.CachedPromptTokens); err != nil {
				return Run{}, err
			}
			if session.ActiveHeadSeqNo != nil {
				session.ActiveHeadSeqNo = nil
				session.LineageRevision++
			}
			session.LastSeq = stored.Seq
			workspaceHead = stored.Seq
			if stored.Modality == api.Summary {
				session.LatestSummaryEventID = stored.ID
			}
		}
	}
	if cp := step.WorkspaceCheckpoint; cp != nil {
		if err := validateRunWorkspaceCheckpoint(locked, step, workspaceHead); err != nil {
			return Run{}, err
		}
		if err := pgSaveWorkspaceCheckpoint(ctx, tx, locked.Owner, *cp); err != nil {
			return Run{}, err
		}
	}
	if step.Plan != nil {
		if err := appendPlan(ctx, tx, locked, step.Plan); err != nil {
			return Run{}, err
		}
	}
	if j := step.PendingMediaJob; j != nil {
		if !validMediaJob(*j, locked, step) {
			return Run{}, api.ErrInvalid
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO pending_media_jobs(operation_key,run_id,session_id,tenant_subject,user_subject,agent_id,agent_version,tool_call_id,step_no,provider_route,provider_job_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, j.Operation, j.RunID, j.SessionID, j.Owner.TenantID, j.Owner.UserID, j.AgentID, j.AgentVersion, j.ToolCallID, j.StepNo, j.Route, j.ProviderJobID)
		if err != nil {
			return Run{}, pgError(err)
		}
	}
	for _, event := range step.planEvents(workspaceHead) {
		if err := pgRunEvent(ctx, tx, locked, event); err != nil {
			return Run{}, err
		}
	}
	locked.agentID, locked.ParentSessionID = session.AgentID, session.ParentSessionID
	if err := pgSwarmOutput(ctx, tx, locked, step); err != nil {
		return Run{}, err
	}
	var checkpoint, wake any
	if len(step.Checkpoint) > 0 {
		checkpoint = string(step.Checkpoint)
	}
	if !step.WakeAt.IsZero() {
		wake = step.WakeAt
	}
	phase, version := runCheckpointMetadata(step.Checkpoint)
	_, err = tx.ExecContext(ctx, `UPDATE agent_runs SET status=$2,checkpoint=$3::jsonb,checkpoint_phase=$7,checkpoint_step=checkpoint_step+1,
		pending_remote_job_id=NULLIF($4,''),wake_at=$5,last_error=$6,cached_prompt_tokens=$8,agent_version=coalesce(nullif($9::integer,0),agent_version),
		lease_owner=CASE WHEN $2='RUNNING' THEN lease_owner END,
		lease_expires_at=CASE WHEN $2='RUNNING' THEN lease_expires_at END,
		updated_at=clock_timestamp() WHERE id=$1`,
		locked.ID, step.Status, checkpoint, step.PendingRemoteJobID, wake, step.LastError, phase, locked.CachedPromptTokens, version)
	if err != nil {
		return Run{}, pgError(err)
	}
	return pgCommitWorkerStatus(ctx, tx, locked)
}

func pgCommitWorkerStatus(ctx context.Context, tx *sql.Tx, previous Run) (Run, error) {
	updated, err := pgRunByID(ctx, tx, previous.ID)
	if err != nil {
		return Run{}, err
	}
	if err := pgRunEvent(ctx, tx, updated, runStatusEvent(updated)); err != nil {
		return Run{}, err
	}
	if terminalRun(updated.Status) {
		if err := pgEndTurn(ctx, tx, updated); err != nil {
			return Run{}, err
		}
	}
	if err := pgCheckExpiry(ctx, tx, previous.LeaseExpiresAt); err != nil {
		return Run{}, err
	}
	if err := tx.Commit(); err != nil {
		return Run{}, pgError(err)
	}
	updated.recordTerminal(ctx)
	return updated, nil
}
