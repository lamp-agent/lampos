package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lib/pq"
)

const pgClearReplay = `CASE WHEN jsonb_typeof(checkpoint)='object' THEN checkpoint - 'opaque_reasoning' ELSE checkpoint END`

// Load is advisory until rechecked under the admission lock. Prefer recovery,
// then foreground work from less busy tenants. Keep enqueue order for ties.
const pgClaimCandidate = `WITH load AS (
		SELECT r.tenant_subject,` + pgDispatchCounts + ` FROM agent_runs r
		WHERE ` + pgDispatchScope + ` GROUP BY r.tenant_subject
	), fleet AS (
		SELECT coalesce(sum(active),0) AS active, coalesce(sum(reserved),0) AS reserved FROM load WHERE $7::integer>0
	) SELECT r.id,r.session_id,r.status,r.mode,COALESCE(r.dispatch_limit,0),
		r.lease_epoch,r.checkpoint_step,r.checkpoint_phase,r.crash_takeover_count,u.tenant_id,s.agent_id,r.origin,r.tenant_subject
		FROM agent_runs r JOIN sessions s ON s.id=r.session_id JOIN users u ON u.id=r.user_id
		LEFT JOIN load ON load.tenant_subject=r.tenant_subject CROSS JOIN fleet
		WHERE s.status='ACTIVE' AND ` + pgWorkerScope + ` AND ` + pgNotPending + ` AND (r.status='QUEUED'
			OR (r.status='RUNNING' AND r.lease_expires_at<=clock_timestamp()))
		AND CASE WHEN jsonb_typeof(r.checkpoint->'checkpoint_version')='number'
			THEN r.checkpoint->'checkpoint_version' <= to_jsonb($9::integer)
				OR (r.checkpoint->'checkpoint_version'=to_jsonb($10::integer)
					AND r.origin='PROACTIVE_EVENT_BATCH' AND r.input @> '{"analysis_only":true}')
			ELSE true END
		AND ($4 OR r.run_kind <> 'MEMORY_WEAVE' OR r.status='RUNNING'
			OR ($5 AND r.input @> '{"consolidate_memory":true}'))
		AND (r.dispatch_limit IS NULL OR r.dispatch_limit=0 OR r.status='RUNNING'
			OR (r.tenant_subject <> ALL($8::bytea[])
				AND load.active + CASE WHEN r.mode='queued' THEN load.reserved ELSE 0 END < least(r.dispatch_limit,nullif($6::integer,0))
				AND ($7=0 OR fleet.active + CASE WHEN r.mode='queued' THEN fleet.reserved ELSE 0 END < $7)))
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
		ORDER BY (r.status<>'RUNNING'),(r.run_kind='MEMORY_WEAVE'),coalesce(load.active,0),r.enqueue_no
		LIMIT 1 FOR NO KEY UPDATE OF r SKIP LOCKED`

func pgClaimSlot(ctx context.Context, tx *sql.Tx) (contracts.Run, []byte, error) {
	limits, err := contracts.ChildLimits(ctx)
	if err != nil {
		return contracts.Run{}, nil, err
	}
	level, lane := defcon.Current(), contracts.WorkerCompartment(ctx)
	// Don't stall unrelated tenants behind a busy admission. Bound the
	// number of candidate rows locked by a single polling transaction.
	skipped := pq.ByteaArray{}
	for len(skipped) < 4 {
		var r contracts.Run
		var tenantHash, tenant []byte
		err := tx.QueryRowContext(ctx, pgClaimCandidate, lane.Class, lane.TenantID, lane.UserID,
			level < defcon.ShedLuxury, level < defcon.CoreSurvival, limits.Workers, limits.Cluster, skipped,
			contracts.MaxRunCheckpointVersion, api.BriefingCheckpointVersion).
			Scan(&r.ID, &r.SessionID, &r.Status, &r.Mode, &r.DispatchLimit, &r.LeaseEpoch,
				&r.CheckpointStep, &r.CheckpointPhase, &r.CrashTakeoverCount, &tenantHash, &r.BoundAgentID, &r.Origin, &tenant)
		if errors.Is(err, sql.ErrNoRows) {
			break
		}
		if err != nil {
			return contracts.Run{}, nil, pgError(err)
		}
		if r.DispatchLimit == 0 || r.Status == contracts.RunRunning {
			return r, tenantHash, nil
		}
		ok, err := pgLockDispatch(ctx, tx, string(tenant), limits, true)
		if err != nil {
			return contracts.Run{}, nil, err
		}
		if ok {
			load, err := pgDispatchLoad(ctx, tx, string(tenant), limits)
			if err != nil {
				return contracts.Run{}, nil, err
			}
			if load.Claim(r.Mode, r.DispatchLimit, limits) {
				return r, tenantHash, nil
			}
		}
		skipped = append(skipped, tenant)
	}
	return contracts.Run{}, nil, nil
}

// A claimed row stays locked until its status event is published. Older
// nonterminal work blocks newer runs in the same session and queued siblings.
func (p *Postgres) ClaimRun(ctx context.Context, worker string, ttl time.Duration) (*contracts.Run, error) {
	if err := contracts.ValidWorker(worker, ttl); err != nil {
		return nil, err
	}
	if defcon.Current() >= defcon.SafeReadonly {
		return nil, nil
	}
	limit, err := contracts.MaxCrashTakeovers(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	r, tenantHash, err := pgClaimSlot(ctx, tx)
	if err != nil || r.ID == "" {
		return nil, err
	}
	// Serialize claims, quarantine and queue advancement with session admission.
	var sessionID string
	if err := tx.QueryRowContext(ctx, "SELECT id FROM sessions WHERE id=$1 AND status='ACTIVE' FOR UPDATE", r.SessionID).Scan(&sessionID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, pgError(err)
	}
	recovery := contracts.AdvanceClaim(&r, limit)
	_, err = tx.ExecContext(ctx, `UPDATE agent_runs SET status=$2,lease_epoch=$3,crash_takeover_count=$4,wake_at=NULL,
		canary_baseline_epoch=CASE WHEN canary_baseline_epoch IS NOT NULL AND $2='RUNNING' THEN $3 ELSE canary_baseline_epoch END,
		checkpoint=CASE WHEN $2='QUARANTINED_POISON_PILL' THEN `+pgClearReplay+` ELSE checkpoint END,
		lease_owner=CASE WHEN $2='RUNNING' THEN $5 END,
		lease_expires_at=CASE WHEN $2='RUNNING' THEN clock_timestamp()+$6::bigint*interval '1 microsecond' END,
		last_error=CASE WHEN $2='QUARANTINED_POISON_PILL' THEN $7 ELSE last_error END,updated_at=clock_timestamp()
		WHERE id=$1`, r.ID, r.Status, r.LeaseEpoch, r.CrashTakeoverCount, worker, ttl.Microseconds(), contracts.PoisonPillError)
	if err != nil {
		return nil, pgError(err)
	}
	status := contracts.RunStatusEvent(r)
	if recovery != "" {
		if err := pgRunEvent(ctx, tx, r, contracts.RunEvent{Type: recovery, Data: status.Data}); err != nil {
			return nil, err
		}
	}
	seq, err := pgRunEventSeq(ctx, tx, r, status)
	if err != nil {
		return nil, err
	}
	if r.Status == contracts.RunQuarantined {
		if err := pgEndTurn(ctx, tx, r); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, pgError(err)
	}
	p.runCommitted(ctx, r, seq)
	if r.Status == contracts.RunQuarantined {
		recordTerminal(ctx, r)
		if contracts.LiveAccounting(r.Owner) {
			slog.ErrorContext(ctx, "durable run quarantined after repeated lease expiry", r.QuarantineAttrs(tenantHash)...)
		}
		return nil, nil
	}
	// Loading a pathological checkpoint can itself kill the runtime. Commit
	// the new fence and crash count before fetching any input or tool payload.
	leased, err := scanRun(p.db.QueryRowContext(ctx, pgRuns+` WHERE r.id=$1 AND r.status='RUNNING' AND
		r.lease_epoch=$2 AND r.lease_owner=$3 AND r.lease_expires_at>clock_timestamp()`, r.ID, r.LeaseEpoch, worker))
	if errors.Is(err, contracts.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var text string
	err = p.db.QueryRowContext(ctx, "SELECT content FROM session_turn_queue WHERE id=$1 AND status='DISPATCHED'", leased.ID).Scan(&text)
	if err == nil {
		if err := contracts.ApplyQueuedText(&leased, text); err != nil {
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
		return contracts.ErrStaleLeaseFence
	}
	return nil
}

func pgLockLease(ctx context.Context, tx *sql.Tx, claim contracts.Run) (contracts.Run, error) {
	if !contracts.MayWorkFor(ctx, claim.Owner) {
		return contracts.Run{}, contracts.ErrStaleLeaseFence
	}
	// Heartbeats, token deltas and memo receipts only need this fence. Avoid
	// transferring the run's model input and checkpoint on every write.
	if err := claim.Owner.Validate(); err != nil {
		return contracts.Run{}, err
	}
	if !contracts.ValidID(claim.ID) || !contracts.ValidID(claim.DotID) || !contracts.ValidID(claim.SessionID) || claim.LeaseOwner == "" {
		return contracts.Run{}, contracts.ErrStaleLeaseFence
	}
	locked := contracts.Run{ID: claim.ID, Owner: claim.Owner, SessionID: claim.SessionID, DotID: claim.DotID, Status: contracts.RunRunning, LeaseOwner: claim.LeaseOwner, LeaseEpoch: claim.LeaseEpoch}
	err := tx.QueryRowContext(ctx, `SELECT r.checkpoint_step,r.lease_expires_at,r.origin,r.run_kind,r.cached_prompt_tokens FROM agent_runs r
		JOIN users u ON u.id=r.user_id WHERE r.id=$1 AND u.tenant_id=$2 AND u.subject=$3 AND r.session_id=$4
		AND r.dot_id=$5 AND r.lease_owner=$6 AND r.lease_epoch=$7 AND r.status='RUNNING'
		FOR NO KEY UPDATE OF r`, claim.ID, contracts.TenantDigest(claim.Owner.TenantID), claim.Owner.UserID, claim.SessionID, claim.DotID, claim.LeaseOwner, claim.LeaseEpoch).Scan(&locked.CheckpointStep, &locked.LeaseExpiresAt, &locked.Origin, &locked.Kind, &locked.CachedPromptTokens)
	if errors.Is(err, sql.ErrNoRows) {
		return contracts.Run{}, contracts.ErrStaleLeaseFence
	}
	if err != nil {
		return contracts.Run{}, pgError(err)
	}
	if err := pgCheckExpiry(ctx, tx, locked.LeaseExpiresAt); err != nil {
		return contracts.Run{}, err
	}
	return locked, nil
}

func (p *Postgres) CheckRunLease(ctx context.Context, claim contracts.Run) error {
	if !contracts.MayWorkFor(ctx, claim.Owner) {
		return contracts.ErrStaleLeaseFence
	}
	// A single statement pins both identity and time to the same database view.
	var valid bool
	if err := claim.Owner.Validate(); err != nil {
		return err
	}
	if !contracts.ValidID(claim.ID) || !contracts.ValidID(claim.SessionID) || !contracts.ValidID(claim.DotID) || claim.LeaseOwner == "" {
		return contracts.ErrStaleLeaseFence
	}
	err := p.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM agent_runs r JOIN users u ON u.id=r.user_id
		JOIN sessions s ON s.id=r.session_id WHERE r.id=$1 AND u.tenant_id=$2 AND u.subject=$3
		AND r.session_id=$4 AND r.dot_id=$5 AND r.lease_owner=$6 AND r.lease_epoch=$7
		AND r.status='RUNNING' AND s.status='ACTIVE' AND r.lease_expires_at>clock_timestamp())`, claim.ID,
		contracts.TenantDigest(claim.Owner.TenantID), claim.Owner.UserID, claim.SessionID, claim.DotID, claim.LeaseOwner, claim.LeaseEpoch).Scan(&valid)
	if err != nil {
		return pgError(err)
	}
	if !valid {
		return contracts.ErrStaleLeaseFence
	}
	return nil
}

// The runtime commits this intent before sending an acquire to computerd.
// Later claims can then re-pin the workspace before entering the model.
func (p *Postgres) MarkPersonalComputerUsed(ctx context.Context, claim contracts.Run) error {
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

func (p *Postgres) RenewRunLease(ctx context.Context, claim contracts.Run, ttl time.Duration) error {
	if err := contracts.ValidWorker(claim.LeaseOwner, ttl); err != nil {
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
		return contracts.ErrStaleLeaseFence
	}
	return pgError(tx.Commit())
}

func (p *Postgres) ReleaseRunLease(ctx context.Context, claim contracts.Run) error {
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
	_, err = p.pgCommitWorkerStatus(ctx, tx, locked)
	return err
}

func (p *Postgres) AppendRunEvent(ctx context.Context, claim contracts.Run, event contracts.RunEvent) error {
	return p.AppendRunEvents(ctx, claim, []contracts.RunEvent{event})
}

func (p *Postgres) AppendRunEvents(ctx context.Context, claim contracts.Run, events []contracts.RunEvent) error {
	if err := contracts.ValidRunEvents(events); err != nil {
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
	var seq uint64
	for _, event := range events {
		seq, err = pgRunEventSeq(ctx, tx, locked, event)
		if err != nil {
			return err
		}
	}
	if err := pgCheckExpiry(ctx, tx, locked.LeaseExpiresAt); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return pgError(err)
	}
	p.runCommitted(ctx, locked, seq)
	return nil
}

func (p *Postgres) CommitRunStep(ctx context.Context, claim contracts.Run, step contracts.RunStep) (out contracts.Run, failure error) {
	defer func() { telemetry.RecordCanonicalWriteFailure(ctx, claim.Owner, failure) }()
	if err := contracts.ValidStep(step); err != nil {
		return contracts.Run{}, err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return contracts.Run{}, err
	}
	defer tx.Rollback()
	locked, err := pgLockLease(ctx, tx, claim)
	if err != nil {
		return contracts.Run{}, err
	}
	if locked.CheckpointStep != claim.CheckpointStep {
		return contracts.Run{}, api.ErrConflict
	}
	if err := locked.CheckPrivateStep(step); err != nil {
		return contracts.Run{}, err
	}
	session, err := pgSession(ctx, tx, locked.Owner, locked.SessionID, " FOR UPDATE")
	if err != nil {
		return contracts.Run{}, err
	}
	if err := pgCheckExpiry(ctx, tx, locked.LeaseExpiresAt); err != nil {
		return contracts.Run{}, err
	}
	if (len(step.Events) > 0 || step.WorkspaceCheckpoint != nil || step.InboxItem != nil || step.CalendarObservation != nil) && session.LastSeq != step.ExpectedHead {
		return contracts.Run{}, api.ErrConflict
	}
	if step.ExpectedLineageRevision != nil && session.LineageRevision != *step.ExpectedLineageRevision {
		return contracts.Run{}, api.ErrConflict
	}
	if step.CalendarObservation != nil {
		if err := pgCalendarObservation(ctx, tx, locked, session, step); err != nil {
			return contracts.Run{}, err
		}
	}
	if step.CalendarOutcome != "" {
		if err := pgCalendarResult(ctx, tx, locked, step.CalendarOutcome); err != nil {
			return contracts.Run{}, err
		}
	}
	if step.InboxItem != nil {
		if locked.Origin == contracts.OriginProactiveCron {
			if err := pgLockSnapshotPublication(ctx, tx, locked); err != nil {
				return contracts.Run{}, err
			}
		}
		if refs := step.InboxItem.SourceEvents; locked.Origin == contracts.OriginProactiveEventBatch && len(refs) == 1 && pulse.IsGitHubNotificationID(refs[0]) {
			if err := pgLockGitHubNotification(ctx, tx, locked, *step.InboxItem); err != nil {
				return contracts.Run{}, err
			}
		}
		item, err := contracts.PrepareInboxItem(locked, session, step)
		if err != nil {
			return contracts.Run{}, err
		}
		if err := pgInsertInbox(ctx, tx, locked.Owner, item); err != nil {
			return contracts.Run{}, err
		}
	}
	if step.BrowserTraceIncomplete || len(step.BrowserActions) != 0 || len(step.WorkflowReceipts) != 0 {
		if err := pgSaveBrowserEvidence(ctx, tx, locked, session, step); err != nil {
			return contracts.Run{}, err
		}
	}
	workspaceHead := session.ActiveHead()
	for _, raw := range step.Events {
		event, err := contracts.BindRunEvent(locked, raw)
		if err != nil {
			return contracts.Run{}, err
		}
		stored, err := pgAppendInTx(ctx, tx, session, event, session.LastSeq)
		if err != nil {
			return contracts.Run{}, err
		}
		if stored.Seq > session.LastSeq {
			if err := locked.AddCachedTokens(stored.CachedPromptTokens); err != nil {
				return contracts.Run{}, err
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
		if err := contracts.ValidateRunWorkspaceCheckpoint(locked, step, workspaceHead); err != nil {
			return contracts.Run{}, err
		}
		if err := pgSaveWorkspaceCheckpoint(ctx, tx, locked.Owner, *cp); err != nil {
			return contracts.Run{}, err
		}
	}
	if step.Plan != nil {
		if err := appendPlan(ctx, tx, locked, step.Plan); err != nil {
			return contracts.Run{}, err
		}
	}
	if j := step.PendingMediaJob; j != nil {
		if !contracts.ValidMediaJob(*j, locked, step) {
			return contracts.Run{}, api.ErrInvalid
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO pending_media_jobs(operation_key,run_id,session_id,tenant_subject,user_subject,agent_id,agent_version,tool_call_id,step_no,provider_route,provider_job_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, j.Operation, j.RunID, j.SessionID, j.Owner.TenantID, j.Owner.UserID, j.AgentID, j.AgentVersion, j.ToolCallID, j.StepNo, j.Route, j.ProviderJobID)
		if err != nil {
			return contracts.Run{}, pgError(err)
		}
	}
	for _, event := range step.PlanEvents(workspaceHead) {
		if err := pgRunEvent(ctx, tx, locked, event); err != nil {
			return contracts.Run{}, err
		}
	}
	locked.BoundAgentID, locked.ParentSessionID = session.AgentID, session.ParentSessionID
	if err := pgSwarmOutput(ctx, tx, locked, step); err != nil {
		return contracts.Run{}, err
	}
	var checkpoint, wake any
	if contracts.TerminalRun(step.Status) {
		step.Checkpoint = contracts.ClearReplayState(step.Checkpoint)
	}
	if len(step.Checkpoint) > 0 {
		checkpoint = string(step.Checkpoint)
	}
	if !step.WakeAt.IsZero() {
		wake = step.WakeAt
	}
	phase, version := contracts.RunCheckpointMetadata(step.Checkpoint)
	_, err = tx.ExecContext(ctx, `UPDATE agent_runs SET status=$2,checkpoint=$3::jsonb,checkpoint_phase=$7,checkpoint_step=checkpoint_step+1,
		pending_remote_job_id=NULLIF($4,''),wake_at=$5,last_error=$6,cached_prompt_tokens=$8,agent_version=coalesce(nullif($9::integer,0),agent_version),
		lease_owner=CASE WHEN $2='RUNNING' THEN lease_owner END,
		lease_expires_at=CASE WHEN $2='RUNNING' THEN lease_expires_at END,
		updated_at=clock_timestamp() WHERE id=$1`,
		locked.ID, step.Status, checkpoint, step.PendingRemoteJobID, wake, step.LastError, phase, locked.CachedPromptTokens, version)
	if err != nil {
		return contracts.Run{}, pgError(err)
	}
	return p.pgCommitWorkerStatus(ctx, tx, locked)
}

func (p *Postgres) pgCommitWorkerStatus(ctx context.Context, tx *sql.Tx, previous contracts.Run) (contracts.Run, error) {
	updated, err := pgRunByID(ctx, tx, previous.ID)
	if err != nil {
		return contracts.Run{}, err
	}
	seq, err := pgRunEventSeq(ctx, tx, updated, contracts.RunStatusEvent(updated))
	if err != nil {
		return contracts.Run{}, err
	}
	if contracts.TerminalRun(updated.Status) {
		if err := pgEndTurn(ctx, tx, updated); err != nil {
			return contracts.Run{}, err
		}
	}
	if err := pgCheckExpiry(ctx, tx, previous.LeaseExpiresAt); err != nil {
		return contracts.Run{}, err
	}
	if err := tx.Commit(); err != nil {
		return contracts.Run{}, pgError(err)
	}
	p.runCommitted(ctx, updated, seq)
	recordTerminal(ctx, updated)
	return updated, nil
}
