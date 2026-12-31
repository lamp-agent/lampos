package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/runqueue"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

var _ contracts.RunStore = (*Postgres)(nil)

const pgRunColumns = `r.id,r.session_id,r.dot_id,coalesce(r.parent_session_id::text,''),r.tenant_subject,u.subject,
	r.mode,CASE WHEN r.status<>'QUARANTINED_POISON_PILL' THEN r.input END,
	CASE WHEN r.status<>'QUARANTINED_POISON_PILL' THEN r.run_overrides END,r.status,coalesce(r.lease_owner,''),r.lease_epoch,r.lease_expires_at,
	r.checkpoint_step,CASE WHEN r.status<>'QUARANTINED_POISON_PILL' THEN r.checkpoint END,
	coalesce(r.pending_remote_job_id,''),r.wake_at,r.last_error,r.created_at,r.updated_at,
	r.crash_takeover_count,r.checkpoint_phase,r.cached_prompt_tokens,r.personal_computer_used,COALESCE(r.trigger_external_message_id,''),COALESCE(r.origin_event_seq,0),r.origin,r.run_kind,
	r.trace_parent,r.trace_state,r.run_trace_parent,r.run_trace_state,s.agent_id,r.taint_state,` + pgTraceFields

const pgRuns = "SELECT " + pgRunColumns + " FROM agent_runs r JOIN users u ON u.id=r.user_id JOIN sessions s ON s.id=r.session_id"

func scanRun(row scanner) (contracts.Run, error) {
	var r contracts.Run
	var expiry, wake sql.NullTime
	var input, overrides, checkpoint, taint []byte
	fields := []any{&r.ID, &r.SessionID, &r.DotID, &r.ParentSessionID, &r.Owner.TenantID, &r.Owner.UserID, &r.Mode, &input, &overrides,
		&r.Status, &r.LeaseOwner, &r.LeaseEpoch, &expiry, &r.CheckpointStep, &checkpoint, &r.PendingRemoteJobID, &wake, &r.LastError, &r.CreatedAt, &r.UpdatedAt, &r.CrashTakeoverCount, &r.CheckpointPhase, &r.CachedPromptTokens, &r.PersonalComputerUsed, &r.TriggerExternalMessageID, &r.OriginEventSeq, &r.Origin, &r.Kind,
		&r.TraceParent, &r.TraceState, &r.RunTraceParent, &r.RunTraceState, &r.BoundAgentID, &taint}
	err := row.Scan(append(fields, traceFields(&r)...)...)
	if err != nil {
		return contracts.Run{}, pgError(err)
	}
	if err := r.DecodeTaint(taint); err != nil {
		return contracts.Run{}, err
	}
	r.Input, r.Overrides, r.Checkpoint = input, overrides, checkpoint
	r.LeaseExpiresAt, r.WakeAt = expiry.Time, wake.Time
	r.Interaction = r.InteractionView()
	return r, nil
}

func pgReadRun(ctx context.Context, q reader, o api.Scope, id string, lock bool) (contracts.Run, error) {
	if err := o.Validate(); err != nil {
		return contracts.Run{}, err
	}
	if !contracts.ValidID(id) {
		return contracts.Run{}, contracts.ErrNotFound
	}
	query := pgRuns + " WHERE r.id=$1 AND u.tenant_id=$2 AND u.subject=$3"
	if lock {
		// The run identity is immutable. Allow foreign-key checks from session controls.
		query += " FOR NO KEY UPDATE OF r"
	}
	return scanRun(q.QueryRowContext(ctx, query, id, contracts.TenantDigest(o.TenantID), o.UserID))
}

func pgRunByID(ctx context.Context, tx *sql.Tx, id string) (contracts.Run, error) {
	return scanRun(tx.QueryRowContext(ctx, pgRuns+" WHERE r.id=$1", id))
}

func pgRunEvent(ctx context.Context, tx *sql.Tx, r contracts.Run, e contracts.RunEvent) error {
	_, err := pgRunEventSeq(ctx, tx, r, e)
	return err
}

func pgRunEventSeq(ctx context.Context, tx *sql.Tx, r contracts.Run, e contracts.RunEvent) (uint64, error) {
	seq, err := runqueue.AppendWithSeq(ctx, tx, r.SessionID, r.ID, e.Type, e.Data)
	return seq, pgError(err)
}

func (p *Postgres) GetRun(ctx context.Context, o api.Scope, id string) (contracts.Run, error) {
	return pgReadRun(ctx, p.db, o, id, false)
}

func (p *Postgres) CreateRun(ctx context.Context, input contracts.Run) (contracts.Run, error) {
	return p.createRun(ctx, nil, input)
}

func (p *Postgres) CreateChildRun(ctx context.Context, child harness.Session, input contracts.Run) (contracts.Run, error) {
	if child.ParentSessionID == "" || child.SpawnedFromEventID == "" {
		return contracts.Run{}, api.ErrInvalid
	}
	return p.createRun(ctx, &child, input)
}

func (p *Postgres) createRun(ctx context.Context, child *harness.Session, input contracts.Run) (contracts.Run, error) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return contracts.Run{}, err
	}
	defer tx.Rollback()
	r, err := p.createRunTx(ctx, tx, child, input)
	if err != nil {
		return contracts.Run{}, err
	}
	return r, pgError(tx.Commit())
}

func (p *Postgres) createRunTx(ctx context.Context, tx *sql.Tx, child *harness.Session, input contracts.Run) (contracts.Run, error) {
	if !contracts.MayWorkFor(ctx, input.Owner) {
		return contracts.Run{}, api.ErrForbidden
	}
	r, err := contracts.NewRun(input)
	if err != nil {
		return contracts.Run{}, err
	}
	if child != nil {
		if err := child.Validate(); err != nil {
			return contracts.Run{}, err
		}
		if err := contracts.BindRunSession(&r, *child); err != nil {
			return contracts.Run{}, err
		}
	}
	var parent contracts.Run
	if claim, ok := contracts.ParentRunFence(ctx); ok && child != nil {
		if claim.Owner != child.Owner || claim.SessionID != child.ParentSessionID {
			return contracts.Run{}, contracts.ErrStaleLeaseFence
		}
		parent, err = pgLockLease(ctx, tx, claim)
		if err != nil {
			return contracts.Run{}, err
		}
	}
	// Serialize idempotent submitters before creating a derived session so an
	// ambiguous HTTP response can be retried without orphaning a second child.
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(1279348049,hashtext($1))", r.ID); err != nil {
		return contracts.Run{}, pgError(err)
	}
	existing, err := pgReadRun(ctx, tx, r.Owner, r.ID, false)
	if err == nil {
		if existing.ParentRunID != parent.ID || existing.DelegationKind != r.DelegationKind || existing.AllocatedTokenBudget != r.AllocatedTokenBudget || existing.BotHopCount != r.BotHopCount || existing.SessionID != r.SessionID || existing.Mode != r.Mode || existing.Origin != r.Origin || existing.Kind != r.Kind || (r.DotID != "" && existing.DotID != r.DotID) || (r.ParentSessionID != "" && existing.ParentSessionID != r.ParentSessionID) {
			return contracts.Run{}, api.ErrConflict
		}
		var same bool
		agent, version, pin := "", 0, 0
		ceiling := ""
		if child != nil {
			agent, version, pin = child.AgentID, child.AgentVersion, child.SpecialistVersion
			ceiling = child.DelegationCeiling
		}
		err = tx.QueryRowContext(ctx, `SELECT r.input=$2::jsonb AND r.run_overrides=$3::jsonb
			AND ($4::uuid IS NULL OR (s.spawned_from_event_id=$4 AND s.agent_id=$5 AND s.specialist_version=$8 AND `+pgSessionBehavior+`=$6 AND s.delegation_ceiling IS NOT DISTINCT FROM NULLIF($7,'')::jsonb)) FROM agent_runs r JOIN sessions s ON s.id=r.session_id`+pgSessionVersionJoin+`WHERE r.id=$1`,
			r.ID, string(r.Input), string(r.Overrides), spawnOrigin(child), agent, version, ceiling, pin).Scan(&same)
		if err != nil {
			return contracts.Run{}, pgError(err)
		}
		if !same {
			return contracts.Run{}, api.ErrConflict
		}
		// A retry may arrive after the parent was rewound or its mount revoked.
		// Recheck a system child's authority before acknowledging the original run.
		if child != nil && api.IsSystemAgentID(child.AgentID) {
			if err := pgCheckTaskAgent(ctx, tx, *child); err != nil {
				return contracts.Run{}, err
			}
		}
		return existing, nil
	}
	if !errors.Is(err, contracts.ErrNotFound) {
		return contracts.Run{}, err
	}
	if err := defcon.CheckWrite(); err != nil {
		return contracts.Run{}, err
	}
	var dispatchLimit any
	if child != nil {
		if parent.ID != "" {
			if err := loadLockedTaint(ctx, tx, &parent); err != nil {
				return contracts.Run{}, err
			}
		}
		r.InheritTaint(ctx, parent.TaintState)
		limits, err := contracts.ChildLimits(ctx)
		if err != nil {
			return contracts.Run{}, err
		}
		dispatchLimit = limits.Workers
		// Serialize admissions with worker claims within the tenant. Sibling
		// enqueue numbers are allocated in commit order.
		if _, err := pgLockDispatch(ctx, tx, r.Owner.TenantID, limits, false); err != nil {
			return contracts.Run{}, err
		}
		if limits.Workers > 0 {
			load, err := pgDispatchLoad(ctx, tx, r.Owner.TenantID, limits)
			if err != nil {
				return contracts.Run{}, err
			}
			if !load.Admit(r.Mode, limits) {
				return contracts.Run{}, api.ErrConflict
			}
		}
		if err := pgCreateTask(ctx, tx, *child); err != nil {
			return contracts.Run{}, err
		}
	}
	var in contracts.QueueContent
	if child == nil {
		in = contracts.ContentOf(r)
	}
	// Lock both sessions in ID order. A rewind cannot invalidate a reviewed
	// final between observing the source and admitting the target turn.
	var source harness.Session
	if h := in.CallHandoff; h != nil && h.SourceSessionID < r.SessionID {
		source, err = pgSession(ctx, tx, r.Owner, h.SourceSessionID, " FOR SHARE")
		if err != nil {
			return contracts.Run{}, err
		}
	}
	s, err := pgSession(ctx, tx, r.Owner, r.SessionID, " FOR UPDATE")
	if err != nil {
		return contracts.Run{}, err
	}
	if err := contracts.BindRunSession(&r, s); err != nil {
		return contracts.Run{}, err
	}
	if h := in.CallHandoff; h != nil {
		if h.SourceSessionID == r.SessionID {
			source = s
		} else if h.SourceSessionID > r.SessionID {
			source, err = pgSession(ctx, tx, r.Owner, h.SourceSessionID, " FOR SHARE")
			if err != nil {
				return contracts.Run{}, err
			}
		}
		page, err := pgEventPage(ctx, tx, source, h.SourceSeq-1, false, 1)
		if err != nil {
			return contracts.Run{}, err
		}
		if err := contracts.CheckCallAdmission(r, in, source, s, page); err != nil {
			return contracts.Run{}, err
		}
	}
	parentTrace, state := telemetry.Serialize(ctx)
	taint, err := json.Marshal(r.TaintState)
	if err != nil {
		return contracts.Run{}, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,parent_session_id,mode,input,run_overrides,dispatch_limit,origin,run_kind,trace_parent,trace_state,taint_state,agent_version,delegation_kind,allocated_token_budget,bot_hop_count)
		SELECT $1,d.user_id,$2,d.id,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18 FROM dots d WHERE d.id=$3`,
		r.ID, []byte(r.Owner.TenantID), r.DotID, r.SessionID, nilID(r.ParentSessionID), r.Mode, string(r.Input), string(r.Overrides), dispatchLimit, r.Origin, r.Kind, parentTrace, state, string(taint), r.AgentVersion, r.DelegationKind, r.AllocatedTokenBudget, r.BotHopCount)
	if err != nil {
		return contracts.Run{}, pgError(err)
	}
	if parent.ID != "" {
		if _, err = tx.ExecContext(ctx, "INSERT INTO agent_run_edges(child_run_id,parent_run_id) VALUES($1,$2)", r.ID, parent.ID); err != nil {
			return contracts.Run{}, pgError(err)
		}
		if err = pgRollup(ctx, tx, parent.ID, api.RunUsage{ChildRuns: 1}); err != nil {
			return contracts.Run{}, err
		}
	}
	r, err = pgRunByID(ctx, tx, r.ID)
	if err != nil {
		return contracts.Run{}, err
	}
	if err := pgRunEvent(ctx, tx, r, contracts.RunStatusEvent(r)); err != nil {
		return contracts.Run{}, err
	}
	if child == nil {
		if err := pgAdmitTurn(ctx, tx, r, contracts.ExplicitQueue(ctx), in); err != nil {
			return contracts.Run{}, err
		}
	}
	if parent.ID != "" {
		if err := pgCheckExpiry(ctx, tx, parent.LeaseExpiresAt); err != nil {
			return contracts.Run{}, err
		}
	}
	return r, nil
}

func spawnOrigin(s *harness.Session) any {
	if s == nil {
		return nil
	}
	return s.SpawnedFromEventID
}

func (p *Postgres) CancelRun(ctx context.Context, o api.Scope, id string) (contracts.Run, error) {
	return p.CancelTurn(ctx, o, id, false)
}

func pgAuthorizeHistory(ctx context.Context, q reader, o api.Scope, id string) error {
	if err := o.Validate(); err != nil {
		return err
	}
	if !contracts.ValidID(id) {
		return contracts.ErrNotFound
	}
	var owned string
	return pgError(q.QueryRowContext(ctx, "SELECT id FROM sessions WHERE dot_id=("+pgOwnedDot+") AND id=$3", contracts.TenantDigest(o.TenantID), o.UserID, id).Scan(&owned))
}

func (p *Postgres) ListRuns(ctx context.Context, o api.Scope, session string, limit int) ([]contracts.Run, error) {
	return p.listRuns(ctx, o, session, limit, "")
}

func (p *Postgres) ListWaitingApprovals(ctx context.Context, o api.Scope, session string, limit int) ([]contracts.Run, error) {
	return p.listRuns(ctx, o, session, limit, contracts.RunWaitingApproval)
}

func (p *Postgres) ListWaitingInputs(ctx context.Context, o api.Scope, session string, limit int) ([]contracts.Run, error) {
	return p.listRuns(ctx, o, session, limit, contracts.RunWaitingUserInput)
}

func (p *Postgres) listRuns(ctx context.Context, o api.Scope, session string, limit int, status contracts.RunStatus) ([]contracts.Run, error) {
	if err := contracts.ValidPage(limit); err != nil {
		return nil, err
	}
	if err := pgAuthorizeHistory(ctx, p.db, o, session); err != nil {
		return nil, err
	}
	query := pgRuns + " WHERE r.session_id=$1 AND u.tenant_id=$2 AND u.subject=$3"
	switch status {
	case contracts.RunWaitingApproval:
		query += " AND r.status='WAITING_APPROVAL'"
	case contracts.RunWaitingUserInput:
		query += " AND r.status='WAITING_USER_INPUT'"
	}
	rows, err := p.db.QueryContext(ctx, query+" ORDER BY r.enqueue_no DESC LIMIT $4", session, contracts.TenantDigest(o.TenantID), o.UserID, limit)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	out := make([]contracts.Run, 0, limit)
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (p *Postgres) ListRunEvents(ctx context.Context, o api.Scope, session string, after uint64, limit int) ([]contracts.RunEvent, error) {
	if err := contracts.ValidPage(limit); err != nil {
		return nil, err
	}
	if err := pgAuthorizeHistory(ctx, p.db, o, session); err != nil {
		return nil, err
	}
	out := make([]contracts.RunEvent, 0, limit)
	if after >= math.MaxInt64 {
		return out, nil
	}
	// Run and call publications share a transactional, gapless counter.
	// Archived progress occupies its original cursor. A call receipt retains
	// that cursor in immutable history even after its journal row is pruned.
	end := min(after+uint64(limit), uint64(math.MaxInt64))
	rows, err := p.db.QueryContext(ctx, `WITH owned AS (SELECT id FROM sessions WHERE dot_id=(`+pgOwnedDot+`) AND id=$3)
		SELECT seq_no,COALESCE(run_id::text,''),event_type,data FROM run_stream_events
		 WHERE session_id=(SELECT id FROM owned) AND seq_no BETWEEN $4 AND $5
		UNION ALL
		SELECT (e.call_metadata->>'lamp_call_stream_seq_v5')::bigint,''::text,'session.call_turn'::text,jsonb_build_object(
			'event_id',e.id,'seq_no',e.seq_no,'call_id',e.call_id,'turn_id',e.call_turn_id,'role',e.role,'modality',e.modality)
		 FROM session_events e WHERE e.session_id=(SELECT id FROM owned)
		   AND e.modality IN ('AUDIO_CALL','VIDEO_CALL') AND e.role IN ('user','assistant')
		   AND jsonb_typeof(e.call_metadata->'lamp_call_stream_seq_v5')='number'
		   AND (e.call_metadata->>'lamp_call_stream_seq_v5')::bigint BETWEEN $4 AND $5
		UNION ALL
		SELECT b.block_no*256+bit_no+1,''::text,'stream.archived'::text,NULL::jsonb
		 FROM stream_archive_cursor_blocks b CROSS JOIN LATERAL generate_series(
		   greatest(0,$4::bigint-1-b.block_no*256),least(255,$5::bigint-1-b.block_no*256)) bit_no
		 WHERE b.session_id=(SELECT id FROM owned) AND b.block_no BETWEEN ($4::bigint-1)/256 AND ($5::bigint-1)/256
		   AND get_bit(b.pruned,bit_no::int)=1
		ORDER BY seq_no`, contracts.TenantDigest(o.TenantID), o.UserID, session, after+1, end)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	for rows.Next() {
		var e contracts.RunEvent
		var data []byte
		if err := rows.Scan(&e.Seq, &e.RunID, &e.Type, &data); err != nil {
			return nil, pgError(err)
		}
		e.Data = json.RawMessage(data)
		// Only the rollout aggregate reads the backend attestation. Journal
		// consumers (including replay and harvest) see an opaque cursor.
		if e.Type == api.BusinessOutcomeEvent {
			e = contracts.RunEvent{Seq: e.Seq, Type: "agent.stream.cursor"}
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
