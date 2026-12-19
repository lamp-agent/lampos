package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lib/pq"
)

func (p *Postgres) ToolCardResult(ctx context.Context, o api.Scope, sid, rid, cid string) (json.RawMessage, error) {
	rows, err := p.db.QueryContext(ctx, `SELECT e.data FROM run_stream_events e JOIN sessions s ON s.id=e.session_id
		JOIN agent_runs r ON r.id=e.run_id AND r.session_id=s.id
		WHERE s.dot_id=(`+pgOwnedDot+`) AND s.id=$3 AND r.id=$4 AND e.event_type='tool.result' AND e.data->>'call_id'=$5 LIMIT 2`, contracts.TenantDigest(o.TenantID), o.UserID, sid, rid, cid)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	var found json.RawMessage
	for rows.Next() {
		if found != nil {
			return nil, api.ErrConflict
		}
		if err := rows.Scan(&found); err != nil {
			return nil, err
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if found == nil {
		return nil, contracts.ErrNotFound
	}
	return found, nil
}

func (p *Postgres) ListTaskJournal(ctx context.Context, o api.Scope, q contracts.TaskJournalQuery) ([]contracts.RunEvent, error) {
	if err := q.Valid(o); err != nil {
		return nil, err
	}
	args := []any{q.SessionID, q.After, pq.Array(q.EventTypes()), q.Limit}
	matchRun := ""
	if q.RunID == "" {
		if err := pgAuthorizeHistory(ctx, p.db, o, q.SessionID); err != nil {
			return nil, err
		}
	} else {
		var ok bool
		err := p.db.QueryRowContext(ctx, `SELECT true FROM agent_runs r JOIN users u ON u.id=r.user_id
 WHERE r.session_id=$1 AND r.id=$2 AND u.tenant_id=$3 AND u.subject=$4`, q.SessionID, q.RunID, contracts.TenantDigest(o.TenantID), o.UserID).Scan(&ok)
		if err != nil {
			return nil, pgError(err)
		}
		matchRun = " AND run_id=$5"
		args = append(args, q.RunID)
	}
	order := "ASC"
	if q.History || q.Latest {
		order = "DESC"
	}
	rows, err := p.db.QueryContext(ctx, `SELECT seq_no,COALESCE(run_id::text,''),event_type,data FROM run_stream_events
 WHERE session_id=$1 AND seq_no>$2 AND event_type=ANY($3)`+matchRun+`
 ORDER BY seq_no `+order+` LIMIT $4`, args...)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	out := make([]contracts.RunEvent, 0, q.Limit)
	for rows.Next() {
		var event contracts.RunEvent
		var data []byte
		if err = rows.Scan(&event.Seq, &event.RunID, &event.Type, &data); err != nil {
			return nil, pgError(err)
		}
		event.Data = data
		out = append(out, event)
	}
	if q.History || q.Latest {
		slices.Reverse(out)
	}
	return out, rows.Err()
}

var _ contracts.WorkbenchHistoryStore = (*Postgres)(nil)

func (p *Postgres) WorkbenchTasks(ctx context.Context, owner api.Scope, afterID string, limit int) ([]contracts.TaskWindow, error) {
	if err := contracts.ValidateTaskPage(owner, afterID, limit); err != nil {
		return nil, err
	}
	const summary = `SELECT id,dot_id,session_id,parent_session_id,mode,status,lease_owner,lease_epoch,lease_expires_at,
			crash_takeover_count,checkpoint_phase AS phase,checkpoint_step,pending_remote_job_id,wake_at,last_error,created_at,updated_at,origin_event_seq,trigger_external_message_id,
			CASE WHEN status IN ('WAITING_APPROVAL','WAITING_USER_INPUT') THEN checkpoint END AS approval_checkpoint
			FROM agent_runs WHERE session_id=s.id`
	rows, err := p.db.QueryContext(ctx, `SELECT s.id,s.dot_id,s.kind,s.title,COALESCE(s.parent_session_id::text,''),
		COALESCE(s.spawned_from_event_id::text,''),COALESCE(s.latest_summary_event_id::text,''),s.last_seq_no,s.agent_id,`+pgSessionBehavior+`,s.specialist_version,COALESCE(s.delegation_ceiling::text,''),
		COALESCE(s.app_id,''),COALESCE(s.external_session_key,''),s.topology,COALESCE(s.forked_from_session_id::text,''),s.fork_point_seq_no,s.active_head_seq_no,s.lineage_revision,COALESCE(s.fork_profile_kind,''),
		s.status='ARCHIVED',to_jsonb(latest)-'approval_checkpoint',latest.approval_checkpoint,
		to_jsonb(waiting)-'approval_checkpoint',waiting.approval_checkpoint
		FROM sessions s`+pgSessionVersionJoin+`LEFT JOIN LATERAL (`+summary+` ORDER BY enqueue_no DESC LIMIT 1) latest ON true
		LEFT JOIN LATERAL (`+summary+` AND status IN ('WAITING_APPROVAL','WAITING_USER_INPUT') ORDER BY enqueue_no DESC LIMIT 1) waiting ON true
		WHERE s.dot_id=(`+pgOwnedDot+`) AND s.kind='TASK_SUBSESSION' AND ($3::uuid IS NULL OR s.id>$3)
		ORDER BY s.id LIMIT $4`, contracts.TenantDigest(owner.TenantID), owner.UserID, nilID(afterID), limit)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	out := make([]contracts.TaskWindow, 0, limit)
	for rows.Next() {
		var task contracts.TaskWindow
		var latest, latestCheckpoint, waiting, waitingCheckpoint []byte
		s := &task.Session
		s.Owner = owner
		err := rows.Scan(&s.ID, &s.DotID, &s.Kind, &s.Title, &s.ParentSessionID, &s.SpawnedFromEventID,
			&s.LatestSummaryEventID, &s.LastSeq, &s.AgentID, &s.AgentVersion, &s.SpecialistVersion, &s.DelegationCeiling, &s.AppID, &s.ExternalSessionKey, &s.Topology, &s.ForkedFromSessionID, &s.ForkPointSeqNo, &s.ActiveHeadSeqNo, &s.LineageRevision, &s.ForkProfileKind, &task.Archived, &latest, &latestCheckpoint, &waiting, &waitingCheckpoint)
		if err != nil {
			return nil, pgError(err)
		}
		if err := s.Validate(); err != nil {
			return nil, err
		}
		if task.LatestRun, err = workbenchRunSummary(latest, latestCheckpoint, owner); err != nil {
			return nil, err
		}
		if task.PendingApprovalRun, err = workbenchRunSummary(waiting, waitingCheckpoint, owner); err != nil {
			return nil, err
		}
		out = append(out, task)
	}
	return out, pgError(rows.Err())
}

func workbenchRunSummary(data, checkpoint []byte, owner api.Scope) (*contracts.Run, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var run *contracts.Run
	if err := json.Unmarshal(data, &run); err != nil || run == nil {
		return nil, err
	}
	run.Owner, run.Checkpoint = owner, checkpoint
	run.Interaction = run.InteractionView()
	run.Checkpoint = nil
	return run, nil
}

func (p *Postgres) WorkbenchHistory(ctx context.Context, owner api.Scope, id string, after uint64, limit int) ([]harness.SessionEvent, uint64, error) {
	page, err := p.WorkbenchHistoryPage(ctx, owner, id, after, limit)
	return page.Events, page.StreamHead, err
}

func (p *Postgres) WorkbenchHistoryPage(ctx context.Context, owner api.Scope, id string, after uint64, limit int) (contracts.HistoryPage, error) {
	if err := owner.Validate(); err != nil {
		return contracts.HistoryPage{}, err
	}
	if err := contracts.ValidPage(limit); err != nil {
		return contracts.HistoryPage{}, err
	}
	if !contracts.ValidID(id) {
		return contracts.HistoryPage{}, contracts.ErrNotFound
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return contracts.HistoryPage{}, err
	}
	defer tx.Rollback()
	s := harness.Session{ID: id, Owner: owner}
	var streamHead uint64
	err = tx.QueryRowContext(ctx, `SELECT s.dot_id,s.last_seq_no,s.active_head_seq_no,s.lineage_revision,COALESCE(h.last_seq,0)
		FROM sessions s LEFT JOIN session_stream_heads h ON h.session_id=s.id
		WHERE s.dot_id=(`+pgOwnedDot+`) AND s.id=$3`, contracts.TenantDigest(owner.TenantID), owner.UserID, id).Scan(&s.DotID, &s.LastSeq, &s.ActiveHeadSeqNo, &s.LineageRevision, &streamHead)
	if err != nil {
		return contracts.HistoryPage{}, pgError(err)
	}
	events, err := pgEventPage(ctx, tx, s, after, false, limit)
	return contracts.HistoryPage{Events: events, StreamHead: streamHead, LineageRevision: s.LineageRevision}, err
}
