package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"sort"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

var _ WorkbenchHistoryStore = (*Memory)(nil)
var _ WorkbenchHistoryStore = (*Postgres)(nil)

func (m *Memory) WorkbenchTasks(ctx context.Context, owner api.Scope, afterID string, limit int) ([]TaskWindow, error) {
	if err := validateTaskPage(owner, afterID, limit); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	tasks := make([]TaskWindow, 0)
	for _, h := range m.sessions {
		s := h.session
		if s.Owner == owner && s.Kind == harness.Task && s.ID > afterID {
			tasks = append(tasks, TaskWindow{Session: s, Archived: h.archived})
		}
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].Session.ID < tasks[j].Session.ID })
	tasks = tasks[:min(limit, len(tasks))]
	pending := make(map[string]*TaskWindow, len(tasks))
	for i := range tasks {
		pending[tasks[i].Session.ID] = &tasks[i]
	}
	for i := len(m.runOrder) - 1; i >= 0 && len(pending) > 0; i-- {
		run := m.runs[m.runOrder[i]]
		if task := pending[run.SessionID]; task != nil && run.Owner == owner {
			waiting := run.Status == RunWaitingApproval || run.Status == RunWaitingUserInput
			if task.LatestRun == nil || waiting {
				run.Interaction = run.interactionView()
				run.Checkpoint, run.Input, run.Overrides = nil, nil, nil
				if task.LatestRun == nil {
					task.LatestRun = &run
				}
				if waiting {
					task.PendingApprovalRun = &run
					delete(pending, run.SessionID)
				}
			}
		}
	}
	m.mu.RUnlock()
	rows := make([]*harness.Session, len(tasks))
	for i := range tasks {
		rows[i] = &tasks[i].Session
	}
	if err := m.loadSessionRevisions(ctx, owner, rows); err != nil {
		return nil, err
	}
	return tasks, nil
}

func (m *Memory) WorkbenchHistory(ctx context.Context, owner api.Scope, id string, after uint64, limit int) ([]harness.SessionEvent, uint64, error) {
	page, err := m.WorkbenchHistoryPage(ctx, owner, id, after, limit)
	return page.Events, page.StreamHead, err
}

func (m *Memory) WorkbenchHistoryPage(ctx context.Context, owner api.Scope, id string, after uint64, limit int) (HistoryPage, error) {
	if err := owner.Validate(); err != nil {
		return HistoryPage{}, err
	}
	if err := validPage(limit); err != nil {
		return HistoryPage{}, err
	}
	if err := ctx.Err(); err != nil {
		return HistoryPage{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	h := m.sessions[id]
	if h == nil || h.session.Owner != owner {
		return HistoryPage{}, ErrNotFound
	}
	return HistoryPage{Events: h.eventPage(after, limit), StreamHead: uint64(len(h.stream)), LineageRevision: h.session.LineageRevision}, nil
}

func (p *Postgres) WorkbenchTasks(ctx context.Context, owner api.Scope, afterID string, limit int) ([]TaskWindow, error) {
	if err := validateTaskPage(owner, afterID, limit); err != nil {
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
		ORDER BY s.id LIMIT $4`, tenantDigest(owner.TenantID), owner.UserID, nilID(afterID), limit)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	out := make([]TaskWindow, 0, limit)
	for rows.Next() {
		var task TaskWindow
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

func workbenchRunSummary(data, checkpoint []byte, owner api.Scope) (*Run, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var run *Run
	if err := json.Unmarshal(data, &run); err != nil || run == nil {
		return nil, err
	}
	run.Owner, run.Checkpoint = owner, checkpoint
	run.Interaction = run.interactionView()
	run.Checkpoint = nil
	return run, nil
}

func (p *Postgres) WorkbenchHistory(ctx context.Context, owner api.Scope, id string, after uint64, limit int) ([]harness.SessionEvent, uint64, error) {
	page, err := p.WorkbenchHistoryPage(ctx, owner, id, after, limit)
	return page.Events, page.StreamHead, err
}

func (p *Postgres) WorkbenchHistoryPage(ctx context.Context, owner api.Scope, id string, after uint64, limit int) (HistoryPage, error) {
	if err := owner.Validate(); err != nil {
		return HistoryPage{}, err
	}
	if err := validPage(limit); err != nil {
		return HistoryPage{}, err
	}
	if !validID(id) {
		return HistoryPage{}, ErrNotFound
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return HistoryPage{}, err
	}
	defer tx.Rollback()
	s := harness.Session{ID: id, Owner: owner}
	var streamHead uint64
	err = tx.QueryRowContext(ctx, `SELECT s.dot_id,s.last_seq_no,s.active_head_seq_no,s.lineage_revision,COALESCE(h.last_seq,0)
		FROM sessions s LEFT JOIN session_stream_heads h ON h.session_id=s.id
		WHERE s.dot_id=(`+pgOwnedDot+`) AND s.id=$3`, tenantDigest(owner.TenantID), owner.UserID, id).Scan(&s.DotID, &s.LastSeq, &s.ActiveHeadSeqNo, &s.LineageRevision, &streamHead)
	if err != nil {
		return HistoryPage{}, pgError(err)
	}
	events, err := pgEventPage(ctx, tx, s, after, false, limit)
	return HistoryPage{Events: events, StreamHead: streamHead, LineageRevision: s.LineageRevision}, err
}
