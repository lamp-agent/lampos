package store

import (
	"bytes"
	"context"
	"math"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lib/pq"
)

// TaskJournalQuery retains session sequence numbers so a subscriber can
// reconnect on another replica. Other turns and private journal records are
// excluded before applying the page limit. History reads the latest messages.
type TaskJournalQuery struct {
	SessionID, RunID string
	After            uint64
	Limit            int
	History          bool
	Latest           bool
	Resources        bool
}

type TaskJournal interface {
	ListTaskJournal(context.Context, api.Scope, TaskJournalQuery) ([]RunEvent, error)
}

var progressEvents = []string{
	"run.status", "run.resuming", "run.quarantined", "turn.started", "model.started",
	"tool.call", "agent.tool.started", "tool.result", "agent.plan.updated", "swarm.updated",
	"agent.interaction.ask_user", "agent.interaction.hitl_required", "agent.interaction.resolved",
	"agent.steer.applied", "turn.completed", "turn.failed",
}
var messageEvents = []string{
	"agent.interaction.ask_user", "agent.interaction.hitl_required", "agent.interaction.resolved", "agent.steer.applied", "turn.completed",
}
var resourceEvents = []string{"agent.canvas.created", "agent.canvas.patched", "tool.result"}

func (q TaskJournalQuery) types() []string {
	if q.Resources {
		return resourceEvents
	}
	if q.History {
		return messageEvents
	}
	return progressEvents
}

func (q TaskJournalQuery) valid(o api.Scope) error {
	if o.Validate() != nil || !validID(q.SessionID) || (!validID(q.RunID) && !(q.Resources && q.RunID == "")) || q.After > math.MaxInt64 || validPage(q.Limit) != nil || (q.Resources && q.History) {
		return api.ErrInvalid
	}
	return nil
}

func (m *Memory) ListTaskJournal(ctx context.Context, o api.Scope, q TaskJournalQuery) ([]RunEvent, error) {
	if err := q.valid(o); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	h := m.sessions[q.SessionID]
	r, ok := m.runs[q.RunID]
	if h == nil || h.session.Owner != o || (q.RunID != "" && (!ok || r.Owner != o || r.SessionID != q.SessionID)) {
		return nil, ErrNotFound
	}
	if q.After >= uint64(len(h.stream)) {
		return nil, nil
	}
	out := make([]RunEvent, 0, q.Limit)
	page := h.stream[q.After:]
	for i := range page {
		if i%256 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		j := i
		if q.History || q.Latest {
			j = len(page) - 1 - i
		}
		event := page[j]
		if (q.RunID != "" && event.RunID != q.RunID) || !slices.Contains(q.types(), event.Type) {
			continue
		}
		event.Data = bytes.Clone(event.Data)
		out = append(out, event)
		if len(out) == q.Limit {
			break
		}
	}
	if q.History || q.Latest {
		slices.Reverse(out)
	}
	return out, nil
}

func (p *Postgres) ListTaskJournal(ctx context.Context, o api.Scope, q TaskJournalQuery) ([]RunEvent, error) {
	if err := q.valid(o); err != nil {
		return nil, err
	}
	args := []any{q.SessionID, q.After, pq.Array(q.types()), q.Limit}
	matchRun := ""
	if q.RunID == "" {
		if err := pgAuthorizeHistory(ctx, p.db, o, q.SessionID); err != nil {
			return nil, err
		}
	} else {
		var ok bool
		err := p.db.QueryRowContext(ctx, `SELECT true FROM agent_runs r JOIN users u ON u.id=r.user_id
 WHERE r.session_id=$1 AND r.id=$2 AND u.tenant_id=$3 AND u.subject=$4`, q.SessionID, q.RunID, tenantDigest(o.TenantID), o.UserID).Scan(&ok)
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
	out := make([]RunEvent, 0, q.Limit)
	for rows.Next() {
		var event RunEvent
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
