package store

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
)

const negativeFeedbackEvent = "agent.feedback.negative"

// NegativeFeedbackStore records at most one negative vote on the user's own
// run. The durable journal doubles as the asynchronous scheduler's source.
type NegativeFeedbackStore interface {
	RecordNegativeFeedback(context.Context, api.Scope, string) error
}

func (m *Memory) RecordNegativeFeedback(ctx context.Context, owner api.Scope, id string) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	run, ok := m.runs[id]
	if !ok || run.Owner != owner {
		return ErrNotFound
	}
	if !run.AllowsInitiatingActor(ctx) {
		return api.ErrForbidden
	}
	for _, event := range m.sessions[run.SessionID].stream {
		if event.RunID == run.ID && event.Type == negativeFeedbackEvent {
			return nil
		}
	}
	m.streamLocked(run, RunEvent{Type: negativeFeedbackEvent, Data: json.RawMessage(`{}`)})
	return nil
}

func (p *Postgres) RecordNegativeFeedback(ctx context.Context, owner api.Scope, id string) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	run, err := pgReadRun(ctx, tx, owner, id, true)
	if err != nil {
		return err
	}
	if !run.AllowsInitiatingActor(ctx) {
		return api.ErrForbidden
	}
	var exists bool
	if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT FROM run_stream_events WHERE run_id=$1 AND event_type='agent.feedback.negative')", run.ID).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		if err = pgRunEvent(ctx, tx, run, RunEvent{Type: negativeFeedbackEvent, Data: json.RawMessage(`{}`)}); err != nil {
			return err
		}
	}
	return tx.Commit()
}
