package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

const negativeFeedbackEvent = "agent.feedback.negative"

// NegativeFeedbackStore records at most one negative vote on the user's own
// run. The durable journal doubles as the asynchronous scheduler's source.
type NegativeFeedbackStore interface {
	RecordNegativeFeedback(context.Context, api.Scope, string) error
}

// ReasonedNegativeFeedbackStore adds an optional, immutable classification.
// Legacy callers may retry a vote without knowing its original reason.
type ReasonedNegativeFeedbackStore interface {
	NegativeFeedbackStore
	RecordNegativeFeedbackWithReason(context.Context, api.Scope, string, api.FeedbackReason) error
}

// ParticipantFeedbackWriter returns only writers that verify the actor under
// the run lock, even when GetRun omits a quarantined input. An adapter that
// embeds a store but overrides its feedback method must not inherit this trust.
func ParticipantFeedbackWriter(runs RunStore) (ReasonedNegativeFeedbackStore, bool) {
	switch db := runs.(type) {
	case *Memory:
		return db, true
	case *Postgres:
		return db, true
	default:
		return nil, false
	}
}

type feedbackReceipt struct {
	Reason api.FeedbackReason `json:"reason,omitempty"`
}

func feedbackData(reason api.FeedbackReason) (json.RawMessage, error) {
	if reason != "" && !reason.Valid() {
		return nil, api.ErrInvalid
	}
	return json.Marshal(feedbackReceipt{Reason: reason})
}

func checkFeedbackRetry(data json.RawMessage, reason api.FeedbackReason) error {
	if reason == "" {
		return nil
	}
	var first feedbackReceipt
	if err := json.Unmarshal(data, &first); err != nil {
		return err
	}
	if first.Reason != reason {
		return api.ErrConflict
	}
	return nil
}

// A scheduled business run carries the trigger creator's participant for
// authorization, not as the author of a new user turn. Apply this check
// only to new receipts so authenticated retries of old votes stay idempotent.
func (r *Run) acceptsNewFeedback(owner api.Scope) bool {
	return !strings.HasPrefix(owner.TenantID, "app.") || (r.Origin == OriginUserTurn && r.Kind == KindTurn)
}

func feedbackActor(ctx context.Context, owner api.Scope) (api.Participant, error) {
	actor, ok := api.InitiatingParticipant(ctx)
	if !ok && !strings.HasPrefix(owner.TenantID, "app.") {
		return api.Participant{}, nil
	}
	if !ok || !api.ValidExternalID(actor.ActorID) || (actor.ActorType != "HUMAN" && actor.ActorType != "AGENT" && actor.ActorType != "SYSTEM") {
		return api.Participant{}, api.ErrForbidden
	}
	return actor, nil
}

func (m *Memory) RecordNegativeFeedback(ctx context.Context, owner api.Scope, id string) error {
	return m.RecordNegativeFeedbackWithReason(ctx, owner, id, "")
}

func (m *Memory) RecordNegativeFeedbackWithReason(ctx context.Context, owner api.Scope, id string, reason api.FeedbackReason) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	data, err := feedbackData(reason)
	if err != nil {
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
	actor, err := feedbackActor(ctx, owner)
	if err != nil || !run.traceActorMatches(actor) {
		return api.ErrForbidden
	}
	for _, event := range m.sessions[run.SessionID].stream {
		if event.RunID == run.ID && event.Type == negativeFeedbackEvent {
			return checkFeedbackRetry(event.Data, reason)
		}
	}
	if !run.acceptsNewFeedback(owner) {
		return api.ErrForbidden
	}
	m.streamLocked(run, RunEvent{Type: negativeFeedbackEvent, Data: data})
	return nil
}

func (p *Postgres) RecordNegativeFeedback(ctx context.Context, owner api.Scope, id string) error {
	return p.RecordNegativeFeedbackWithReason(ctx, owner, id, "")
}

func (p *Postgres) RecordNegativeFeedbackWithReason(ctx context.Context, owner api.Scope, id string, reason api.FeedbackReason) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	data, err := feedbackData(reason)
	if err != nil {
		return err
	}
	if !validID(id) {
		return ErrNotFound
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Lock the same owner-scoped row as pgReadRun. Do not fetch any of
	// the execution state, including input, overrides or checkpoint.
	run := Run{ID: id}
	err = tx.QueryRowContext(ctx, `SELECT r.session_id,r.origin,r.run_kind FROM agent_runs r JOIN users u ON u.id=r.user_id
		WHERE r.id=$1 AND u.tenant_id=$2 AND u.subject=$3 FOR NO KEY UPDATE OF r`,
		id, tenantDigest(owner.TenantID), owner.UserID).Scan(&run.SessionID, &run.Origin, &run.Kind)
	if err != nil {
		return pgError(err)
	}
	actor, err := feedbackActor(ctx, owner)
	if err != nil {
		return err
	}
	if actor.ActorID != "" {
		var matches bool
		err = tx.QueryRowContext(ctx, `SELECT coalesce(
			input->'participant'->'actor_id'=to_jsonb($2::text) AND
			input->'participant'->'actor_type'=to_jsonb($3::text), false)
			FROM agent_runs WHERE id=$1`, run.ID, actor.ActorID, actor.ActorType).Scan(&matches)
		if err != nil {
			return pgError(err)
		}
		if !matches {
			return api.ErrForbidden
		}
	}
	// READ COMMITTED sees the winning receipt even if another replica voted
	// while we waited for the run lock.
	var first []byte
	err = tx.QueryRowContext(ctx, `SELECT data FROM run_stream_events
		WHERE run_id=$1 AND event_type='agent.feedback.negative'`, run.ID).Scan(&first)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if !run.acceptsNewFeedback(owner) {
			return api.ErrForbidden
		}
		err = pgRunEvent(ctx, tx, run, RunEvent{Type: negativeFeedbackEvent, Data: data})
	case err == nil:
		err = checkFeedbackRetry(first, reason)
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}
