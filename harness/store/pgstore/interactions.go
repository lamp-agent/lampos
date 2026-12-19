package pgstore

import (
	"context"
	"database/sql"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (p *Postgres) RecordNegativeFeedback(ctx context.Context, owner api.Scope, id string) error {
	return p.RecordNegativeFeedbackWithReason(ctx, owner, id, "")
}

func (p *Postgres) RecordNegativeFeedbackWithReason(ctx context.Context, owner api.Scope, id string, reason api.FeedbackReason) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	data, err := contracts.FeedbackData(reason)
	if err != nil {
		return err
	}
	if !contracts.ValidID(id) {
		return contracts.ErrNotFound
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Lock the same owner-scoped row as pgReadRun. Do not fetch any of
	// the execution state, including input, overrides or checkpoint.
	run := contracts.Run{ID: id}
	err = tx.QueryRowContext(ctx, `SELECT r.session_id,r.origin,r.run_kind FROM agent_runs r JOIN users u ON u.id=r.user_id
		WHERE r.id=$1 AND u.tenant_id=$2 AND u.subject=$3 FOR NO KEY UPDATE OF r`,
		id, contracts.TenantDigest(owner.TenantID), owner.UserID).Scan(&run.SessionID, &run.Origin, &run.Kind)
	if err != nil {
		return pgError(err)
	}
	actor, err := contracts.FeedbackActor(ctx, owner)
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
		if !run.AcceptsNewFeedback(owner) {
			return api.ErrForbidden
		}
		err = pgRunEvent(ctx, tx, run, contracts.RunEvent{Type: contracts.NegativeFeedbackEvent, Data: data})
	case err == nil:
		err = contracts.CheckFeedbackRetry(first, reason)
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (p *Postgres) DecideInteraction(ctx context.Context, o api.Scope, id string, d contracts.InteractionDecision) (contracts.Run, error) {
	d = contracts.BindDecisionSource(ctx, d)
	if o.Validate() != nil || !d.ValidIdentity() {
		return contracts.Run{}, api.ErrInvalid
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return contracts.Run{}, err
	}
	defer tx.Rollback()
	r, err := pgReadRun(ctx, tx, o, id, true)
	if err != nil {
		return contracts.Run{}, err
	}
	raw, c, err := contracts.DecisionCheckpoint(r, d)
	if err != nil {
		if !errors.Is(err, api.ErrConflict) {
			return contracts.Run{}, err
		}
		var saved []byte
		if e := tx.QueryRowContext(ctx, "SELECT data FROM run_stream_events WHERE session_id=$1 AND run_id=$2 AND event_type='agent.interaction.resolved' AND data->>'interaction_id'=$3", r.SessionID, id, d.InteractionID).Scan(&saved); e != nil {
			if errors.Is(e, sql.ErrNoRows) {
				return contracts.Run{}, err
			}
			return contracts.Run{}, pgError(e)
		}
		return r, contracts.CompareDecision(saved, d)
	}
	if c.InnerIndex != nil && c.InnerEffectClass == api.ExternalMutation && d.Decision != contracts.Reject {
		if c.NextCall < 0 || c.NextCall >= len(c.Calls) {
			return contracts.Run{}, api.ErrConflict
		}
		if err = pgRearmInnerCall(ctx, tx, r.ID, c.ModelStep, c.Calls[c.NextCall].ID, *c.InnerIndex, c.InnerHash); err != nil {
			return contracts.Run{}, err
		}
	}
	_, err = tx.ExecContext(ctx, "UPDATE agent_runs SET checkpoint=$2,checkpoint_step=checkpoint_step+1,status='QUEUED',last_error='',updated_at=clock_timestamp() WHERE id=$1", id, string(raw))
	if err != nil {
		return contracts.Run{}, pgError(err)
	}
	r, err = pgRunByID(ctx, tx, id)
	if err != nil {
		return contracts.Run{}, err
	}
	if err = pgRunEvent(ctx, tx, r, contracts.ReceiptFor(r, c, d)); err == nil {
		err = pgRunEvent(ctx, tx, r, contracts.RunStatusEvent(r))
	}
	if err != nil {
		return contracts.Run{}, err
	}
	return r, pgError(tx.Commit())
}
