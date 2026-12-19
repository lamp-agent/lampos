package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/runqueue"
)

// ReviewBriefing accepts an expectation, never an assertion of what the
// Agent did. Each firing, including a coalesced batch, gets one immutable
// decision and at most one later assessment of the published text.
func (p *Postgres) ReviewBriefing(ctx context.Context, owner api.Scope, id string, review api.BriefingReview) error {
	if owner.Validate() != nil || !contracts.ValidID(id) || !review.Valid() {
		return api.ErrInvalid
	}
	actor, err := contracts.FeedbackActor(ctx, owner)
	if err != nil || actor.ActorType != "HUMAN" || !strings.HasPrefix(owner.TenantID, "app.") {
		return api.ErrForbidden
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	room := harness.Session{Owner: owner, AppID: strings.TrimPrefix(owner.TenantID, "app.")}
	// The definition fence orders this vote against both rollout decisions
	// and automatic campaign admission. Re-read the review AFTER the fence:
	// another worker may have committed the first vote while we waited.
	err = tx.QueryRowContext(ctx, `SELECT s.id,s.agent_id FROM agent_runs r
		JOIN sessions s ON s.id=r.session_id AND s.dot_id=r.dot_id
		JOIN dots d ON d.id=s.dot_id AND d.user_id=r.user_id
		JOIN users u ON u.id=d.user_id
		JOIN agent_definitions a ON a.id=s.agent_id
		JOIN tenant_apps app ON app.id=s.app_id
		JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=s.agent_id
		JOIN trigger_firings f ON f.run_id=r.id JOIN triggers t ON t.id=f.trigger_id
		WHERE r.id=$1 AND u.tenant_id=$2 AND u.subject=$3 AND s.app_id=$4
		 AND r.tenant_subject=convert_to('app.'||s.app_id,'UTF8')
		 AND s.topology='DIRECT' AND s.status='ACTIVE' AND app.developer_managed
		 AND t.tenant_id='app.'||s.app_id AND t.user_id=u.subject AND t.session_id=s.id
		 AND t.kind='EVENT_STREAM' AND t.agent_id=s.agent_id AND t.actor_type='HUMAN' AND t.actor_id=$5
		 AND r.input#>>'{participant,actor_id}'=$5 AND r.input#>>'{participant,actor_type}'='HUMAN'
		 AND r.input->>'analysis_only'='true' AND r.origin='PROACTIVE_EVENT_BATCH' AND r.run_kind='TURN'
		 AND lamp_business_session_authorized(s.id)
		FOR SHARE OF a,app,b,u,s`, id, contracts.TenantDigest(owner.TenantID), owner.UserID, room.AppID, actor.ActorID).Scan(&room.ID, &room.AgentID)
	if errors.Is(err, sql.ErrNoRows) {
		return api.ErrForbidden
	}
	if err != nil {
		return pgError(err)
	}
	member, err := pgSessionParticipant(ctx, tx, room, actor)
	if err != nil {
		return err
	}
	if !member {
		return api.ErrForbidden
	}

	evidence, err := runqueue.ReadBriefingEvidence(ctx, tx, id, room.ID, room.AppID, room.AgentID, true)
	if errors.Is(err, sql.ErrNoRows) {
		return api.ErrForbidden
	}
	if err != nil {
		return pgError(err)
	}
	if evidence.Expected != "" {
		if evidence.Expected != review.Expected {
			return api.ErrConflict
		}
		// A decision-only retry never clears an existing content verdict.
		if review.ContentVerdict == "" || review.ContentVerdict == evidence.ContentVerdict {
			return nil
		}
		if evidence.ContentVerdict != "" {
			return api.ErrConflict
		}
	}
	if !evidence.Open || review.ContentVerdict != "" && evidence.Actual != "publish" {
		return api.ErrConflict
	}
	// The row lock serializes both first submissions and supplements. Only
	// new evidence advances the sampling timestamp and wakes the watcher.
	if _, err = tx.ExecContext(ctx, `UPDATE evolution_briefing_reviews SET actual_decision=$2,
	    expected_decision=$3,content_verdict=NULLIF($4,''),reviewed_at=clock_timestamp() WHERE run_id=$1`,
		id, evidence.Actual, review.Expected, review.ContentVerdict); err != nil {
		return pgError(err)
	}
	if _, err = tx.ExecContext(ctx, "SELECT pg_notify('lamp_evolution_watch','')"); err != nil {
		return pgError(err)
	}
	return pgError(tx.Commit())
}
