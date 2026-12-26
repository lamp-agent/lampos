package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// RecordBusinessOutcome records one final backend attestation for a terminal
// live turn. The run lock serializes competing reports. The definition lock
// orders every new receipt against the watchdog's promotion or rollback.
func (p *Postgres) RecordBusinessOutcome(ctx context.Context, owner api.Scope, id string, outcome api.BusinessOutcome) error {
	if owner.Validate() != nil || !contracts.ValidID(id) || !outcome.Valid() {
		return api.ErrInvalid
	}
	actor, err := contracts.FeedbackActor(ctx, owner)
	app, ok := strings.CutPrefix(owner.TenantID, "app.")
	if err != nil || actor.ActorType != "HUMAN" || !ok {
		return api.ErrForbidden
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// The initiating message must still be visible on this room's active
	// lineage. Membership via a different message is insufficient.
	run := contracts.Run{ID: id}
	err = tx.QueryRowContext(ctx, `SELECT r.session_id FROM agent_runs r
		JOIN sessions s ON s.id=r.session_id AND s.dot_id=r.dot_id
		JOIN dots d ON d.id=s.dot_id AND d.user_id=r.user_id
		JOIN users u ON u.id=d.user_id
		JOIN tenant_apps app ON app.id=s.app_id
		JOIN agent_definitions a ON a.id=s.agent_id AND a.owner_user_id=app.developer_user_id
		JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=a.id AND b.enabled
		JOIN session_events m ON m.session_id=s.id AND m.seq_no=r.origin_event_seq
		WHERE r.id=$1 AND u.tenant_id=$2 AND u.subject=$3 AND s.app_id=$4 AND s.status='ACTIVE'
		 AND app.developer_managed AND app.developer_canary_enabled AND app.status='ACTIVE'
		 AND r.tenant_subject=convert_to('app.'||s.app_id,'UTF8')
		 AND r.origin='USER_TURN' AND r.run_kind='TURN' AND r.traffic_class='LIVE' AND r.bot_hop_count=0
		 AND r.input#>>'{participant,actor_id}'=$5 AND r.input#>>'{participant,actor_type}'='HUMAN'
		 AND m.role='user' AND m.external_message_id=r.trigger_external_message_id
		 AND m.participant->>'actor_id'=$5 AND m.participant->>'actor_type'='HUMAN'
		 AND m.seq_no<=COALESCE(s.active_head_seq_no,s.last_seq_no)
		 AND (m.seq_no>=s.tail_start_seq_no OR EXISTS (SELECT FROM session_event_segments path
		      WHERE path.view_session_id=s.id AND path.source_session_id=s.id AND m.seq_no BETWEEN path.first_seq AND path.last_seq))
		 AND lamp_business_session_authorized(s.id)
		FOR SHARE OF a,app,b,u,s FOR NO KEY UPDATE OF r`,
		id, contracts.TenantDigest(owner.TenantID), owner.UserID, app, actor.ActorID).Scan(&run.SessionID)
	if errors.Is(err, sql.ErrNoRows) {
		return api.ErrForbidden
	}
	if err != nil {
		return pgError(err)
	}

	// Re-read after both fences, including after a concurrent first report.
	// Authorized retries cannot alter an outcome even after the trial closes.
	data, err := json.Marshal(outcome)
	if err != nil {
		return err
	}
	var same bool
	err = tx.QueryRowContext(ctx, `SELECT data=$4::jsonb FROM run_stream_events
		WHERE run_id=$1 AND session_id=$2 AND event_type=$3`, id, run.SessionID, api.BusinessOutcomeEvent, string(data)).Scan(&same)
	if err == nil {
		if !same {
			return api.ErrConflict
		}
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return pgError(err)
	}
	// A tool can commit before the run fails or is canceled. Keep this
	// predicate aligned with the business canary watchdog. Cancellation
	// itself advances the epoch, so epoch 1 alone is not a worker claim.
	var eligible bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT FROM evolution_canary_enrollments e
		JOIN evolution_business_runs b ON b.run_id=e.run_id AND b.business_app_id=e.business_app_id AND b.agent_version=e.agent_version
		JOIN evolution_campaigns c ON c.id=e.campaign_id AND c.business_app_id=e.business_app_id
		JOIN agent_definitions a ON a.id=c.agent_id AND a.owner_user_id=c.user_id AND a.latest_version=c.baseline_version
		JOIN evolution_agent_suites suite ON suite.user_id=c.user_id AND suite.agent_id=c.agent_id AND suite.version=c.suite_version
		JOIN agent_versions v ON v.agent_id=c.agent_id AND v.version=e.agent_version
		JOIN sessions s ON s.id=$2 AND s.app_id=c.business_app_id AND s.agent_id=c.agent_id AND s.evolution_version=e.agent_version
		JOIN agent_runs r ON r.session_id=s.id AND r.id=e.run_id AND r.agent_version=e.agent_version
		WHERE e.run_id=$1 AND c.status='CANARY_ACTIVE' AND NOT v.rolled_back
		 AND ((v.version=c.baseline_version AND v.lifecycle_state='ACTIVE')
		     OR (v.version=c.winner AND v.lifecycle_state='CANARY' AND v.parent_version=c.baseline_version))
		 AND ((r.status='COMPLETED' AND r.checkpoint->>'agent_version'=e.agent_version::text)
		    OR ($3<>'succeeded' AND r.status IN ('CANCELED','FAILED','QUARANTINED_POISON_PILL')
		      AND coalesce(r.checkpoint->>'agent_version',e.agent_version::text)=e.agent_version::text
		      AND ((r.status='CANCELED' AND (r.lease_epoch>1 OR r.checkpoint_step>0))
		        OR r.checkpoint_phase='TOOL_DISPATCHING' OR r.checkpoint ? 'tool_intent'
		        OR EXISTS (SELECT FROM run_stream_events j WHERE j.run_id=r.id AND j.session_id=r.session_id
		          AND j.event_type IN ('tool.call','agent.tool.started','tool.result')))))
		 AND lamp_business_session_authorized(s.id)
		 AND EXISTS (SELECT FROM jsonb_array_elements(suite.cases) item WHERE jsonb_typeof(item->'state_check')='object'))`,
		id, run.SessionID, outcome.Outcome).Scan(&eligible)
	if err != nil {
		return pgError(err)
	}
	if !eligible {
		return api.ErrConflict
	}
	if err = pgRunEvent(ctx, tx, run, contracts.RunEvent{Type: api.BusinessOutcomeEvent, Data: data}); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "SELECT pg_notify('lamp_evolution_watch','')"); err != nil {
		return pgError(err)
	}
	return pgError(tx.Commit())
}
