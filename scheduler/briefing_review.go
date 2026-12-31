package scheduler

import (
	"context"
	"database/sql"
	"fmt"
)

// sessionGrant already holds the definition, session, binding and application
// locks. Enroll the batch under the exact behavior the room may run. Without
// consent or an eligible suite, delivery still works but cannot train a model.
// A later opt-in, suite update or campaign cannot enroll an older batch.
func enrollBriefingReview(ctx context.Context, tx *sql.Tx, sid, rid string) error {
	// Subscriptions can outlive the rollout that created their room. As for
	// the first interactive turn, pin an unassigned or revoked room to the
	// current baseline. Never switch a valid historical assignment.
	_, err := tx.ExecContext(ctx, `UPDATE sessions s SET evolution_version=c.baseline_version
		FROM evolution_campaigns c JOIN agent_definitions a ON a.id=c.agent_id
		JOIN evolution_agent_suites v ON v.agent_id=c.agent_id AND v.user_id=c.user_id AND v.version=c.suite_version
		WHERE s.id=$1 AND s.agent_id=c.agent_id AND s.app_id=c.business_app_id
		  AND c.status='CANARY_ACTIVE' AND c.baseline_version=a.latest_version
		  AND (s.evolution_version IS NULL OR EXISTS(SELECT FROM agent_versions old
		    WHERE old.agent_id=s.agent_id AND old.version=s.evolution_version AND old.rolled_back))
		  AND lamp_business_session_authorized(s.id)
		  AND EXISTS(SELECT FROM jsonb_array_elements(v.cases) item WHERE item->>'event_payload'<>'')`, sid)
	if err != nil {
		return fmt.Errorf("bind subscribed room to experiment: %w", err)
	}
	// A closed cohort stops collecting evidence. Keep ordinary reviews
	// available for new baseline briefings without linking them to the trial.
	_, err = tx.ExecContext(ctx, `INSERT INTO evolution_briefing_reviews
		(run_id,business_app_id,agent_version,campaign_id)
		SELECT $2,s.app_id,coalesce(pin.version,a.latest_version),c.id
		FROM sessions s JOIN agent_definitions a ON a.id=s.agent_id
		LEFT JOIN agent_versions pin ON pin.agent_id=a.id
		 AND pin.version=lamp_business_pin(s.id,s.agent_id,s.app_id,s.evolution_version,true)
		 AND NOT pin.rolled_back AND pin.lifecycle_state IN ('ACTIVE','CANARY','ARCHIVED')
		LEFT JOIN evolution_campaigns c ON c.agent_id=a.id AND c.status='CANARY_ACTIVE' AND c.enrollment_closed_at IS NULL
		JOIN LATERAL (
		  SELECT v.cases,v.canary_eligible FROM evolution_agent_suites v
		  WHERE v.user_id=a.owner_user_id AND v.agent_id=a.id
		    AND (c.id IS NULL OR v.version=c.suite_version)
		  ORDER BY v.version DESC LIMIT 1
		) suite ON suite.canary_eligible
		WHERE s.id=$1 AND lamp_business_session_authorized(s.id)
		  AND EXISTS(SELECT FROM jsonb_array_elements(suite.cases) item WHERE item->>'event_payload'<>'')
		  AND CASE WHEN c.id IS NULL THEN coalesce(pin.version,a.latest_version)=a.latest_version
		           ELSE c.business_app_id=s.app_id AND c.baseline_version=a.latest_version
		            AND pin.version IN (c.baseline_version,c.winner) END`, sid, rid)
	if err != nil {
		return fmt.Errorf("enroll business event batch: %w", err)
	}
	return nil
}
