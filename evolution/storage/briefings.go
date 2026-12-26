package storage

import (
	"context"
	"database/sql"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

// Read only the required populations, from the immutable campaign pin. An
// event-only benchmark does not require answering unrelated customer chats.
// A personal experiment never uses business reviews, even with event cases.
const briefingRequirements = `
 SELECT c.business_app_id IS NOT NULL,
        coalesce(bool_or(NOT (item ? 'event_payload')),false),
        coalesce(bool_or(jsonb_typeof(item->'state_check')='object'),false),
        coalesce(bool_or(item ? 'event_payload' AND NOT item @> '{"expect_suppressed":true}'),false),
        coalesce(bool_or(item ? 'event_payload' AND item @> '{"expect_suppressed":true}'),false)
 FROM evolution_campaigns c
 LEFT JOIN evolution_agent_suites s ON c.business_app_id IS NOT NULL AND s.user_id=c.user_id
   AND s.agent_id=c.agent_id AND s.version=c.suite_version
 LEFT JOIN LATERAL jsonb_array_elements(s.cases) item ON true
 WHERE c.id=$1 GROUP BY c.id`

// Start from every enrollment, including unfinished and unreviewed batches.
// A committed cancellation is neither a sample nor a system failure. Before
// its first checkpoint a run may fail without an execution revision. Count
// this against the admitted arm, but never accept an unattested success.
// A reviewed run must agree with both the terminal and the actual revision.
// No prompt, event body, answer or reviewer identity leaves this query.
const briefingOutcomes = `
 WITH classified AS MATERIALIZED (
 SELECT b.agent_version, b.content_verdict,
   CASE
    WHEN (r.origin='PROACTIVE_EVENT_BATCH' AND r.run_kind='TURN' AND r.traffic_class='LIVE'
       AND r.input @> '{"analysis_only":true,"participant":{"actor_type":"HUMAN"}}'
       AND r.tenant_subject=convert_to('app.'||s.app_id,'UTF8')
       AND s.evolution_version=b.agent_version AND NOT v.rolled_back
       AND ((b.agent_version=c.baseline_version AND v.lifecycle_state='ACTIVE')
         OR (b.agent_version=c.winner AND v.lifecycle_state='CANARY' AND v.parent_version=c.baseline_version))
       AND r.agent_version IN (0,b.agent_version)
       AND coalesce(r.checkpoint->>'agent_version',b.agent_version::text)=b.agent_version::text) IS NOT TRUE THEN 'pending'
    WHEN r.status='CANCELED' AND b.reviewed_at IS NULL THEN 'canceled'
    WHEN r.status IN ('FAILED','QUARANTINED_POISON_PILL') AND b.reviewed_at IS NULL THEN 'failed'
    WHEN b.reviewed_at IS NULL OR r.agent_version<>b.agent_version
       OR (r.checkpoint->>'agent_version') IS DISTINCT FROM b.agent_version::text THEN 'pending'
    WHEN r.status='COMPLETED' AND b.actual_decision='publish'
       THEN CASE b.expected_decision WHEN 'publish' THEN 'tp' WHEN 'suppress' THEN 'fp' ELSE 'pending' END
    WHEN r.status='COMPLETED_SUPPRESSED' AND b.actual_decision='suppress'
       THEN CASE b.expected_decision WHEN 'publish' THEN 'fn' WHEN 'suppress' THEN 'tn' ELSE 'pending' END
    ELSE 'pending'
   END AS outcome
 FROM evolution_briefing_reviews b
 JOIN evolution_campaigns c ON c.id=b.campaign_id AND c.business_app_id=b.business_app_id
 JOIN agent_runs r ON r.id=b.run_id
 JOIN sessions s ON s.id=r.session_id AND s.agent_id=c.agent_id AND s.app_id=c.business_app_id
 LEFT JOIN agent_versions v ON v.agent_id=s.agent_id AND v.version=b.agent_version
 WHERE b.campaign_id=$1 AND c.status='CANARY_ACTIVE'
   AND b.agent_version IN (c.baseline_version,c.winner) AND lamp_business_session_authorized(s.id)
 )
 SELECT agent_version,count(*) FILTER(WHERE outcome='pending'),count(*) FILTER(WHERE outcome='failed'),
   count(*) FILTER(WHERE outcome='tp'),count(*) FILTER(WHERE outcome='fp'),
   count(*) FILTER(WHERE outcome='tn'),count(*) FILTER(WHERE outcome='fn'),
   count(*) FILTER(WHERE outcome='tp' AND content_verdict='correct'),
   count(*) FILTER(WHERE outcome='tp' AND content_verdict='incorrect')
 FROM classified GROUP BY agent_version`

type trialRequirements struct {
	business  bool
	chat      bool
	outcomes  *wire.BusinessOutcomeTrial
	briefings *wire.BriefingTrial
}

// The dashboard and the watchdog consume the same aggregate, never a
// customer-provided score. The watchdog holds the definition and campaign
// locks through its decision, fencing new enrollments and review writes.
func trialRequirementsFor(ctx context.Context, tx *sql.Tx, c wire.Campaign) (trialRequirements, error) {
	var req trialRequirements
	var b wire.BriefingTrial
	var needsOutcomes bool
	if err := tx.QueryRowContext(ctx, briefingRequirements, c.ID).Scan(&req.business, &req.chat, &needsOutcomes, &b.RequiresPublish, &b.RequiresSuppress); err != nil {
		return req, err
	}
	if !req.business {
		return req, nil
	}
	if c.AgentSuite == nil || !req.chat && !b.RequiresPublish && !b.RequiresSuppress {
		return req, api.ErrConflict
	}
	if needsOutcomes {
		if !req.chat {
			return req, api.ErrConflict
		}
		outcomes, err := readBusinessOutcomes(ctx, tx, c)
		if err != nil {
			return req, err
		}
		req.outcomes = outcomes
	}
	if !b.RequiresPublish && !b.RequiresSuppress {
		return req, nil
	}
	rows, err := tx.QueryContext(ctx, briefingOutcomes, c.ID)
	if err != nil {
		return req, err
	}
	defer rows.Close()
	for rows.Next() {
		var version int
		var arm wire.BriefingCohort
		if err := rows.Scan(&version, &arm.Pending, &arm.Failed, &arm.TruePositives, &arm.FalsePositives, &arm.TrueNegatives, &arm.FalseNegatives,
			&arm.ContentCorrect, &arm.ContentIncorrect); err != nil {
			return req, err
		}
		switch version {
		case c.BaselineVersion:
			b.Baseline = arm
		case c.Winner:
			b.Candidate = arm
		default:
			return req, api.ErrConflict
		}
	}
	req.briefings = &b
	return req, rows.Err()
}
