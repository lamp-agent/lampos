package storage

import (
	"context"
	"database/sql"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

// Start from admissions, not submitted receipts: missing receipts must block
// promotion. A run that failed before committing its first checkpoint counts
// against its admitted arm. A success needs the actual execution revision.
// Multiple, malformed or contradictory receipts never increase sample size.
// Match RecordBusinessOutcome on terminal runs at risk of external effects.
// AdvanceClaim and pgCancelReserved each bump the lease epoch. A canceled
// run past its first claim, or a failing run that reached a tool, needs a
// backend verdict. The tool intent may already have been cleared, so check
// the durable call/result events as well. Never reward a failed execution.
const businessOutcomes = `
 WITH classified AS MATERIALIZED (
 SELECT e.agent_version,
   CASE
    WHEN (r.origin='USER_TURN' AND r.run_kind='TURN' AND r.traffic_class='LIVE'
       AND r.input#>>'{participant,actor_type}'='HUMAN' AND r.bot_hop_count=0
       AND r.trigger_external_message_id IS NOT NULL
       AND r.tenant_subject=convert_to('app.'||s.app_id,'UTF8')
       AND s.evolution_version=e.agent_version AND b.run_id IS NOT NULL
       AND NOT v.rolled_back AND ((v.version=c.baseline_version AND v.lifecycle_state='ACTIVE')
         OR (v.version=c.winner AND v.lifecycle_state='CANARY' AND v.parent_version=c.baseline_version))
       AND r.agent_version IN (0,e.agent_version)
       AND coalesce(r.checkpoint->>'agent_version',e.agent_version::text)=e.agent_version::text) IS NOT TRUE THEN 'pending'
    WHEN r.status IN ('CANCELED','FAILED','QUARANTINED_POISON_PILL')
       AND ((r.status='CANCELED' AND (r.lease_epoch>1 OR r.checkpoint_step>0))
         OR r.checkpoint_phase='TOOL_DISPATCHING' OR r.checkpoint ? 'tool_intent' OR receipt.tool_seen)
       THEN CASE WHEN r.agent_version=e.agent_version AND receipt.n=1
         AND receipt.outcome IN ('failed','duplicate','unintended','human_handoff')
         THEN receipt.outcome ELSE 'pending' END
    WHEN r.status='CANCELED' AND receipt.n=0 THEN 'canceled'
    WHEN r.status IN ('FAILED','QUARANTINED_POISON_PILL') AND receipt.n=0 THEN 'failed'
    WHEN r.status='COMPLETED' AND r.agent_version=e.agent_version
       AND r.checkpoint->>'agent_version'=e.agent_version::text AND receipt.n=1
       AND receipt.outcome IN ('succeeded','failed','duplicate','unintended','human_handoff')
       THEN receipt.outcome
    ELSE 'pending'
   END AS outcome
 FROM evolution_canary_enrollments e
 JOIN evolution_campaigns c ON c.id=e.campaign_id AND c.business_app_id=e.business_app_id
 JOIN agent_runs r ON r.id=e.run_id
 JOIN sessions s ON s.id=r.session_id AND s.agent_id=c.agent_id AND s.app_id=c.business_app_id
 LEFT JOIN evolution_business_runs b ON b.run_id=e.run_id AND b.business_app_id=c.business_app_id
   AND b.agent_version=e.agent_version
 LEFT JOIN agent_versions v ON v.agent_id=c.agent_id AND v.version=e.agent_version
 LEFT JOIN LATERAL (
   SELECT count(*) FILTER (WHERE j.event_type=$2) AS n,
     bool_or(j.event_type<>$2) AS tool_seen,
     min(j.data->>'outcome') FILTER (
       WHERE j.event_type=$2 AND j.data=jsonb_build_object('outcome',j.data->>'outcome')) AS outcome
   FROM run_stream_events j WHERE j.run_id=e.run_id AND j.session_id=r.session_id
     AND j.event_type IN ($2,'tool.call','agent.tool.started','tool.result')
 ) receipt ON true
 WHERE e.campaign_id=$1 AND c.status='CANARY_ACTIVE'
   AND e.agent_version IN (c.baseline_version,c.winner) AND lamp_business_session_authorized(s.id)
 )
 SELECT agent_version,count(*) FILTER(WHERE outcome='succeeded'),count(*) FILTER(WHERE outcome='failed'),
   count(*) FILTER(WHERE outcome='duplicate'),count(*) FILTER(WHERE outcome='unintended'),
   count(*) FILTER(WHERE outcome='human_handoff'),count(*) FILTER(WHERE outcome='pending')
 FROM classified GROUP BY agent_version`

func readBusinessOutcomes(ctx context.Context, tx *sql.Tx, c wire.Campaign) (*wire.BusinessOutcomeTrial, error) {
	rows, err := tx.QueryContext(ctx, businessOutcomes, c.ID, api.BusinessOutcomeEvent)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var outcomes wire.BusinessOutcomeTrial
	for rows.Next() {
		var version int
		var arm wire.BusinessOutcomeCohort
		if err := rows.Scan(&version, &arm.Succeeded, &arm.Failed, &arm.Duplicate, &arm.Unintended,
			&arm.HumanHandoff, &arm.Pending); err != nil {
			return nil, err
		}
		switch version {
		case c.BaselineVersion:
			outcomes.Baseline = arm
		case c.Winner:
			outcomes.Candidate = arm
		default:
			return nil, api.ErrConflict
		}
	}
	return &outcomes, rows.Err()
}
