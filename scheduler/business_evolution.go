package scheduler

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	"github.com/lib/pq"
)

// scheduleBusinessEvolution never enrolls a room as a source of examples.
// A bounded set of votes triggers an evaluation of the creator's own suite.
// Unlike the personal admission function, this does not claim friction_signals.
// The definition lock and partial unique index fence manual and replica races.
func (p Pulse) scheduleBusinessEvolution(ctx context.Context, tx *sql.Tx) (pulseResult, error) {
	var n, enrolled int
	err := tx.QueryRowContext(ctx, `WITH chosen AS MATERIALIZED (
	    SELECT d.id,d.latest_version,d.evolution_policy,u.id AS owner,u.tenant_subject,
	      app.id AS app_id,votes.ids
	    FROM tenant_apps app
	    JOIN agent_definitions d ON d.id=app.developer_agent_id AND d.owner_user_id=app.developer_user_id
	    JOIN users u ON u.id=d.owner_user_id
	    JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=d.id AND b.enabled
	    JOIN LATERAL (SELECT s.canary_eligible,s.cases FROM evolution_agent_suites s
	      WHERE s.user_id=u.id AND s.agent_id=d.id ORDER BY s.version DESC LIMIT 1) suite
	      ON suite.canary_eligible
	    CROSS JOIN LATERAL (SELECT max(created_at) AS last_cycle FROM evolution_campaigns c
	      WHERE c.agent_id=d.id AND c.business_app_id=app.id AND c.business_feedback_count>0) previous
	    CROSS JOIN LATERAL (SELECT array_agg(v.run_id ORDER BY v.negative_at,v.run_id) AS ids,
	      min(v.negative_at) AS oldest FROM (
	        (SELECT r.run_id,r.negative_at FROM evolution_business_runs r
	        JOIN evolution_run_outcomes o ON o.run_id=r.run_id AND o.agent_id=d.id
	          AND o.agent_version=r.agent_version AND o.had_friction
	        WHERE r.business_app_id=app.id AND r.agent_version=d.latest_version
	          AND r.negative_at IS NOT NULL AND r.consumed_at IS NULL
	          AND r.negative_at>coalesce(previous.last_cycle,'-infinity')
	          AND lamp_business_session_authorized(o.session_id)
	          AND EXISTS(SELECT FROM jsonb_array_elements(suite.cases) item
	            WHERE coalesce(item->>'event_payload','')='')
	        ORDER BY r.negative_at,r.run_id LIMIT 64)
	        UNION ALL
	        -- A coalesced batch has one review. Experiment traffic is
	        -- reserved for that experiment, never recycled as training.
	        (SELECT x.run_id,x.reviewed_at FROM evolution_briefing_reviews x
	         JOIN agent_runs r ON r.id=x.run_id AND r.agent_version=x.agent_version
	         JOIN sessions room ON room.id=r.session_id AND room.agent_id=d.id
	           AND room.app_id=x.business_app_id AND room.status='ACTIVE'
	         WHERE x.business_app_id=app.id AND x.agent_version=d.latest_version
	           AND (x.actual_decision<>x.expected_decision OR x.content_verdict='incorrect') AND x.consumed_at IS NULL
	           AND x.campaign_id IS NULL AND x.reviewed_at>coalesce(previous.last_cycle,'-infinity')
	           AND lamp_business_session_authorized(room.id)
	           AND EXISTS(SELECT FROM jsonb_array_elements(suite.cases) item
	             WHERE item->>'event_payload'<>'' AND x.expected_decision=
	               CASE WHEN item @> '{"expect_suppressed":true}' THEN 'suppress' ELSE 'publish' END)
	         ORDER BY x.reviewed_at,x.run_id LIMIT 64)
	        ORDER BY 2,1 LIMIT 64
	      ) v) votes
	    WHERE app.developer_managed AND app.status='ACTIVE' AND app.developer_canary_enabled
	      AND lamp_business_canary_authorized(app.id,d.id,u.id) AND u.tenant_subject IS NOT NULL
	      AND d.evolution_policy->>'enabled'='true'
	      AND d.evolution_policy->>'mode' IN ('SUGGEST_ONLY','AUTO_CANARY')
	      AND cardinality(votes.ids)>=coalesce(nullif((d.evolution_policy->>'signal_threshold')::int,0),3)
	      AND (previous.last_cycle IS NULL OR previous.last_cycle<=CURRENT_TIMESTAMP-interval '24 hours')
	      AND NOT EXISTS (SELECT FROM evolution_campaigns c WHERE c.agent_id=d.id
	        AND c.status IN ('QUEUED','RUNNING','PENDING_APPROVAL','CANARY_ACTIVE'))
	    ORDER BY votes.oldest,d.id LIMIT 1 FOR UPDATE OF d SKIP LOCKED FOR SHARE OF app,b,u SKIP LOCKED
	  ), classified AS (
	    -- Look up just the admitted batch through evolution_feedback_once.
	    -- A prior vote without a reason still counts towards the threshold.
	    -- Copy only allowlisted counts into the private campaign checkpoint.
	    -- Freeze the strongest gate for the entire batch. Content repairs
	    -- include the decision and conversation checks of earlier gates.
	    SELECT c.*, (c.evolution_policy - '_business_feedback_reasons' - '_briefing_gate') ||
	      CASE WHEN tally.reasons ? 'incorrect_briefing'
	           THEN '{"_briefing_gate":"training_content_v4"}'::jsonb
	           WHEN tally.reasons ?| ARRAY['false_positive','false_negative']
	           THEN '{"_briefing_gate":"training_repairs_v3"}'::jsonb
	           WHEN tally.reasons ?| ARRAY['wrong_tool','incorrect_answer','missed_context','incomplete_task']
	           THEN '{"_briefing_gate":"training_checks_v2"}'::jsonb ELSE '{}'::jsonb END ||
	      CASE WHEN tally.reasons IS NULL THEN '{}'::jsonb
	           ELSE jsonb_build_object('_business_feedback_reasons',tally.reasons) END AS snapshot
	    FROM chosen c CROSS JOIN LATERAL (
	      SELECT jsonb_object_agg(reason,n) AS reasons FROM (
	        SELECT e.data->>'reason' AS reason,count(*) AS n
	        FROM run_stream_events e
	        WHERE e.run_id=ANY(c.ids) AND e.event_type='agent.feedback.negative'
	          AND e.data->>'reason'=ANY($1::text[])
	        GROUP BY 1
	        UNION ALL
	        SELECT CASE WHEN x.content_verdict='incorrect' THEN 'incorrect_briefing'
	                    WHEN x.actual_decision='publish' THEN 'false_positive' ELSE 'false_negative' END,count(*)
	        FROM evolution_briefing_reviews x
	        WHERE x.run_id=ANY(c.ids) AND x.campaign_id IS NULL
	          AND (x.actual_decision<>x.expected_decision OR x.content_verdict='incorrect')
	        GROUP BY 1
	      ) buckets
	    ) tally
	  ), admitted AS (
	    INSERT INTO evolution_campaigns(user_id,tenant_subject,agent_id,baseline_version,operation_id,status,policy,business_feedback_count)
	    SELECT owner,convert_from(tenant_subject,'UTF8'),id,latest_version,
	      'BUSINESS_FEEDBACK.'||gen_random_uuid()::text,'QUEUED',snapshot,cardinality(ids) FROM classified
	    ON CONFLICT DO NOTHING RETURNING agent_id,business_app_id,business_feedback_count
	  ), counted AS (
	    UPDATE evolution_business_runs r SET consumed_at=clock_timestamp()
	      FROM chosen c JOIN admitted a ON a.agent_id=c.id AND a.business_app_id=c.app_id
	      WHERE r.run_id=ANY(c.ids) AND r.consumed_at IS NULL RETURNING 1
	  ), counted_briefings AS (
	    UPDATE evolution_briefing_reviews x SET consumed_at=clock_timestamp()
	      FROM chosen c JOIN admitted a ON a.agent_id=c.id AND a.business_app_id=c.app_id
	      WHERE x.run_id=ANY(c.ids) AND x.consumed_at IS NULL AND x.campaign_id IS NULL
	        AND (x.actual_decision<>x.expected_decision OR x.content_verdict='incorrect') RETURNING 1
	  ) SELECT (SELECT count(*) FROM counted)+(SELECT count(*) FROM counted_briefings),
	       coalesce((SELECT business_feedback_count FROM admitted),0)`,
		pq.Array(api.FeedbackReasonNames())).Scan(&n, &enrolled)
	if err != nil {
		return noWork, fmt.Errorf("schedule business evolution: %w", err)
	}
	// applyOne rolls back noWork. Do not publish a stale or partial count
	// when another scheduler or an erasure consumed a receipt first.
	if n == 0 || n != enrolled {
		return noWork, nil
	}
	return queued, nil
}
