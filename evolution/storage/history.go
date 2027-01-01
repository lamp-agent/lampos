package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lib/pq"
)

const manualRollback = "creator_requested_rollback"

// Select the bounded page before joining any evidence. A cursor outside
// this owner's Agent and window behaves exactly like an unknown cursor.
const historyPage = `WITH page AS MATERIALIZED (
 SELECT id,baseline_version,winner,status,policy,reason,created_at,updated_at,business_feedback_count
 FROM evolution_campaigns WHERE user_id=$1 AND agent_id=$2
 AND created_at BETWEEN transaction_timestamp()-$3::integer*interval '24 hours' AND transaction_timestamp()
 AND (created_at,id) < (SELECT 'infinity'::timestamptz,NULL::uuid WHERE $4::uuid IS NULL
    UNION ALL SELECT created_at,id FROM evolution_campaigns
    WHERE id=$4 AND user_id=$1 AND agent_id=$2 AND created_at<=transaction_timestamp())
 ORDER BY created_at DESC,id DESC LIMIT $5
)
SELECT p.id,p.baseline_version,coalesce(p.winner,0),p.status,p.policy,p.reason,p.created_at,p.updated_at,p.business_feedback_count,
 coalesce(e.ordinal,0),coalesce(e.candidate_version,0),coalesce(e.gate_verdict,''),
 CASE WHEN p.status IN ('PROMOTED','REJECTED','FAILED','ROLLED_BACK') THEN e.scorecard->'evidence' END
FROM page p LEFT JOIN evolution_candidates e ON e.campaign_id=p.id AND e.agent_id=$2
ORDER BY p.created_at DESC,p.id DESC,e.ordinal`

func (s *Postgres) ListHistory(ctx context.Context, o api.Scope, agent string, query wire.HistoryQuery) ([]wire.Campaign, error) {
	if !query.Valid() || api.IsSystemAgentID(agent) {
		return nil, api.ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	d, err := owned(ctx, tx, o, agent, false)
	if err != nil {
		return nil, err
	}
	var before any
	if query.Before != "" {
		before = query.Before
	}
	rows, err := tx.QueryContext(ctx, historyPage, d.user, agent, query.Days, before, wire.HistoryPageSize)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	page := make([]wire.Campaign, 0)
	var closed []string
	for rows.Next() {
		var c wire.Campaign
		var p wire.CandidateHistory
		var policy, raw []byte
		var reason string
		if err = rows.Scan(&c.ID, &c.BaselineVersion, &c.Winner, &c.Status, &policy, &reason, &c.CreatedAt, &c.UpdatedAt, &c.BusinessFeedbackCount,
			&p.Ordinal, &p.Version, &p.Verdict, &raw); err != nil {
			return nil, err
		}
		if len(page) == 0 || page[len(page)-1].ID != c.ID {
			c.AgentID = agent
			c.History = &wire.CampaignHistory{Candidates: []wire.CandidateHistory{}}
			if json.Unmarshal(policy, &c.Policy) != nil {
				return nil, api.ErrConflict
			}
			projectHistoryReason(&c, reason)
			if c.Status == wire.RolledBack || c.Status == wire.Promoted {
				closed = append(closed, c.ID)
			}
			page = append(page, c)
		}
		if p.Ordinal == 0 {
			continue
		}
		if p.Verdict != wire.Passed && p.Verdict != wire.Rejected {
			p.Verdict = ""
		}
		if p.Version > 0 && p.Verdict != "" && wire.HistoryFrozen(c.Status) && len(raw) > 0 {
			q := wire.ArenaRequest{CampaignID: c.ID, AgentID: agent, BaselineVersion: c.BaselineVersion, CandidateVersion: p.Version}
			arena.HistoricalMeasurements(q, raw, &p)
		}
		h := page[len(page)-1].History
		h.Candidates = append(h.Candidates, p)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if len(closed) > 0 {
		if err = readHistoryReceipts(ctx, tx, d.user, agent, closed, page); err != nil {
			return nil, err
		}
	}
	return page, tx.Commit()
}

// Match recorded decisions exactly. Worker failures already use short codes.
// Neither a verdict nor a missing measurement identifies the reason by itself.
func projectHistoryReason(c *wire.Campaign, reason string) {
	switch reason {
	case "both cohorts met the clean rollout threshold":
		reason = "canary_passed"
	case "both cohorts met the statistical non-inferiority threshold":
		reason = "statistical_gate_passed"
	case "required briefing and conversation cohorts met rollout policy":
		reason = "briefing_gate_passed"
	case "canary deadline elapsed without a promotion decision":
		reason = "canary_expired"
	case "canary friction or failure rate exceeded policy":
		reason = "quality_regression"
	case "statistical evidence of canary friction or failure above policy margin":
		reason = "statistical_regression"
	case "canary briefing or conversation regression exceeded policy":
		reason = "briefing_regression"
	case "canary briefing content regression exceeded policy: incorrect_briefing":
		reason = "briefing_content_regression"
	case "canary business outcome regression: duplicate", "canary business outcome regression: unintended",
		"canary business outcome regression: failure_rate":
		reason = "business_regression"
	case "promotion evidence could not be verified":
		reason = "unverified_promotion_evidence"
	case "no candidate passed the arena":
		reason = "no_candidate_passed"
	case "baseline replaced":
		reason = "baseline_replaced"
	case "baseline or policy replaced during rollout":
		reason = "baseline_or_policy_replaced"
	case "evolution policy changed":
		reason = "policy_changed"
	case "agent suite replaced":
		reason = "suite_replaced"
	case "business audience authorization revoked":
		reason = "business_access_revoked"
	case "tool replay policy changed during rollout":
		reason = "tool_replay_policy_changed"
	default:
		if label, ok := strings.CutPrefix(reason, "canary feedback rate exceeded policy: "); ok && api.FeedbackReason(label).Valid() {
			reason = "feedback_regression"
		}
	}
	c.Reason, c.History.ManualRollback = wire.HistoryDecision(c.Status, reason)
}

// Count posted business receipts, not inferred successes or offline scores.
// Unlike a live promotion check this must accept a now-archived revision.
// Enrollment pins the original arm. Current app and room grants still apply.
const historyReceipts = `WITH observed AS (
 SELECT c.id, e.agent_version, CASE
  WHEN r.status='CANCELED' AND receipt.n=0 AND r.lease_epoch<=1 AND r.checkpoint_step=0
    AND r.checkpoint_phase IS DISTINCT FROM 'TOOL_DISPATCHING'
    AND NOT coalesce(r.checkpoint ? 'tool_intent',false) AND NOT coalesce(receipt.tool_seen,false)
  THEN 'canceled'
  WHEN b.run_id IS NOT NULL AND r.agent_version=e.agent_version
   AND coalesce(r.checkpoint->>'agent_version',e.agent_version::text)=e.agent_version::text
   AND receipt.n=1 AND (
     (r.status='COMPLETED' AND r.checkpoint->>'agent_version'=e.agent_version::text)
     OR (r.status IN ('CANCELED','FAILED','QUARANTINED_POISON_PILL') AND receipt.outcome<>'succeeded'
       AND ((r.status='CANCELED' AND (r.lease_epoch>1 OR r.checkpoint_step>0))
         OR r.checkpoint_phase='TOOL_DISPATCHING' OR r.checkpoint ? 'tool_intent' OR receipt.tool_seen)))
   AND receipt.outcome IN ('succeeded','failed','duplicate','unintended','human_handoff')
  THEN receipt.outcome ELSE 'pending' END AS outcome
 FROM evolution_campaigns c
 JOIN evolution_agent_suites t ON t.agent_id=c.agent_id AND t.user_id=c.user_id AND t.version=c.suite_version
 JOIN evolution_canary_enrollments e ON e.campaign_id=c.id AND e.business_app_id=c.business_app_id
 JOIN agent_runs r ON r.id=e.run_id
 JOIN sessions s ON s.id=r.session_id AND s.agent_id=c.agent_id AND s.app_id=c.business_app_id
 LEFT JOIN evolution_business_runs b ON b.run_id=e.run_id AND b.business_app_id=c.business_app_id AND b.agent_version=e.agent_version
 LEFT JOIN LATERAL (
   SELECT count(*) FILTER (WHERE j.event_type=$4) n, bool_or(j.event_type<>$4) tool_seen,
    min(j.data->>'outcome') FILTER (
     WHERE j.event_type=$4 AND j.data=jsonb_build_object('outcome',j.data->>'outcome')) outcome
   FROM run_stream_events j WHERE j.run_id=e.run_id AND j.session_id=r.session_id
     AND j.event_type IN ($4,'tool.call','agent.tool.started','tool.result')
 ) receipt ON true
 WHERE c.id=ANY($1::uuid[]) AND c.user_id=$2 AND c.agent_id=$3
 AND c.status IN ('PROMOTED','ROLLED_BACK') AND e.agent_version IN (c.baseline_version,c.winner)
 AND lamp_business_canary_authorized(c.business_app_id,c.agent_id,c.user_id) AND lamp_business_session_authorized(s.id)
 AND r.origin='USER_TURN' AND r.run_kind='TURN' AND r.traffic_class='LIVE' AND r.bot_hop_count=0
 AND r.input#>>'{participant,actor_type}'='HUMAN' AND r.trigger_external_message_id IS NOT NULL
 AND r.tenant_subject=convert_to('app.'||s.app_id,'UTF8') AND jsonb_path_exists(t.cases,'$[*].state_check')
)
SELECT id,agent_version,count(*) FILTER(WHERE outcome='succeeded'),count(*) FILTER(WHERE outcome='failed'),
 count(*) FILTER(WHERE outcome='duplicate'),count(*) FILTER(WHERE outcome='unintended'),
 count(*) FILTER(WHERE outcome='human_handoff'),count(*) FILTER(WHERE outcome='pending')
FROM observed WHERE outcome<>'canceled' GROUP BY id,agent_version`

func readHistoryReceipts(ctx context.Context, tx *sql.Tx, user, agent string, ids []string, page []wire.Campaign) error {
	rows, err := tx.QueryContext(ctx, historyReceipts, pq.Array(ids), user, agent, api.BusinessOutcomeEvent)
	if err != nil {
		return err
	}
	defer rows.Close()
	byID := map[string]*wire.Campaign{}
	for i := range page {
		byID[page[i].ID] = &page[i]
	}
	for rows.Next() {
		var id string
		var version int
		var arm wire.BusinessOutcomeCohort
		if err := rows.Scan(&id, &version, &arm.Succeeded, &arm.Failed, &arm.Duplicate, &arm.Unintended, &arm.HumanHandoff, &arm.Pending); err != nil {
			return err
		}
		c := byID[id]
		if c == nil {
			return api.ErrConflict
		}
		if c.History.BusinessReceipts == nil {
			c.History.BusinessReceipts = &wire.BusinessOutcomeTrial{}
		}
		switch version {
		case c.BaselineVersion:
			c.History.BusinessReceipts.Baseline = arm
		case c.Winner:
			c.History.BusinessReceipts.Candidate = arm
		default:
			return api.ErrConflict
		}
	}
	return rows.Err()
}
