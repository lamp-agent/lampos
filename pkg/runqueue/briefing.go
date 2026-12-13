package runqueue

import (
	"context"
	"database/sql"
	"strconv"

	"github.com/lamp-agent/lampos/api"
)

// BriefingEvidence is internal to the authorized reader and writer. Neither
// human choice may be included in event status. Open gates new evidence,
// including completion of a previously unassessed publication.
type BriefingEvidence struct {
	Expected       string
	Actual         string
	ContentVerdict string
	Open           bool
}

// ReadBriefingEvidence checks the same window and canonical decision for
// status and submission. Both callers must first authorize the subscribed
// human and room. Only submission locks the review, after the definition
// fence. A previously recorded vote stays idempotent after rollout ends.
func ReadBriefingEvidence(ctx context.Context, tx *sql.Tx, runID, sessionID, appID, agentID string, forUpdate bool) (BriefingEvidence, error) {
	var evidence BriefingEvidence
	var status string
	var step int
	var matches bool
	lock := ""
	if forUpdate {
		lock = " FOR UPDATE OF x"
	}
	err := tx.QueryRowContext(ctx, `SELECT r.status,r.checkpoint_step,
		coalesce(x.actual_decision,''),coalesce(x.expected_decision,''),coalesce(x.content_verdict,''),
		coalesce(r.agent_version=x.agent_version AND r.checkpoint->>'agent_version'=x.agent_version::text
		 AND r.checkpoint->>'checkpoint_version'=$3,false),
		CASE WHEN x.campaign_id IS NULL THEN EXISTS (
		 SELECT FROM agent_definitions a WHERE a.id=$4 AND a.latest_version=x.agent_version
		) ELSE EXISTS (
		 SELECT FROM evolution_campaigns c WHERE c.id=x.campaign_id AND c.agent_id=$4
		   AND c.business_app_id=x.business_app_id AND c.status='CANARY_ACTIVE'
		   AND x.agent_version IN (c.baseline_version,c.winner)
		) END
		FROM evolution_briefing_reviews x JOIN agent_runs r ON r.id=x.run_id
		WHERE x.run_id=$1 AND x.business_app_id=$2 AND r.session_id=$5
		  AND lamp_business_session_authorized(r.session_id)`+lock,
		runID, appID, strconv.Itoa(api.BriefingCheckpointVersion), agentID, sessionID).
		Scan(&status, &step, &evidence.Actual, &evidence.Expected, &evidence.ContentVerdict, &matches, &evidence.Open)
	if err != nil {
		return BriefingEvidence{}, err
	}
	if evidence.Expected != "" || !evidence.Open {
		// The first vote already verified the canonical event. An authorized
		// retry remains idempotent even after the review window closes.
		evidence.Open = evidence.Open && evidence.Actual == "publish" && evidence.Expected == "publish" &&
			evidence.ContentVerdict == "" && matches && step > 0 && status == "COMPLETED"
		return evidence, nil
	}
	if !matches || step < 1 || status != "COMPLETED" && status != "COMPLETED_SUPPRESSED" {
		return BriefingEvidence{}, api.ErrConflict
	}

	// The last room message can belong to a later customer turn. Only
	// the original committed step can prove a publication or suppression.
	var present, published bool
	err = tx.QueryRowContext(ctx, `SELECT count(*)<>0, count(*) FILTER (
		WHERE role='assistant' AND modality='TEXT' AND text_content<>''
		AND participant->>'actor_type'='AGENT' AND participant->>'actor_id'=$3
		AND external_message_id='lamp:event:'||id::text AND tool_payload->>'lamp_eval_proactive'='true'
		AND tool_payload->>'lamp_untrusted_source'='derived_answer')=1
		FROM session_events WHERE session_id=$1 AND id=$2`, sessionID, api.RunEventID(runID, step, 0), agentID).
		Scan(&present, &published)
	if err != nil {
		return BriefingEvidence{}, err
	}
	switch {
	case status == "COMPLETED" && published:
		evidence.Actual = "publish"
	case status == "COMPLETED_SUPPRESSED" && !present:
		evidence.Actual = "suppress"
	default:
		return BriefingEvidence{}, api.ErrConflict
	}
	return evidence, nil
}
