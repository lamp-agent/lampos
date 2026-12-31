package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/evolution/rollout"
)

// The dashboard and the watchdog must count the very same enrollment receipts.
// An invitation, a session or an offline evaluation contributes no observations.
const cohortOutcomes = `
 FROM evolution_canary_enrollments enrollment JOIN evolution_campaigns c ON c.id=enrollment.campaign_id
 JOIN evolution_run_outcomes o ON o.run_id=enrollment.run_id AND o.agent_version=enrollment.agent_version
 JOIN agent_runs r ON r.id=o.run_id AND r.user_id=o.user_id AND r.session_id=o.session_id
 JOIN sessions assigned ON assigned.id=o.session_id AND assigned.agent_id=o.agent_id
 JOIN users member ON member.id=o.user_id JOIN users author ON author.id=c.user_id
 LEFT JOIN evolution_business_runs v ON v.run_id=o.run_id AND v.business_app_id=c.business_app_id
      AND v.agent_version=o.agent_version AND v.negative_at IS NOT NULL
 LEFT JOIN run_stream_events vote ON vote.run_id=v.run_id AND vote.event_type='agent.feedback.negative'
 WHERE c.id=$1 AND o.agent_id=c.agent_id AND o.agent_version IN (c.baseline_version,c.winner)
 AND CASE WHEN c.business_app_id IS NULL THEN
      enrollment.business_app_id IS NULL AND assigned.app_id IS NULL
      AND assigned.evolution_version=o.agent_version AND author.tenant_id=member.tenant_id
 ELSE enrollment.business_app_id=c.business_app_id AND assigned.app_id=c.business_app_id
      AND o.agent_version=assigned.evolution_version
      AND r.agent_version=o.agent_version AND lamp_business_session_authorized(assigned.id)
 END`

// The enrollment, business projection and evolution_feedback_once index
// admit at most one row per run. Count only projected votes, including a
// legacy vote with no reason. Neither event bodies nor actor IDs leave SQL.
// The definition lock fences new inbox references during a decision. A
// scheduler can still replace an inbox row with its projection, so read the
// backlog and both cohorts together, even when no chat has finished yet.
func readConversations(ctx context.Context, tx *sql.Tx, c wire.Campaign, business bool) (rollout.Conversations, error) {
	var result rollout.Conversations
	if business {
		result.Feedback = &wire.ConversationFeedbackTrial{}
	}
	rows, err := tx.QueryContext(ctx, `WITH chats AS (
		SELECT o.agent_version,count(*) AS runs,count(*) FILTER(WHERE o.failed) AS failed,
		count(*) FILTER(WHERE o.had_friction OR v.run_id IS NOT NULL OR EXISTS(SELECT FROM friction_signals f
		 WHERE f.user_id=o.user_id AND f.agent_id=o.agent_id AND f.agent_version=o.agent_version
		 AND f.run_id=o.run_id AND f.kind<>'BROWSER_WORKFLOW_READY')) AS friction,
		count(v.run_id) AS negatives,
		count(*) FILTER(WHERE vote.data->>'reason'='incorrect_answer') AS incorrect,
		count(*) FILTER(WHERE vote.data->>'reason'='wrong_tool') AS tool,
		count(*) FILTER(WHERE vote.data->>'reason'='missed_context') AS missed,
		count(*) FILTER(WHERE vote.data->>'reason'='incomplete_task') AS incomplete,
		count(*) FILTER(WHERE vote.data->>'reason'='slow_response') AS slow
		`+cohortOutcomes+` GROUP BY o.agent_version)
		SELECT coalesce(agent_version,0),coalesce(runs,0),coalesce(failed,0),coalesce(friction,0),
		  coalesce(negatives,0),coalesce(incorrect,0),coalesce(tool,0),coalesce(missed,0),
		  coalesce(incomplete,0),coalesce(slow,0),pending
		FROM (SELECT EXISTS(SELECT FROM evolution_observation_inbox inbox
		  JOIN evolution_canary_enrollments e ON e.run_id=inbox.run_id AND e.campaign_id=$1
		  JOIN evolution_campaigns campaign ON campaign.id=e.campaign_id AND campaign.agent_id=inbox.agent_id
		  WHERE e.business_app_id IS NOT DISTINCT FROM campaign.business_app_id) AS pending) backlog
		LEFT JOIN chats ON true`, c.ID)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var version int
		var cohort rollout.Cohort
		var votes wire.ConversationFeedbackCohort
		var negatives int64
		if err := rows.Scan(&version, &cohort.Runs, &cohort.FailedRuns, &cohort.FrictionRuns,
			&negatives, &votes.IncorrectAnswer, &votes.WrongTool, &votes.MissedContext,
			&votes.IncompleteTask, &votes.SlowResponse, &result.Pending); err != nil {
			return result, err
		}
		votes.Unclassified = negatives - votes.IncorrectAnswer - votes.WrongTool - votes.MissedContext - votes.IncompleteTask - votes.SlowResponse
		switch version {
		case 0: // Empty cohorts still carry the pending flag.
		case c.BaselineVersion:
			result.Baseline = cohort
			if business {
				result.Feedback.Baseline = votes
			}
		case c.Winner:
			result.Candidate = cohort
			if business {
				result.Feedback.Candidate = votes
			}
		default:
			return result, api.ErrConflict
		}
	}
	return result, rows.Err()
}

func trialDeadline(ctx context.Context, tx *sql.Tx, c wire.Campaign) (*time.Time, *time.Time, bool, error) {
	var closed, end *time.Time
	var expired bool
	// Never reset an existing deadline on closure. Trials without a configured
	// deadline get 24 hours to settle after enrollment closes.
	err := tx.QueryRowContext(ctx, `SELECT enrollment_closed_at,deadline,coalesce(clock_timestamp()>=deadline,false) FROM
		(SELECT enrollment_closed_at,lamp_trial_deadline(canary_started_at,enrollment_closed_at,$2) AS deadline
		 FROM evolution_campaigns WHERE id=$1 AND status='CANARY_ACTIVE') bounds`,
		c.ID, c.Policy.MaxCanaryDays).Scan(&closed, &end, &expired)
	return closed, end, expired, err
}

// Derive one name-based UUID per arm. The campaign and internal owner UUID
// namespace both IDs. The normal pin_evolution_session trigger remains the
// final authority on assignment. A hash change cannot silently swap the arms.
func trialIDs(subject, user, campaign string, percent int) (string, string, error) {
	if percent == 0 {
		percent = 10
	}
	var base, candidate string
	for i := 0; i < 4096; i++ {
		sum := sha256.Sum256([]byte(fmt.Sprintf("lamp.canary.trial.v1\x00%s\x00%s\x00%d", user, campaign, i)))
		sum[6] = sum[6]&0x0f | 0x80
		sum[8] = sum[8]&0x3f | 0x80
		id := fmt.Sprintf("%x-%x-%x-%x-%x", sum[:4], sum[4:6], sum[6:8], sum[8:10], sum[10:16])
		d := sha256.Sum256([]byte(subject + "\x00" + id))
		if int(binary.BigEndian.Uint32(d[:4])%100) < percent {
			if candidate == "" {
				candidate = id
			}
		} else if base == "" {
			base = id
		}
		if base != "" && candidate != "" {
			return base, candidate, nil
		}
	}
	return "", "", api.ErrConflict
}

const trialSession = `
 FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id
 JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=s.agent_id AND b.enabled
 WHERE u.id=$1 AND NOT u.erasing AND u.traffic_class='LIVE' AND s.agent_id=$2
 AND s.kind='TASK_SUBSESSION' AND s.topology='DIRECT' AND s.app_id IS NULL
 AND s.parent_session_id IS NULL AND s.delegation_ceiling IS NULL AND s.forked_from_session_id IS NULL
 AND ((s.id=$3 AND s.evolution_version=$4) OR (s.id=$5 AND s.evolution_version=$6))`

func trialProgress(ctx context.Context, tx *sql.Tx, o api.Scope, user string, c wire.Campaign) (*wire.CanaryTrial, error) {
	var t wire.CanaryTrial
	var err error
	t.EnrollmentClosedAt, t.Deadline, _, err = trialDeadline(ctx, tx, c)
	if err != nil {
		return nil, err
	}
	req, err := trialRequirementsFor(ctx, tx, c)
	if err != nil {
		return nil, err
	}
	chat, err := readConversations(ctx, tx, c, req.business)
	if err != nil {
		return nil, err
	}
	t.BaselineRuns, t.CandidateRuns, t.Feedback = chat.Baseline.Runs, chat.Candidate.Runs, chat.Feedback
	t.BusinessTraffic, t.Briefings = req.business, req.briefings
	t.Outcomes = req.outcomes
	if t.BusinessTraffic {
		return &t, nil
	}
	base, candidate, err := trialIDs(o.UserID, user, c.ID, c.Policy.CanaryTrafficPct)
	if err != nil {
		return nil, err
	}
	var n int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FILTER (WHERE s.status='ACTIVE'),
	 coalesce(bool_or(s.status='ARCHIVED'),false)`+trialSession, user, c.AgentID, base, c.BaselineVersion, candidate, c.Winner).Scan(&n, &t.Archived); err != nil {
		return nil, err
	}
	if n == 2 {
		t.BaselineSessionID, t.CandidateSessionID = base, candidate
	}
	return &t, nil
}

// startTrial is creator-only. The caller holds both the definition and campaign
// locks. Never transplant conversation history, re-pin a primary or run a
// model on behalf of the owner. The two tasks use normal runtime authorization.
func startTrial(ctx context.Context, tx *sql.Tx, o api.Scope, user string, c wire.Campaign) (*wire.CanaryTrial, error) {
	_, _, expired, err := trialDeadline(ctx, tx, c)
	if err != nil {
		return nil, err
	}
	var business bool
	if err = tx.QueryRowContext(ctx, "SELECT business_app_id IS NOT NULL FROM evolution_campaigns WHERE id=$1", c.ID).Scan(&business); err != nil {
		return nil, err
	}
	if expired || business {
		return nil, api.ErrConflict
	}
	base, candidate, err := trialIDs(o.UserID, user, c.ID, c.Policy.CanaryTrafficPct)
	if err != nil {
		return nil, err
	}
	var dot string
	err = tx.QueryRowContext(ctx, `SELECT d.id FROM dots d JOIN users u ON u.id=d.user_id
	 JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=$2
	 JOIN agent_versions v ON v.agent_id=$2 AND v.version=$3 AND v.lifecycle_state='CANARY' AND NOT v.rolled_back AND v.parent_version=$4
	 WHERE u.id=$1 AND u.traffic_class='LIVE' AND NOT u.erasing AND b.enabled
	 FOR UPDATE OF b,d`, user, c.AgentID, c.Winner, c.BaselineVersion).Scan(&dot)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, api.ErrForbidden
	}
	if err != nil {
		return nil, err
	}
	// Respect the same reservation boundary as runtime task creation. A
	// concurrent fork/rewind may own a not-yet-materialized session ID.
	var pending bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM session_timeline_operations
	 WHERE state='PENDING' AND (session_id IN ($1,$2) OR target_child_session_id IN ($1,$2)))`, base, candidate).Scan(&pending); err != nil {
		return nil, err
	}
	if pending {
		return nil, api.ErrConflict
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO sessions(id,dot_id,agent_id,kind,title)
	 VALUES($1,$3,$4,'TASK_SUBSESSION',$5),($2,$3,$4,'TASK_SUBSESSION',$6)
	 ON CONFLICT(id) DO NOTHING`, base, candidate, dot, c.AgentID,
		fmt.Sprintf("Baseline trial · v%d", c.BaselineVersion), fmt.Sprintf("Candidate trial · v%d", c.Winner))
	if err != nil {
		return nil, err
	}
	t, err := trialProgress(ctx, tx, o, user, c)
	if err != nil {
		return nil, err
	}
	if t.BaselineSessionID != base || t.CandidateSessionID != candidate {
		return nil, api.ErrConflict
	}
	return t, nil
}
