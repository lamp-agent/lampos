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
)

// The dashboard and the watchdog must count the very same enrollment receipts.
// An invitation, a session or an offline evaluation contributes no observations.
const cohortOutcomes = `
 FROM evolution_canary_enrollments enrollment JOIN evolution_campaigns c ON c.id=enrollment.campaign_id
 JOIN evolution_run_outcomes o ON o.run_id=enrollment.run_id AND o.agent_version=enrollment.agent_version
 JOIN agent_runs r ON r.id=o.run_id AND r.user_id=o.user_id AND r.session_id=o.session_id
 JOIN sessions assigned ON assigned.id=o.session_id AND assigned.agent_id=o.agent_id
 JOIN users member ON member.id=o.user_id JOIN users author ON author.id=c.user_id
 WHERE c.id=$1 AND o.agent_id=c.agent_id AND o.agent_version IN (c.baseline_version,c.winner)
 AND CASE WHEN c.business_app_id IS NULL THEN
      enrollment.business_app_id IS NULL AND assigned.app_id IS NULL
      AND assigned.evolution_version=o.agent_version AND author.tenant_id=member.tenant_id
 ELSE enrollment.business_app_id=c.business_app_id AND assigned.app_id=c.business_app_id
      AND o.agent_version=assigned.evolution_version
      AND r.agent_version=o.agent_version AND lamp_business_session_authorized(assigned.id)
 END`

func trialDeadline(ctx context.Context, tx *sql.Tx, c wire.Campaign) (*time.Time, bool, error) {
	if c.Policy.MaxCanaryDays == 0 {
		return nil, false, nil
	}
	var end time.Time
	var expired bool
	// Use database time for both endpoints. A day here always means 24 hours.
	err := tx.QueryRowContext(ctx, `SELECT deadline,clock_timestamp()>=deadline FROM
		(SELECT canary_started_at+$2::int*interval '24 hours' AS deadline
		 FROM evolution_campaigns WHERE id=$1 AND status='CANARY_ACTIVE') bounds`,
		c.ID, c.Policy.MaxCanaryDays).Scan(&end, &expired)
	return &end, expired, err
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
	t.Deadline, _, err = trialDeadline(ctx, tx, c)
	if err != nil {
		return nil, err
	}
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE o.agent_version=c.baseline_version),count(*) FILTER(WHERE o.agent_version=c.winner)`+cohortOutcomes, c.ID).Scan(&t.BaselineRuns, &t.CandidateRuns); err != nil {
		return nil, err
	}
	req, err := trialRequirementsFor(ctx, tx, c)
	if err != nil {
		return nil, err
	}
	t.BusinessTraffic, t.Briefings = req.business, req.briefings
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
	_, expired, err := trialDeadline(ctx, tx, c)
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
