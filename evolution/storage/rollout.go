package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/evolution/controlrpc"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/rollout"
)

// Only this pre-write failure permits falling back to a rollback in the
// current transaction. A later version or campaign conflict aborts it.
var errPromotionEvidence = fmt.Errorf("%w: rollout evidence unavailable", api.ErrConflict)

func (s *Postgres) switchRollout(ctx context.Context, tx *sql.Tx, c wire.Campaign, action string) (string, error) {
	var next string
	switch action {
	case "approve":
		if c.Status == wire.CanaryActive || c.Status == wire.Promoted {
			return c.Status, nil
		}
		if c.Status != wire.PendingApproval {
			return "", api.ErrConflict
		}
		if err := s.requireRolloutEvidence(ctx, tx, c, c.Winner); err != nil {
			return "", err
		}
		if err := setVersion(ctx, tx, c.AgentID, c.Winner, "CANDIDATE", "CANARY", false); err != nil {
			return "", err
		}
		next = wire.CanaryActive
	case "reject":
		if c.Status == wire.Rejected {
			return c.Status, nil
		}
		if c.Status != wire.PendingApproval {
			return "", api.ErrConflict
		}
		if err := setVersion(ctx, tx, c.AgentID, c.Winner, "CANDIDATE", "ARCHIVED", false); err != nil {
			return "", err
		}
		next = wire.Rejected
	case "rollback":
		if c.Status == wire.RolledBack {
			return c.Status, nil
		}
		if c.Status != wire.CanaryActive {
			return "", api.ErrConflict
		}
		if err := setVersion(ctx, tx, c.AgentID, c.Winner, "CANARY", "ARCHIVED", true); err != nil {
			return "", err
		}
		next = wire.RolledBack
	case "promote":
		if c.Status != wire.CanaryActive {
			return "", api.ErrConflict
		}
		if requiresTrialVerification(c) {
			versions, err := candidates(ctx, tx, c.ID, false)
			if err != nil {
				return "", err
			}
			c.Candidates = versions
			if err := s.requireRolloutEvidence(ctx, tx, c, c.Winner); err != nil {
				if errors.Is(err, api.ErrConflict) {
					return "", errPromotionEvidence
				}
				return "", err
			}
		}
		if err := setVersion(ctx, tx, c.AgentID, c.BaselineVersion, "ACTIVE", "ARCHIVED", false); err != nil {
			return "", err
		}
		if err := setVersion(ctx, tx, c.AgentID, c.Winner, "CANARY", "ACTIVE", false); err != nil {
			return "", err
		}
		if err := checked(tx.ExecContext(ctx, "UPDATE agent_definitions SET latest_version=$2,updated_at=clock_timestamp() WHERE id=$1 AND latest_version=$3", c.AgentID, c.Winner, c.BaselineVersion)); err != nil {
			return "", err
		}
		next = wire.Promoted
	default:
		return "", api.ErrInvalid
	}
	err := checked(tx.ExecContext(ctx, `UPDATE evolution_campaigns SET status=$2,updated_at=clock_timestamp(),canary_started_at=CASE WHEN $2='CANARY_ACTIVE' THEN clock_timestamp() ELSE canary_started_at END WHERE id=$1 AND status=$3`, c.ID, next, c.Status))
	return next, err
}

// Pending campaigns can predate the executable gate. Re-read their original
// cases before projecting actionable controls and again under the rollout locks.
func missingExecution(ctx context.Context, tx *sql.Tx, id string, candidate wire.Candidate) (bool, error) {
	if !arena.ReadyForRollout(candidate) {
		return true, nil
	}
	var raw []byte
	var pinned bool
	if err := tx.QueryRowContext(ctx, "SELECT harvested_cases,suite_version IS NOT NULL FROM evolution_campaigns WHERE id=$1", id).Scan(&raw, &pinned); err != nil {
		return true, err
	}
	var cases []json.RawMessage
	return json.Unmarshal(raw, &cases) != nil || (len(cases) == 0 && !pinned) || arena.HasComputerContext(cases), nil
}

func projectPendingExecution(ctx context.Context, tx *sql.Tx, c *wire.Campaign) error {
	for _, candidate := range c.Candidates {
		if candidate.Version != c.Winner || candidate.Score == nil || candidate.Score.Verdict != wire.Passed {
			continue
		}
		missing, err := missingExecution(ctx, tx, c.ID, candidate)
		if err != nil {
			return err
		}
		if missing {
			// Annotate only this read model. Never retrofit evidence to a
			// durable score or modify a previously activated campaign.
			candidate.Score.ExecutionStatus = arena.GuidanceOnly
			candidate.Score.ExecutionCases = 0
			candidate.Score.ExecutionDigest = ""
		}
	}
	return nil
}

// The definition and campaign are already locked. Hold the audience grant
// through activation or promotion, including AUTO_CANARY worker decisions.
func audienceAuthorized(ctx context.Context, tx *sql.Tx, id string) (bool, error) {
	var valid bool
	err := tx.QueryRowContext(ctx, `SELECT c.business_app_id IS NULL OR (
		c.suite_version IS NOT NULL AND EXISTS (SELECT FROM tenant_apps a
		  WHERE a.id=c.business_app_id AND a.status='ACTIVE' AND a.developer_canary_enabled
		    AND lamp_business_canary_authorized(a.id,c.agent_id,c.user_id)
		  FOR SHARE OF a))
		FROM evolution_campaigns c WHERE c.id=$1`, id).Scan(&valid)
	return valid, err
}

func (s *Postgres) requireRolloutEvidence(ctx context.Context, tx *sql.Tx, c wire.Campaign, winner int) error {
	if authorized, err := audienceAuthorized(ctx, tx, c.ID); err != nil {
		return err
	} else if !authorized {
		return api.ErrConflict
	}
	for _, candidate := range c.Candidates {
		if candidate.Version != winner || winner <= 0 {
			continue
		}
		missing, err := missingExecution(ctx, tx, c.ID, candidate)
		if err != nil {
			return err
		}
		if missing || !permittedScore(c.Policy, *candidate.Score) || !passingEvidence(c, *candidate.Score) {
			return api.ErrConflict
		}
		return s.verifyAgentSuite(ctx, tx, c, winner, *candidate.Score)
	}
	return api.ErrConflict
}

func (s *Postgres) Decide(ctx context.Context, o api.Scope, agent, id, action string) (wire.Campaign, error) {
	var c wire.Campaign
	action = strings.ToLower(action)
	if action != "approve" && action != "reject" && action != "rollback" && action != "start-trial" {
		return c, api.ErrInvalid
	}
	if action == "start-trial" && api.IsSystemAgentID(agent) {
		return c, api.ErrForbidden
	}
	if !controlrpc.ValidUUID(id) {
		return c, api.ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return c, err
	}
	defer tx.Rollback()
	d, err := s.controlled(ctx, tx, o, agent, true)
	if err != nil {
		return c, err
	}
	// A published platform release affects every tenant. Another verified
	// operator can roll it back even after the releasing operator rotates out.
	if api.IsSystemAgentID(agent) && action == "rollback" {
		err = tx.QueryRowContext(ctx, `SELECT user_id FROM evolution_campaigns WHERE id=$1 AND agent_id=$2 AND status IN ('PROMOTED','ROLLED_BACK')`, id, agent).Scan(&d.user)
		if errors.Is(err, sql.ErrNoRows) {
			return c, wire.ErrNotFound
		}
		if err != nil {
			return c, err
		}
	}
	c, err = get(ctx, tx, d.user, agent, id, true, false)
	if err != nil {
		return c, err
	}
	if api.IsSystemAgentID(agent) {
		return s.decideSpecialist(ctx, tx, d, c, action)
	}
	if c.Status == wire.PendingApproval || c.Status == wire.CanaryActive {
		if !d.current(c) {
			return c, api.ErrConflict
		}
	}
	if action == "start-trial" {
		if c.Status != wire.CanaryActive {
			return c, api.ErrConflict
		}
		expected, err := s.requiredToolReplay(ctx, tx, d.user, c)
		if err != nil {
			return c, err
		}
		if expected != c.ToolReplayPolicy {
			return c, api.ErrConflict
		}
		c.Trial, err = startTrial(ctx, tx, o, d.user, c)
		if err != nil {
			return c, err
		}
		return c, tx.Commit()
	}
	if _, err = s.switchRollout(ctx, tx, c, action); err != nil {
		return c, err
	}
	c, err = get(ctx, tx, d.user, agent, id, false, false)
	if err != nil {
		return c, err
	}
	return c, tx.Commit()
}

type subject struct{ id, agent, user string }

func (s *Postgres) Watch(ctx context.Context) (int, error) {
	// Revoke pending business work too. Otherwise a retired app awaiting
	// approval could occupy the Agent's only campaign slot indefinitely.
	rows, err := s.db.QueryContext(ctx, `SELECT id,agent_id,user_id FROM evolution_campaigns
	 WHERE status='CANARY_ACTIVE' OR (status IN ('QUEUED','RUNNING','PENDING_APPROVAL')
	   AND business_app_id IS NOT NULL AND NOT lamp_business_canary_authorized(business_app_id,agent_id,user_id))
	 ORDER BY updated_at,id LIMIT 64`)
	if err != nil {
		return 0, err
	}
	var watch []subject
	for rows.Next() {
		var v subject
		if err := rows.Scan(&v.id, &v.agent, &v.user); err != nil {
			rows.Close()
			return 0, err
		}
		watch = append(watch, v)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return 0, err
	}
	changed := 0
	for _, v := range watch {
		ok, err := s.watchOne(ctx, v)
		if err != nil {
			return changed, err
		}
		if ok {
			changed++
		}
	}
	return changed, nil
}

// The definition and campaign are locked. Re-read only the rollout subject
// after a malformed feedback checkpoint. A queued or running campaign must
// be retired by Claim under its own lease, never by this recovery path.
func (s *Postgres) retireInvalidFeedbackRollout(ctx context.Context, tx *sql.Tx, v subject) (bool, error) {
	c := wire.Campaign{ID: v.id, AgentID: v.agent}
	err := tx.QueryRowContext(ctx, `SELECT status,winner FROM evolution_campaigns
 WHERE id=$1 AND agent_id=$2 AND user_id=$3 AND status IN ('CANARY_ACTIVE','PENDING_APPROVAL')`,
		v.id, v.agent, v.user).Scan(&c.Status, &c.Winner)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	action := "reject"
	if c.Status == wire.CanaryActive {
		action = "rollback"
	}
	next, err := s.switchRollout(ctx, tx, c, action)
	if err != nil {
		return false, err
	}
	if err := checked(tx.ExecContext(ctx, "UPDATE evolution_campaigns SET reason=$2 WHERE id=$1 AND status=$3", c.ID, invalidFeedbackCheckpoint, next)); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func (s *Postgres) watchOne(ctx context.Context, v subject) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	// All rollout writers lock the definition before the campaign. Parallel
	// watchers skip an occupied agent and never hold up another agent's cohort.
	var d definition
	var policy []byte
	err = tx.QueryRowContext(ctx, "SELECT latest_version,evolution_policy FROM agent_definitions WHERE id=$1 AND owner_user_id=$2 AND status='ACTIVE' AND visibility IN ('PUBLIC','PRIVATE') FOR UPDATE SKIP LOCKED", v.agent, v.user).Scan(&d.active, &policy)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	d.user = v.user
	if err = d.loadSuiteVersion(ctx, tx, v.agent); err != nil {
		return false, err
	}
	c, err := scanCampaign(tx.QueryRowContext(ctx, "SELECT "+campaignCols+` FROM evolution_campaigns WHERE id=$1 AND agent_id=$2 AND user_id=$3
	 AND (status='CANARY_ACTIVE' OR (business_app_id IS NOT NULL AND status IN ('QUEUED','RUNNING','PENDING_APPROVAL')))
	 FOR UPDATE`, v.id, v.agent, v.user))
	if errors.Is(err, wire.ErrNotFound) {
		return false, nil
	}
	if errors.Is(err, errFeedbackCheckpoint) {
		return s.retireInvalidFeedbackRollout(ctx, tx, v)
	}
	if err != nil {
		return false, err
	}
	if err = json.Unmarshal(policy, &d.policy); err != nil {
		return false, err
	}
	d.policy, err = d.policy.Normalized()
	if err != nil {
		return false, err
	}
	if !d.current(c) {
		if err = stopCampaigns(ctx, tx, v.agent, "baseline or policy replaced during rollout"); err != nil {
			return false, err
		}
		return true, tx.Commit()
	}
	authorized, err := audienceAuthorized(ctx, tx, c.ID)
	if err != nil {
		return false, err
	}
	if !authorized {
		if err = stopCampaigns(ctx, tx, v.agent, "business audience authorization revoked"); err != nil {
			return false, err
		}
		return true, tx.Commit()
	}
	if c.Status != wire.CanaryActive {
		return false, nil
	}
	// Revoke an incompatible experiment before collecting more live traffic.
	// A read failure is retriable, not proof that the policy has changed.
	expected, err := s.requiredToolReplay(ctx, tx, d.user, c)
	if err != nil && !errors.Is(err, errToolReplayUnavailable) {
		return false, err
	}
	if err != nil || expected != c.ToolReplayPolicy {
		if err = stopCampaigns(ctx, tx, v.agent, "tool replay policy changed during rollout"); err != nil {
			return false, err
		}
		return true, tx.Commit()
	}
	_, expired, err := trialDeadline(ctx, tx, c)
	if err != nil {
		return false, err
	}
	if expired {
		if _, err := s.switchRollout(ctx, tx, c, "rollback"); err != nil {
			return false, err
		}
		if err := checked(tx.ExecContext(ctx, "UPDATE evolution_campaigns SET reason='canary deadline elapsed without a promotion decision' WHERE id=$1", c.ID)); err != nil {
			return false, err
		}
		return true, tx.Commit()
	}
	// The definition lock fences new inbox references via the agent_id FK.
	// A scheduler can still atomically update an outcome and remove its inbox
	// row. Read both from one snapshot so a vote cannot disappear between
	// counting the cohort and checking for unprojected receipts. Preserve
	// the pending flag even when neither arm has a projected chat outcome:
	// an event-only suite can otherwise promote before the first projection.
	rows, err := tx.QueryContext(ctx, `WITH chats AS (
		SELECT o.agent_version,count(*) AS runs,count(*) FILTER(WHERE o.failed) AS failed,
		count(*) FILTER(WHERE o.had_friction OR EXISTS(SELECT FROM friction_signals f
		 WHERE f.user_id=o.user_id AND f.agent_id=o.agent_id AND f.agent_version=o.agent_version
		 AND f.run_id=o.run_id AND f.kind<>'BROWSER_WORKFLOW_READY')) AS friction
		`+cohortOutcomes+` GROUP BY o.agent_version)
		SELECT coalesce(agent_version,0),coalesce(runs,0),coalesce(failed,0),coalesce(friction,0),pending
		FROM (SELECT EXISTS(SELECT FROM evolution_observation_inbox inbox
		  JOIN evolution_canary_enrollments e ON e.run_id=inbox.run_id AND e.campaign_id=$1
		  JOIN evolution_campaigns campaign ON campaign.id=e.campaign_id AND campaign.agent_id=inbox.agent_id
		  WHERE e.business_app_id IS NOT DISTINCT FROM campaign.business_app_id) AS pending) backlog
		LEFT JOIN chats ON true`, c.ID)
	if err != nil {
		return false, err
	}
	var base, canary rollout.Cohort
	var pending bool
	for rows.Next() {
		var version int
		var cohort rollout.Cohort
		if err := rows.Scan(&version, &cohort.Runs, &cohort.FailedRuns, &cohort.FrictionRuns, &pending); err != nil {
			rows.Close()
			return false, err
		}
		if version == c.Winner {
			canary = cohort
		} else {
			base = cohort
		}
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return false, err
	}
	var req trialRequirements
	if c.AgentSuite != nil {
		req, err = trialRequirementsFor(ctx, tx, c)
		if err != nil {
			return false, err
		}
	}
	state, err := rollout.DecisionWithBriefings(c.Policy, base, canary, req.briefings, req.chat)
	if err != nil {
		return false, err
	}
	if state == wire.Promoted && pending {
		state = wire.CanaryActive
	}
	if state == wire.CanaryActive {
		// Rotate the bounded watch window fairly when there are many active Agents.
		_, err = tx.ExecContext(ctx, "UPDATE evolution_campaigns SET updated_at=clock_timestamp() WHERE id=$1", c.ID)
		if err != nil {
			return false, err
		}
		return false, tx.Commit()
	}
	action := "rollback"
	if state == wire.Promoted {
		action = "promote"
	}
	reason := "canary friction or failure rate exceeded policy"
	if state == wire.Promoted {
		reason = "both cohorts met the clean rollout threshold"
	}
	if c.Policy.StatisticalGate {
		reason = "statistical evidence of canary friction or failure above policy margin"
		if state == wire.Promoted {
			reason = "both cohorts met the statistical non-inferiority threshold"
		}
	}
	if req.briefings != nil {
		reason = "canary briefing or conversation regression exceeded policy"
		if state == wire.Promoted {
			reason = "required briefing and conversation cohorts met rollout policy"
		}
	}
	if _, err = s.switchRollout(ctx, tx, c, action); errors.Is(err, errPromotionEvidence) {
		reason = "promotion evidence could not be verified"
		_, err = s.switchRollout(ctx, tx, c, "rollback")
	}
	if err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE evolution_campaigns SET reason=$2 WHERE id=$1", c.ID, reason); err != nil {
		return false, err
	}
	return true, tx.Commit()
}
