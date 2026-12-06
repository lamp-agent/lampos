package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/evolution/controlrpc"
	"github.com/lamp-agent/lampos/evolution/rollout"
)

func switchRollout(ctx context.Context, tx *sql.Tx, c wire.Campaign, action string) (string, error) {
	var next string
	switch action {
	case "approve":
		if c.Status == wire.CanaryActive || c.Status == wire.Promoted {
			return c.Status, nil
		}
		if c.Status != wire.PendingApproval {
			return "", api.ErrConflict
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
func (s *Postgres) Decide(ctx context.Context, o api.Scope, agent, id, action string) (wire.Campaign, error) {
	var c wire.Campaign
	action = strings.ToLower(action)
	if action != "approve" && action != "reject" && action != "rollback" {
		return c, api.ErrInvalid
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
	if _, err = switchRollout(ctx, tx, c, action); err != nil {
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
	rows, err := s.db.QueryContext(ctx, "SELECT id,agent_id,user_id FROM evolution_campaigns WHERE status='CANARY_ACTIVE' ORDER BY updated_at,id LIMIT 64")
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
	c, err := scanCampaign(tx.QueryRowContext(ctx, "SELECT "+campaignCols+" FROM evolution_campaigns WHERE id=$1 AND status='CANARY_ACTIVE' FOR UPDATE", v.id))
	if errors.Is(err, wire.ErrNotFound) {
		return false, nil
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
	rows, err := tx.QueryContext(ctx, `SELECT o.agent_version,count(*), count(*) FILTER(WHERE o.failed),count(*) FILTER(WHERE o.had_friction OR EXISTS(SELECT FROM friction_signals f WHERE f.user_id=o.user_id AND f.agent_id=o.agent_id AND f.agent_version=o.agent_version AND f.run_id=o.run_id AND f.kind<>'BROWSER_WORKFLOW_READY'))
 FROM evolution_canary_enrollments enrollment JOIN evolution_campaigns c ON c.id=enrollment.campaign_id
 JOIN evolution_run_outcomes o ON o.run_id=enrollment.run_id AND o.agent_version=enrollment.agent_version
 JOIN agent_runs r ON r.id=o.run_id AND r.user_id=o.user_id AND r.session_id=o.session_id
 JOIN sessions assigned ON assigned.id=o.session_id AND assigned.agent_id=o.agent_id AND assigned.evolution_version=o.agent_version
 JOIN users member ON member.id=o.user_id JOIN users author ON author.id=c.user_id AND author.tenant_id=member.tenant_id
 WHERE c.id=$1 AND o.agent_id=c.agent_id AND o.agent_version IN (c.baseline_version,c.winner) GROUP BY o.agent_version`, c.ID)
	if err != nil {
		return false, err
	}
	var base, canary rollout.Cohort
	for rows.Next() {
		var version int
		var cohort rollout.Cohort
		if err := rows.Scan(&version, &cohort.Runs, &cohort.FailedRuns, &cohort.FrictionRuns); err != nil {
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
	state, err := rollout.Decision(c.Policy, base, canary)
	if err != nil {
		return false, err
	}
	if state == wire.Promoted {
		// A terminal run or correction may be committed before its async
		// projection. Defer promotion until the scheduler drains these receipts.
		var pending bool
		if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT FROM evolution_observation_inbox inbox JOIN users member ON member.id=inbox.user_id JOIN users author ON author.id=$1 AND author.tenant_id=member.tenant_id WHERE inbox.agent_id=$2)", v.user, v.agent).Scan(&pending); err != nil {
			return false, err
		}
		if pending {
			state = wire.CanaryActive
		}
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
	if _, err = switchRollout(ctx, tx, c, action); err != nil {
		return false, err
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
	if _, err = tx.ExecContext(ctx, "UPDATE evolution_campaigns SET reason=$2 WHERE id=$1", c.ID, reason); err != nil {
		return false, err
	}
	return true, tx.Commit()
}
