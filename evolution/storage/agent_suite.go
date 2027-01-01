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
	"github.com/lamp-agent/lampos/evolution/arena"
)

var _ wire.AgentSuiteControl = (*Postgres)(nil)

const chatFeedbackChecks = wire.RequireWrongTool | wire.RequireIncorrectAnswer | wire.RequireMissedContext | wire.RequireIncompleteTask

// RecordFeedbackGap closes a campaign before synthesis. No customer text,
// expected case outcome, private case ID or holdout measurement is retained.
func (s *Postgres) RecordFeedbackGap(ctx context.Context, l wire.Lease, missing wire.FeedbackGate) error {
	w, err := s.work(ctx, l)
	if err != nil {
		return err
	}
	defer w.Rollback()
	// The repair flag selects a proof version. It cannot be observed as
	// a missed issue and cannot justify retiring a campaign.
	directions := w.c.FeedbackGate &^ wire.RequireBriefingRepair
	if !w.current() || len(w.c.Candidates) != 0 || missing == 0 || missing&^directions != 0 {
		return api.ErrConflict
	}
	reason, summary := feedbackGapDiagnosis(w.c.BaselineVersion, missing)
	err = checked(w.ExecContext(ctx, `UPDATE evolution_campaigns SET status='REJECTED',
 reason=$4,diagnosis_summary=$5,worker=NULL,lease_expires_at=NULL,
 epoch=epoch+1,updated_at=clock_timestamp() WHERE `+fence, w.c.ID, l.Worker, l.Epoch, reason, summary))
	if err != nil {
		return err
	}
	return w.Commit()
}

// Diagnosis depends only on the missing dimensions. Do not recommend new
// cases for an issue the baseline already reproduced.
func feedbackGapDiagnosis(version int, missing wire.FeedbackGate) (string, string) {
	if missing&(chatFeedbackChecks|wire.RequireIncorrectBriefing) == 0 {
		direction := "missed and unwanted alerts"
		switch missing {
		case wire.RequireMissedAlert:
			direction = "missed alerts"
		case wire.RequireUnwantedAlert:
			direction = "unwanted alerts"
		}
		return "briefing_feedback_not_reproduced", fmt.Sprintf("Baseline v%d did not reproduce %s in the training cases. Add distinct synthetic events covering the reviewed behavior and publish a new suite.", version, direction)
	}
	var directions, advice []string
	for _, issue := range [...]struct {
		check            wire.FeedbackGate
		name, suggestion string
	}{
		{wire.RequireWrongTool, "wrong tool calls", "Add tool fixtures for the required calls and arguments."},
		{wire.RequireIncorrectAnswer, "incorrect final answers", "Check the final answer against a reference."},
		{wire.RequireMissedContext, "missed context", "Add a follow-up that depends on an earlier turn."},
		{wire.RequireIncompleteTask, "incomplete tasks", "Check a task milestone, a required tool call or a structured result."},
		{wire.RequireMissedAlert, "missed alerts", "Add synthetic events that require a briefing."},
		{wire.RequireUnwantedAlert, "unwanted alerts", "Add synthetic events that should stay silent."},
		{wire.RequireIncorrectBriefing, "incorrect briefing content", "Add synthetic events that should be published and check the message against a reference."},
	} {
		if missing&issue.check != 0 {
			directions = append(directions, issue.name)
			advice = append(advice, issue.suggestion)
		}
	}
	reason := "business_feedback_not_reproduced"
	if missing&chatFeedbackChecks == 0 {
		reason = "briefing_feedback_not_reproduced"
	}
	return reason, fmt.Sprintf("Baseline v%d did not reproduce %s in the training cases. %s Publish a new suite.", version, strings.Join(directions, ", "), strings.Join(advice, " "))
}

func (s *Postgres) RecordSuiteDiagnosis(ctx context.Context, l wire.Lease, missed int) error {
	w, err := s.work(ctx, l)
	if err != nil {
		return err
	}
	defer w.Rollback()
	ref := w.c.AgentSuite
	if !w.current() || ref == nil || len(w.c.Candidates) > 0 || missed < 0 || missed > ref.CaseCount {
		return api.ErrConflict
	}
	suite, err := loadAgentSuite(ctx, w.Tx, w.d.user, w.c.AgentID, ref.Version)
	if err != nil {
		return err
	}
	if !arena.DiagnosticOnly(wire.ArenaRequest{AgentSuite: &suite}) {
		return api.ErrConflict
	}
	summary := fmt.Sprintf("Baseline v%d passed %d of %d cases on all three trials. Provide at least two distinct conversations to evaluate a candidate.", w.c.BaselineVersion, ref.CaseCount-missed, ref.CaseCount)
	err = checked(w.ExecContext(ctx, `UPDATE evolution_campaigns SET status='REJECTED',
 reason='creator_suite_requires_two_distinct_conversations',diagnosis_summary=$4,worker=NULL,lease_expires_at=NULL,
 epoch=epoch+1,updated_at=clock_timestamp() WHERE `+fence, l.Campaign.ID, l.Worker, l.Epoch, summary))
	if err != nil {
		return err
	}
	return w.Commit()
}

// New personal trials bind their subject even when too small for a holdout.
// Legacy trials had independent holdouts starting at four examples.
func requiresTrialVerification(c wire.Campaign) bool {
	return c.AgentSuite != nil || !api.IsSystemAgentID(c.AgentID) && (len(c.CaseIDs) >= 4 || c.TrainingPartition != "")
}

// Read the frozen rows from storage. Neither a resumed worker's in-memory
// suite nor a caller-supplied revision can substitute for the campaign pin.
func (s *Postgres) verifyAgentSuite(ctx context.Context, tx *sql.Tx, c wire.Campaign, version int, card wire.Scorecard) error {
	if !requiresTrialVerification(c) {
		return nil
	}
	partition := c.TrainingPartition
	if partition == "" {
		// A proposal saved without a partition predates conversation grouping.
		// Its scorer cannot legitimize a different split on takeover.
		partition = arena.LegacyPartition
	}
	if c.AgentSuite == nil {
		var raw []byte
		if err := tx.QueryRowContext(ctx, `SELECT harvested_cases FROM evolution_campaigns
 WHERE id=$1 AND agent_id=$2 AND suite_version IS NULL`, c.ID, c.AgentID).Scan(&raw); err != nil {
			return err
		}
		var cases []json.RawMessage
		identity := wire.ArenaRequest{CampaignID: c.ID, AgentID: c.AgentID, BaselineVersion: c.BaselineVersion, CandidateVersion: version}
		if json.Unmarshal(raw, &cases) != nil || len(cases) != len(c.CaseIDs) || !arena.VerifyPersonalHoldout(cases, partition, card, identity) {
			return api.ErrConflict
		}
		return nil
	}
	var uid string
	var raw, blueprint []byte
	var owner api.Scope
	if err := tx.QueryRowContext(ctx, `SELECT c.user_id,c.harvested_cases,c.tenant_subject,u.subject,`+blueprintExpr+`
 FROM evolution_campaigns c JOIN users u ON c.user_id=u.id
 JOIN agent_versions v ON v.agent_id=c.agent_id AND v.version=c.baseline_version
 WHERE c.id=$1 AND c.agent_id=$2 AND c.suite_version=$3`, c.ID, c.AgentID, c.AgentSuite.Version).Scan(&uid, &raw, &owner.TenantID, &owner.UserID, &blueprint); err != nil {
		return err
	}
	suite, err := loadAgentSuite(ctx, tx, uid, c.AgentID, c.AgentSuite.Version)
	if err != nil {
		return err
	}
	q := wire.ArenaRequest{CampaignID: c.ID, AgentID: c.AgentID, Owner: owner, Baseline: blueprint, BaselineVersion: c.BaselineVersion, CandidateVersion: version, Policy: c.Policy, AgentSuite: &suite, TrainingPartition: partition}
	q.FeedbackGate = c.FeedbackGate
	if suite.Digest != c.AgentSuite.Digest || json.Unmarshal(raw, &q.Cases) != nil {
		return api.ErrConflict
	}
	if suite.HasToolFixtures() {
		if !s.toolReplayPolicy.Valid() || c.ToolReplayPolicy != s.toolReplayPolicy {
			return api.ErrConflict
		}
		q.ToolReplayPolicy = s.toolReplayPolicy
		q.Generated, err = promotedGuidance(ctx, tx, uid, c.AgentID, c.BaselineVersion, blueprint)
		if err != nil {
			return err
		}
		// The public campaign projection omits blueprints. Bind the selected
		// tool catalog to the immutable child at each score and rollout gate.
		if err = tx.QueryRowContext(ctx, `SELECT `+blueprintExpr+` FROM agent_versions v
 WHERE v.agent_id=$1 AND v.version=$2 AND v.parent_version=$3`, c.AgentID, version, c.BaselineVersion).Scan(&q.Candidate); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return api.ErrConflict
			}
			return err
		}
	} else if c.ToolReplayPolicy != "" {
		return api.ErrConflict
	}
	if card.Verdict == wire.Rejected {
		if (suite.HasToolFixtures() || q.FeedbackGate != 0) && !arena.VerifyRejectedSubject(q, card) {
			return api.ErrConflict
		}
		return nil
	}
	if !arena.VerifyAgentSuite(ctx, q, card, c.Candidates...) {
		return api.ErrConflict
	}
	return nil
}

var errToolReplayUnavailable = fmt.Errorf("%w: no tool replay policy configured", api.ErrConflict)

// Resolve from immutable suite rows, never from a worker-provided boolean.
// This cheap presence check avoids loading private fixtures in the watchdog.
func (s *Postgres) requiredToolReplay(ctx context.Context, tx *sql.Tx, user string, c wire.Campaign) (wire.ToolReplayPolicy, error) {
	if c.AgentSuite == nil {
		return "", nil
	}
	var tools bool
	if err := tx.QueryRowContext(ctx, `SELECT jsonb_path_exists(cases, '$[*].tool_calls[*]')
 OR cases @> '[{"expect_no_tool_calls":true}]'::jsonb
 FROM evolution_agent_suites WHERE user_id=$1 AND agent_id=$2 AND version=$3 AND digest=$4`,
		user, c.AgentID, c.AgentSuite.Version, c.AgentSuite.Digest).Scan(&tools); err != nil {
		return "", err
	}
	if !tools {
		return "", nil
	}
	if !s.toolReplayPolicy.Valid() {
		return "", errToolReplayUnavailable
	}
	return s.toolReplayPolicy, nil
}

const suiteRefCols = "version,digest,case_count,created_at,NOT canary_eligible"

func scanSuiteRef(row scanner) (ref wire.AgentSuiteRef, err error) {
	err = row.Scan(&ref.Version, &ref.Digest, &ref.CaseCount, &ref.CreatedAt, &ref.DiagnosticOnly)
	if errors.Is(err, sql.ErrNoRows) {
		err = wire.ErrNotFound
	}
	return ref, err
}

// The definition must be locked first. A separate statement observes any
// publication that committed while we waited to acquire that lock.
func (d *definition) loadSuiteVersion(ctx context.Context, q queryer, agent string) error {
	return q.QueryRowContext(ctx, `SELECT coalesce(max(version),0) FROM evolution_agent_suites
 WHERE user_id=$1 AND agent_id=$2`, d.user, agent).Scan(&d.suite)
}

func (s *Postgres) PublishAgentSuite(ctx context.Context, o api.Scope, agent string, input wire.AgentSuiteInput) (wire.AgentSuiteRef, error) {
	var none wire.AgentSuiteRef
	suite, err := input.Normalized()
	if err != nil {
		return none, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return none, err
	}
	defer tx.Rollback()
	d, err := owned(ctx, tx, o, agent, true)
	if err != nil {
		return none, err
	}
	prior, err := scanSuiteRef(tx.QueryRowContext(ctx, "SELECT "+suiteRefCols+` FROM evolution_agent_suites
 WHERE user_id=$1 AND agent_id=$2 AND operation_id=$3`, d.user, agent, input.OperationID))
	if err == nil {
		if prior.Version != suite.Version || prior.Digest != suite.Digest {
			return none, api.ErrConflict
		}
		return prior, tx.Commit()
	}
	if !errors.Is(err, wire.ErrNotFound) {
		return none, err
	}
	if input.ExpectedVersion != d.suite {
		return none, api.ErrConflict
	}
	// Check only new publications. A retry of an immutable operation must
	// return its original result even after the Agent's catalog changes.
	if suite.HasToolFixtures() {
		var catalog []byte
		if err := tx.QueryRowContext(ctx, `SELECT jsonb_build_object('remote_tools', remote_tools)
 FROM agent_versions WHERE agent_id=$1 AND version=$2`, agent, d.active).Scan(&catalog); err != nil {
			return none, err
		}
		if !arena.DeclaresFixtureTools(suite.Cases, catalog) {
			return none, api.ErrInvalid
		}
	}
	data, err := json.Marshal(suite.Cases)
	if err != nil {
		return none, err
	}
	ref, err := scanSuiteRef(tx.QueryRowContext(ctx, `INSERT INTO evolution_agent_suites
 (user_id,agent_id,version,operation_id,digest,case_count,cases)
 VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING `+suiteRefCols,
		d.user, agent, suite.Version, input.OperationID, suite.Digest, suite.CaseCount, string(data)))
	if err != nil {
		return none, err
	}
	// A successful retry must never stop the next version's campaign.
	if err := stopCampaigns(ctx, tx, agent, "agent suite replaced"); err != nil {
		return none, err
	}
	return ref, tx.Commit()
}

func loadAgentSuite(ctx context.Context, q queryer, uid, agent string, version int) (wire.AgentSuite, error) {
	var suite wire.AgentSuite
	var raw []byte
	err := q.QueryRowContext(ctx, "SELECT "+suiteRefCols+`,cases FROM evolution_agent_suites
 WHERE user_id=$1 AND agent_id=$2 AND ($3::int=0 OR version=$3) ORDER BY version DESC LIMIT 1`,
		uid, agent, version).Scan(&suite.Version, &suite.Digest, &suite.CaseCount, &suite.CreatedAt, &suite.DiagnosticOnly, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return wire.AgentSuite{}, wire.ErrNotFound
	}
	if err != nil {
		return wire.AgentSuite{}, err
	}
	if json.Unmarshal(raw, &suite.Cases) != nil || suite.Validate() != nil {
		return wire.AgentSuite{}, api.ErrConflict
	}
	return suite, nil
}

func (s *Postgres) GetAgentSuite(ctx context.Context, o api.Scope, agent string, version int) (wire.AgentSuite, error) {
	if version < 0 || version > 1<<31-1 {
		return wire.AgentSuite{}, api.ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return wire.AgentSuite{}, err
	}
	defer tx.Rollback()
	d, err := owned(ctx, tx, o, agent, false)
	if err != nil {
		return wire.AgentSuite{}, err
	}
	suite, err := loadAgentSuite(ctx, tx, d.user, agent, version)
	if err != nil {
		return wire.AgentSuite{}, err
	}
	return suite, tx.Commit()
}

func (s *Postgres) ListAgentSuites(ctx context.Context, o api.Scope, agent string) ([]wire.AgentSuiteRef, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	d, err := owned(ctx, tx, o, agent, false)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, "SELECT "+suiteRefCols+` FROM evolution_agent_suites
 WHERE user_id=$1 AND agent_id=$2 ORDER BY version DESC LIMIT 100`, d.user, agent)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	refs := []wire.AgentSuiteRef{}
	for rows.Next() {
		ref, err := scanSuiteRef(rows)
		if err != nil {
			return nil, err
		}
		refs = append(refs, ref)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return refs, tx.Commit()
}
