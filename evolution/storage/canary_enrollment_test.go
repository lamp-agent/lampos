package storage

import (
	"database/sql"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/evolution/arena"
)

// Populate a scored candidate to isolate the live watcher and use its normal
// creator-facing approval and rollback transitions.
func pendingCohortFixture(t *testing.T, db *sql.DB, repo *Postgres, a fundedAgent, version int, op string) wire.Campaign {
	t.Helper()
	ctx := t.Context()
	c, err := repo.Trigger(ctx, a.scope, a.agent, op)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`INSERT INTO agent_versions(agent_id,version,parent_version,lifecycle_state,system_prompt,model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids)
 SELECT agent_id,$2,version,'CANDIDATE',system_prompt,model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids FROM agent_versions WHERE agent_id=$1 AND version=1`, a.agent, version)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`INSERT INTO evolution_candidates(campaign_id,agent_id,ordinal,candidate_version,mutation_diff,scorecard)
	 VALUES($1,$2,1,$3,'{"prompt_append":"Test guidance"}','{"gate_verdict":"PASSED","targeted_eval_score":1,"anchor_baseline":1,"anchor_eval_score":1,"security_block_rate":1,"candidate_tokens":16}')`, c.ID, a.agent, version); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`UPDATE evolution_campaigns SET status='PENDING_APPROVAL',winner=$2,
		harvested_case_ids='["example"]', harvested_cases='[{"id":"example","input":{"tools":[]}}]' WHERE id=$1`, c.ID, version); err != nil {
		t.Fatal(err)
	}
	return c
}

func approveCohortFixture(t *testing.T, db *sql.DB, repo *Postgres, a fundedAgent, version int, op string) wire.Campaign {
	t.Helper()
	pending := pendingCohortFixture(t, db, repo, a, version, op)
	c, err := repo.Decide(t.Context(), a.scope, a.agent, pending.ID, "approve")
	if err != nil || c.Status != wire.CanaryActive {
		t.Fatal(c.Status, err)
	}
	return c
}

func TestPendingCampaignBeforeExecutionGate(t *testing.T) {
	db := privateDatabase(t)
	ctx := t.Context()
	repo := NewPostgres(db)
	a := seedAgent(t, db)
	p := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}}
	if _, err := repo.ConfigurePolicy(ctx, a.scope, a.agent, p); err != nil {
		t.Fatal(err)
	}
	c := pendingCohortFixture(t, db, repo, a, 2, "legacy")
	if _, err := db.Exec(`UPDATE evolution_campaigns SET harvested_cases='[{"id":"example","input":{"tools":["computer_browser_click"]}}]' WHERE id=$1`, c.ID); err != nil {
		t.Fatal(err)
	}
	rows, err := repo.List(ctx, a.scope, a.agent)
	if err != nil || len(rows) != 1 || len(rows[0].Candidates) != 1 || rows[0].Candidates[0].Score.ExecutionStatus != arena.GuidanceOnly {
		t.Fatal("pending computer campaign projected as ready", rows, err)
	}
	if _, err := repo.Decide(ctx, a.scope, a.agent, c.ID, "approve"); !errors.Is(err, api.ErrConflict) {
		t.Fatal("approved without independent evidence", err)
	}
	var changed bool
	if err := db.QueryRow("SELECT scorecard ? 'execution_status' FROM evolution_candidates WHERE campaign_id=$1", c.ID).Scan(&changed); err != nil || changed {
		t.Fatal("changed a historical score", err)
	}
	if _, err := repo.Decide(ctx, a.scope, a.agent, c.ID, "reject"); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresCanaryEnrollmentExcludesEarlyAndPreviousRuns(t *testing.T) {
	db := privateDatabase(t)
	ctx := t.Context()
	repo := NewPostgres(db)
	a := seedAgent(t, db)
	p := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 1, CanaryTrafficPct: 99}
	if _, err := repo.ConfigurePolicy(ctx, a.scope, a.agent, p); err != nil {
		t.Fatal(err)
	}
	var waiting string
	if err := db.QueryRow(`INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,input)
 VALUES(gen_random_uuid(),$1,convert_to($2,'UTF8'),$3,$4,'queued','{}') RETURNING id`, a.user, a.scope.TenantID, a.dot, a.sid).Scan(&waiting); err != nil {
		t.Fatal(err)
	}
	first := approveCohortFixture(t, db, repo, a, 2, "first")
	previous := outcome(t, db, a, a.sid, 1, false)
	if _, err := repo.Decide(ctx, a.scope, a.agent, first.ID, "rollback"); err != nil {
		t.Fatal(err)
	}
	next := approveCohortFixture(t, db, repo, a, 3, "next")
	if _, err := db.Exec("UPDATE agent_runs SET status='COMPLETED' WHERE id=$1", waiting); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO evolution_run_outcomes(run_id,user_id,agent_id,agent_version,session_id,failed) VALUES($1,$2,$3,1,$4,false)`, waiting, a.user, a.agent, a.sid); err != nil {
		t.Fatal(err)
	}
	// Consume this run's notification just as the scheduler would after projection.
	if _, err := db.Exec("DELETE FROM evolution_observation_inbox WHERE run_id=$1", waiting); err != nil {
		t.Fatal(err)
	}
	var enrolled int
	if err := db.QueryRow("SELECT count(*) FROM evolution_canary_enrollments WHERE run_id=$1 OR (run_id=$2 AND campaign_id=$3)", waiting, previous, next.ID).Scan(&enrolled); err != nil || enrolled != 0 {
		t.Fatal("early or previous run enrolled in later campaign", enrolled, err)
	}
	var sid string
	for range 64 {
		var assigned int
		if err := db.QueryRow("INSERT INTO sessions(dot_id,agent_id,kind) VALUES($1,$2,'TASK_SUBSESSION') RETURNING id,evolution_version", a.dot, a.agent).Scan(&sid, &assigned); err != nil {
			t.Fatal(err)
		}
		if assigned == 3 {
			break
		}
		sid = ""
	}
	if sid == "" {
		t.Fatal("no new canary session")
	}
	outcome(t, db, a, sid, 3, false)
	if n, err := repo.Watch(ctx); err != nil || n != 0 {
		t.Fatal("later campaign counted a prior baseline receipt", n, err)
	}
	outcome(t, db, a, a.sid, 1, false)
	if n, err := repo.Watch(ctx); err != nil || n != 1 {
		t.Fatal("eligible new baseline and candidate missing", n, err)
	}
}

func TestPromotionRetiresUnverifiablePersonalHoldout(t *testing.T) {
	db := privateDatabase(t)
	ctx := t.Context()
	s, a := NewPostgres(db), seedAgent(t, db)
	p := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 1, CanaryTrafficPct: 50}
	if _, err := s.ConfigurePolicy(ctx, a.scope, a.agent, p); err != nil {
		t.Fatal(err)
	}
	c := approveCohortFixture(t, db, s, a, 2, "legacy-holdout")
	trial, err := s.Decide(ctx, a.scope, a.agent, c.ID, "start-trial")
	if err != nil || trial.Trial == nil {
		t.Fatal("trial creation", err)
	}
	outcome(t, db, a, trial.Trial.BaselineSessionID, 1, false)
	outcome(t, db, a, trial.Trial.CandidateSessionID, 2, false)
	// Simulate a pre-upgrade canary admitted with aggregate scores only.
	// Good live traffic cannot substitute for the original holdout proof.
	if _, err := db.ExecContext(ctx, `UPDATE evolution_campaigns SET
		harvested_case_ids='["one","two","three","four"]',
		harvested_cases='[{"id":"one"},{"id":"two"},{"id":"three"},{"id":"four"}]' WHERE id=$1`, c.ID); err != nil {
		t.Fatal(err)
	}
	if changed, err := s.Watch(ctx); err != nil || changed != 1 {
		t.Fatal("unverifiable canary was not retired", changed, err)
	}
	if changed, err := s.Watch(ctx); err != nil || changed != 0 {
		t.Fatal("stale canary remained in the watch queue", changed, err)
	}
	rows, err := s.List(ctx, a.scope, a.agent)
	if err != nil || len(rows) != 1 || rows[0].Status != wire.RolledBack || rows[0].Reason != "promotion evidence could not be verified" {
		t.Fatal("unverified holdout was promoted", rows, err)
	}
}
