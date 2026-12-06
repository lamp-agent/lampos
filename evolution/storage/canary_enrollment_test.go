package storage

import (
	"database/sql"
	"testing"

	wire "github.com/lamp-agent/lampos/api/evolution"
)

// Populate a scored candidate to isolate the live watcher and use its normal
// creator-facing approval and rollback transitions.
func approveCohortFixture(t *testing.T, db *sql.DB, repo *Postgres, a fundedAgent, version int, op string) wire.Campaign {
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
	if _, err = db.Exec("UPDATE evolution_campaigns SET status='PENDING_APPROVAL',winner=$2 WHERE id=$1", c.ID, version); err != nil {
		t.Fatal(err)
	}
	c, err = repo.Decide(ctx, a.scope, a.agent, c.ID, "approve")
	if err != nil || c.Status != wire.CanaryActive {
		t.Fatal(c.Status, err)
	}
	return c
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
