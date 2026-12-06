package storage

import (
	"database/sql"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

func member(t *testing.T, db *sql.DB, owner fundedAgent, tenant, subject string) fundedAgent {
	t.Helper()
	m := fundedAgent{agent: owner.agent, scope: api.Scope{TenantID: tenant, UserID: subject}}
	if err := db.QueryRow("INSERT INTO users(tenant_id,subject,tenant_subject) VALUES(sha256(convert_to($1,'UTF8')),$2,convert_to($1,'UTF8')) RETURNING id", tenant, subject).Scan(&m.user); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow("INSERT INTO dots(user_id) VALUES($1) RETURNING id", m.user).Scan(&m.dot); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO user_agent_bindings(user_id,agent_id) VALUES($1,$2)", m.user, m.agent); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow("INSERT INTO sessions(dot_id,agent_id,kind) VALUES($1,$2,'TASK_SUBSESSION') RETURNING id", m.dot, m.agent).Scan(&m.sid); err != nil {
		t.Fatal(err)
	}
	return m
}
func TestPostgresEvolutionPublicRolloutUsesTenantBoundMetadata(t *testing.T) {
	t.Run("legacy", func(t *testing.T) { testPublicRollout(t, false) })
	t.Run("statistical", func(t *testing.T) { testPublicRollout(t, true) })
}

func testPublicRollout(t *testing.T, statistical bool) {
	t.Helper()
	db := privateDatabase(t)
	s := NewPostgres(db)
	a := seedAgent(t, db)
	ctx := t.Context()
	if _, err := db.Exec("UPDATE agent_definitions SET visibility='PUBLIC' WHERE id=$1", a.agent); err != nil {
		t.Fatal(err)
	}
	peer := member(t, db, a, a.scope.TenantID, "teammate")
	foreign := member(t, db, a, "foreign", a.scope.UserID)
	p := wire.Policy{Enabled: true, Mode: wire.AutoCanary, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 1, CanaryTrafficPct: 50}
	if statistical {
		p.StatisticalGate, p.MaxFrictionRateDelta = true, .35
	}
	if _, err := s.ConfigurePolicy(ctx, a.scope, a.agent, p); err != nil {
		t.Fatal(err)
	}
	var other, existing sql.NullInt32
	for _, m := range []fundedAgent{peer, foreign} {
		if _, err := s.Trigger(ctx, m.scope, a.agent, "foreign-request"); !errors.Is(err, wire.ErrNotFound) {
			t.Fatal("member permitted to manage public agent", err)
		}
	}
	if err := db.QueryRow("SELECT evolution_version FROM sessions WHERE id=$1", peer.sid).Scan(&existing); err != nil || !existing.Valid || existing.Int32 != 1 {
		t.Fatal(existing, err)
	}
	if err := db.QueryRow("SELECT evolution_version FROM sessions WHERE id=$1", foreign.sid).Scan(&other); err != nil || other.Valid {
		t.Fatal("cross-tenant existing session pin", other, err)
	}
	c, err := s.Trigger(ctx, a.scope, a.agent, "prepared-score")
	if err != nil {
		t.Fatal(err)
	}
	// Only the rollout machinery is under test here. The separate fenced
	// campaign test materializes and scores through the production worker API.
	if _, err = db.Exec(`INSERT INTO agent_versions(agent_id,version,parent_version,lifecycle_state,system_prompt,model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids) SELECT agent_id,2,1,'CANARY',system_prompt,model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids FROM agent_versions WHERE agent_id=$1 AND version=1`, a.agent); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("UPDATE evolution_campaigns SET status='CANARY_ACTIVE',winner=2,canary_started_at=clock_timestamp() WHERE id=$1", c.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("INSERT INTO evolution_candidates(campaign_id,agent_id,ordinal,candidate_version) VALUES($1,$2,1,2)", c.ID, a.agent); err != nil {
		t.Fatal(err)
	}
	var foreignNew sql.NullInt32
	if err = db.QueryRow("INSERT INTO sessions(dot_id,agent_id,kind) VALUES($1,$2,'TASK_SUBSESSION') RETURNING evolution_version", foreign.dot, a.agent).Scan(&foreignNew); err != nil || foreignNew.Valid {
		t.Fatal("foreign canary assignment", foreignNew, err)
	}
	var canarySID string
	// Choose a known logical session for this signed participant's cohort.
	for i := 0; i < 100 && canarySID == ""; i++ {
		var v int
		var id string
		if err = db.QueryRow("INSERT INTO sessions(dot_id,agent_id,kind) VALUES($1,$2,'TASK_SUBSESSION') RETURNING id,evolution_version", peer.dot, a.agent).Scan(&id, &v); err != nil {
			t.Fatal(err)
		}
		if v == 2 {
			canarySID = id
		}
	}
	if canarySID == "" {
		t.Fatal("no eligible public canary session")
	}
	outcome(t, db, peer, peer.sid, 1, false)
	r := outcome(t, db, peer, canarySID, 2, false)
	// Even an erroneous external-tenant projection cannot affect the watcher.
	outcome(t, db, foreign, foreign.sid, 2, true)
	if statistical {
		if n, err := s.Watch(ctx); err != nil || n != 0 {
			t.Fatal("promoted without statistical confidence", n, err)
		}
		for range 24 {
			outcome(t, db, peer, peer.sid, 1, false)
			outcome(t, db, peer, canarySID, 2, false)
		}
	}
	if _, err = db.Exec("INSERT INTO evolution_observation_inbox(kind,run_id,session_id,user_id,agent_id,agent_version) VALUES('FEEDBACK',$1,$2,$3,$4,2)", r, canarySID, peer.user, a.agent); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Watch(ctx); err != nil || n != 0 {
		t.Fatal("premature promotion", n, err)
	}
	if _, err = db.Exec("DELETE FROM evolution_observation_inbox WHERE run_id=$1", r); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Watch(ctx); err != nil || n != 1 {
		t.Fatal("watch result", n, err)
	}
	all, err := s.List(ctx, a.scope, a.agent)
	if err != nil || all[0].Status != wire.Promoted {
		t.Fatal(all, err)
	}
	if _, err = s.ConfigurePolicy(ctx, a.scope, a.agent, wire.Policy{}); err != nil {
		t.Fatal(err)
	}
	if err = db.QueryRow("SELECT evolution_version FROM sessions WHERE id=$1", peer.sid).Scan(&existing); err != nil || existing.Valid {
		t.Fatal("disabled policy retained stale pin", existing, err)
	}
}
