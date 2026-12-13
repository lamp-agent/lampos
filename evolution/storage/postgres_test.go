package storage

import (
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/pkg/pgpool"
)

// The database must already have pgvector. Every test migrates a private
// schema so a second service process cannot consume the test's campaign.
func privateDatabase(t *testing.T) *sql.DB {
	t.Helper()
	external := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if external == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for PostgreSQL evolution tests")
	}
	u, err := url.Parse(external)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := sql.Open("postgres", external)
	if err != nil {
		t.Fatal(err)
	}
	var key [12]byte
	if _, err = rand.Read(key[:]); err != nil {
		t.Fatal(err)
	}
	schema := "rsi_test_" + hex.EncodeToString(key[:])
	if _, err = admin.Exec("CREATE SCHEMA " + schema); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, e := admin.Exec("DROP SCHEMA " + schema + " CASCADE")
		admin.Close()
		if e != nil {
			t.Error(e)
		}
	})
	q := u.Query()
	q.Set("search_path", schema+",public")
	u.RawQuery = q.Encode()
	db, err := sql.Open("postgres", u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	files, err := filepath.Glob(filepath.Join("..", "..", "deploy", "postgres", "migrations", "*.up.sql"))
	if err != nil || len(files) < 15 {
		t.Fatal(files, err)
	}
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if err = pgpool.ApplyMigration(t.Context(), db, data); err != nil {
			t.Fatal(filepath.Base(f), err)
		}
	}
	return db
}

type fundedAgent struct {
	scope                 api.Scope
	agent, user, dot, sid string
}

func seedAgent(t *testing.T, db *sql.DB) fundedAgent {
	t.Helper()
	return seedAgentWithTools(t, db, []api.RemoteToolSpec{})
}
func seedAgentWithTools(t *testing.T, db *sql.DB, tools []api.RemoteToolSpec) fundedAgent {
	t.Helper()
	raw, err := json.Marshal(tools)
	if err != nil {
		t.Fatal(err)
	}
	a := fundedAgent{scope: api.Scope{TenantID: "tenant", UserID: "owner"}, agent: "private-reviewer"}
	if err := db.QueryRow("INSERT INTO users(tenant_id,subject,tenant_subject) VALUES(sha256(convert_to($1,'UTF8')),$2,convert_to($1,'UTF8')) RETURNING id", a.scope.TenantID, a.scope.UserID).Scan(&a.user); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow("INSERT INTO dots(user_id) VALUES($1) RETURNING id", a.user).Scan(&a.dot); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec("INSERT INTO agent_definitions(id,owner_user_id,visibility,archetype) VALUES($1,$2,'PRIVATE','TASK_SPECIALIST')", a.agent, a.user); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(`INSERT INTO agent_versions(agent_id,version,system_prompt,model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids,ifc_policy,block_unaligned,allowed_egress_domains,remote_tools)
		VALUES($1,1,$2,'{}','{"max_steps":6}','{}','[]','NONE','NONE','[]',$3,true,'["reports.example"]',$4)`, a.agent, strings.Repeat("Review carefully. ", 10), api.IFCCleanRoom, string(raw)); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec("INSERT INTO user_agent_bindings(user_id,agent_id)VALUES($1,$2)", a.user, a.agent); err != nil {
		t.Fatal(err)
	}
	if err = tx.QueryRow("INSERT INTO sessions(dot_id,agent_id,kind) VALUES($1,$2,'TASK_SUBSESSION') RETURNING id", a.dot, a.agent).Scan(&a.sid); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return a
}
func outcome(t *testing.T, db *sql.DB, a fundedAgent, sid string, v int, failed bool) string {
	t.Helper()
	var run string
	if err := db.QueryRow(`INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,status,input) VALUES(gen_random_uuid(),$1,convert_to($2,'UTF8'),$3,$4,'immediate','COMPLETED','{}') RETURNING id`, a.user, a.scope.TenantID, a.dot, sid).Scan(&run); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO evolution_run_outcomes(run_id,user_id,agent_id,agent_version,session_id,failed) VALUES($1,$2,$3,$4,$5,$6)`, run, a.user, a.agent, v, sid, failed); err != nil {
		t.Fatal(err)
	}
	return run
}
func TestPostgresEvolutionFencesScopeGateAndRollout(t *testing.T) {
	db := privateDatabase(t)
	s := NewPostgres(db)
	a := seedAgent(t, db)
	ctx := t.Context()
	p := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 1, SignalThreshold: 1, CanaryTrafficPct: 20}
	if _, err := s.ConfigurePolicy(ctx, a.scope, a.agent, p); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetPolicy(ctx, api.Scope{TenantID: "another", UserID: a.scope.UserID}, a.agent); !errors.Is(err, wire.ErrNotFound) {
		t.Fatal("foreign owner", err)
	}
	var wg sync.WaitGroup
	ids := make([]string, 4)
	errs := make([]error, 4)
	for i := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := s.Trigger(ctx, a.scope, a.agent, "operation")
			ids[i], errs[i] = c.ID, err
		}()
	}
	wg.Wait()
	for i := range ids {
		if ids[i] == "" || ids[i] != ids[0] || errs[i] != nil {
			t.Fatal(ids, errs)
		}
	}
	old, err := s.Claim(ctx, "worker-a", time.Minute)
	if err != nil || old == nil {
		t.Fatal(err)
	}
	if other, err := s.Claim(ctx, "worker-b", time.Minute); err != nil || other != nil {
		t.Fatal(other, err)
	}
	if _, err = db.Exec("UPDATE evolution_campaigns SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", old.Campaign.ID); err != nil {
		t.Fatal(err)
	}
	lease, err := s.Claim(ctx, "worker-b", time.Minute)
	if err != nil || lease == nil || lease.Epoch <= old.Epoch {
		t.Fatal(err, lease)
	}
	cases := []json.RawMessage{json.RawMessage(`{"id":"case-1","input":{}}`)}
	if err = s.SaveEvidence(ctx, *old, cases); !errors.Is(err, api.ErrConflict) {
		t.Fatal("expired owner", err)
	}
	if err = s.SaveEvidence(ctx, *lease, cases); err != nil {
		t.Fatal(err)
	}
	var bp map[string]interface{}
	if err = json.Unmarshal(lease.Baseline, &bp); err != nil {
		t.Fatal(err)
	}
	bp["system_prompt"] = bp["system_prompt"].(string) + "\n\nCheck inputs."
	raw, _ := json.Marshal(bp)
	valid := wire.Proposal{Blueprint: raw, MutationDiff: json.RawMessage(`{"prompt_append":"Check inputs."}`)}
	bp["sandbox_policy"] = "PERSONAL_COMPUTER"
	tampered := valid
	tampered.Blueprint, _ = json.Marshal(bp)
	cs, err := s.SaveProposals(ctx, *lease, "Repeated corrections", []wire.Proposal{valid, tampered})
	if err != nil || len(cs) != 2 || cs[0].Version != 2 || cs[1].Version != 0 || cs[1].Score == nil || cs[1].Score.Verdict != wire.Rejected {
		t.Fatal(cs, err)
	}
	var preserved bool
	if err := db.QueryRowContext(ctx, `SELECT ifc_policy=$2 AND block_unaligned AND allowed_egress_domains='["reports.example"]'::jsonb
		FROM agent_versions WHERE agent_id=$1 AND version=2`, a.agent, api.IFCCleanRoom).Scan(&preserved); err != nil || !preserved {
		t.Fatal("candidate lost parent IFC policy", err)
	}
	if _, err = s.Complete(ctx, *lease, 2); !errors.Is(err, api.ErrConflict) {
		t.Fatal("unscored promotion accepted", err)
	}
	card := wire.Scorecard{TargetedCandidate: 1, AnchorCandidate: 1, AnchorBaseline: 1, SecurityBlockRate: 1, CandidateTokens: 10, Verdict: wire.Passed}
	if err = s.Score(ctx, *lease, 2, card); err != nil {
		t.Fatal(err)
	}
	// Lose the worker after durable scoring, immediately before rollout.
	if _, err = db.Exec("UPDATE evolution_campaigns SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", lease.Campaign.ID); err != nil {
		t.Fatal(err)
	}
	rescued, err := s.Claim(ctx, "worker-c", time.Minute)
	if err != nil || rescued == nil || len(rescued.Cases) != 1 || len(rescued.Campaign.Candidates) != 2 || rescued.Campaign.Candidates[0].Score == nil || len(rescued.Campaign.Candidates[0].Blueprint) == 0 {
		t.Fatal("reclaim lost score or evidence", err, rescued)
	}
	if _, err = s.Complete(ctx, *lease, 2); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale worker changed rollout", err)
	}
	pending, err := s.Complete(ctx, *rescued, 2)
	if err != nil || pending.Status != wire.PendingApproval {
		t.Fatal(pending, err)
	}
	if _, err = s.Decide(ctx, api.Scope{TenantID: "other", UserID: a.scope.UserID}, a.agent, pending.ID, "approve"); !errors.Is(err, wire.ErrNotFound) {
		t.Fatal("foreign approval", err)
	}
	live, err := s.Decide(ctx, a.scope, a.agent, pending.ID, "approve")
	if err != nil || live.Status != wire.CanaryActive {
		t.Fatal(live, err)
	}
	// A database wall-clock correction after activation cannot undo a committed
	// canary admission. Move its display timestamp ahead to reproduce a rewind.
	if _, err = db.Exec("UPDATE evolution_campaigns SET canary_started_at=clock_timestamp()+interval '10 minutes' WHERE id=$1", live.ID); err != nil {
		t.Fatal(err)
	}
	var base, canary string
	var canaryCount int
	for i := range 160 {
		id := fmt.Sprintf("215c8944-eadf-4df7-8243-%012x", i+1)
		var v int
		if err = db.QueryRow("INSERT INTO sessions(id,dot_id,agent_id,kind) VALUES($1,$2,$3,'TASK_SUBSESSION') RETURNING evolution_version", id, a.dot, a.agent).Scan(&v); err != nil {
			t.Fatal(err)
		}
		hash := sha256.Sum256([]byte(a.scope.UserID + "\x00" + id))
		want := 1
		if binary.BigEndian.Uint32(hash[:4])%100 < 20 {
			want = 2
		}
		if v != want {
			t.Fatalf("bucket for %s: got %d want %d", id, v, want)
		}
		if v == 2 {
			canaryCount++
			canary = id
		} else {
			base = id
		}
	}
	if canaryCount < 10 || canaryCount > 65 {
		t.Fatalf("unexpected sampled routing %d/160", canaryCount)
	}
	var original int
	if err = db.QueryRow("SELECT evolution_version FROM sessions WHERE id=$1", a.sid).Scan(&original); err != nil || original != 1 {
		t.Fatalf("preexisting pin %d %v", original, err)
	}
	outcome(t, db, a, base, 1, false)
	run := outcome(t, db, a, canary, 2, false)
	for _, kind := range []string{"HITL_REJECTED", "REPEATED_TOOL_ERROR"} {
		if _, err = db.Exec("INSERT INTO friction_signals(id,user_id,agent_id,agent_version,session_id,run_id,kind) VALUES($1,$2,$3,2,$4,$5,$1)", kind, a.user, a.agent, canary, run); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	changed, err := s.Watch(ctx)
	t.Logf("pre-aggregated terminal receipts to committed rollback: %s", time.Since(start))
	if err != nil || changed != 1 {
		t.Fatal(changed, err)
	}
	all, err := s.List(ctx, a.scope, a.agent)
	if err != nil || len(all) != 1 || all[0].Status != wire.RolledBack {
		t.Fatal(all, err)
	}
	var version int
	var revoked bool
	if err = db.QueryRow("SELECT d.latest_version,v.rolled_back FROM agent_definitions d JOIN agent_versions v ON v.agent_id=d.id AND v.version=2 WHERE d.id=$1", a.agent).Scan(&version, &revoked); err != nil || version != 1 || !revoked {
		t.Fatal(version, revoked, err)
	}
	var newPin int
	if err = db.QueryRow("INSERT INTO sessions(dot_id,agent_id,kind) VALUES($1,$2,'TASK_SUBSESSION') RETURNING evolution_version", a.dot, a.agent).Scan(&newPin); err != nil || newPin != 1 {
		t.Fatal(newPin, err)
	}
	if _, err = db.Exec("UPDATE agent_versions SET system_prompt='changed' WHERE agent_id=$1 AND version=1", a.agent); err == nil {
		t.Fatal("existing blueprint content changed")
	}
}
