package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	wire "github.com/lamp-agent/lampos/api/evolution"
)

func TestPostgresBrowserWorkflowStats(t *testing.T) {
	db := privateDatabase(t)
	s, ctx := NewPostgres(db), t.Context()
	a := seedAgent(t, db)
	if _, err := db.Exec("UPDATE agent_definitions SET visibility='PUBLIC' WHERE id=$1", a.agent); err != nil {
		t.Fatal(err)
	}
	peer := member(t, db, a, a.scope.TenantID, "teammate")
	foreign := member(t, db, a, "foreign", a.scope.UserID)
	if _, err := s.ConfigurePolicy(ctx, a.scope, a.agent, wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.SkillCrystallization}}); err != nil {
		t.Fatal(err)
	}
	if rows, err := s.ListBrowserWorkflows(ctx, a.scope, a.agent); err != nil || rows == nil || len(rows) != 0 {
		t.Fatal("initial workflow list", rows, err)
	}
	digest := func(s string) string { return "sha256:" + strings.Repeat(s, 64) }
	// A later candidate reuses the original digest. Count each invocation once
	// even when multiple candidate versions point at the same immutable bundle.
	for i, key := range []string{"a", "b", "c", "a"} {
		c, err := s.Trigger(ctx, a.scope, a.agent, fmt.Sprintf("campaign-%d", i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO agent_versions(agent_id,version,parent_version,lifecycle_state,system_prompt,model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids)
			SELECT agent_id,$2,1,'ARCHIVED',system_prompt,model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids
			FROM agent_versions WHERE agent_id=$1 AND version=1`, a.agent, i+2); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO evolution_candidates(campaign_id,agent_id,ordinal,candidate_version,mutation_diff,synthesized_skill_digests)
			VALUES($1,$2,1,$3,'{"browser_workflow":{"skill_name":"read-report","target_domains":["reports.example","assets.example"]}}',jsonb_build_array($4::text))`, c.ID, a.agent, i+2, digest(key)); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO evolution_browser_workflows(campaign_id,ordinal,workflow) VALUES($1,1,'{"source_trace_ids":["private-trace"]}')`, c.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec("UPDATE evolution_campaigns SET status='REJECTED' WHERE id=$1", c.ID); err != nil {
			t.Fatal(err)
		}
	}
	record := func(owner fundedAgent, v int, key string, hits, fallbacks int) {
		t.Helper()
		run := outcome(t, db, owner, owner.sid, v, false)
		if _, err := db.Exec(`INSERT INTO browser_workflow_receipts(run_id,session_id,user_id,agent_id,agent_version,checkpoint_step,receipt_index,operation_id,skill_digest,outcome,failed_step,receipt)
			SELECT $1,$2,$3,$4,$5,1,i,i::text,$6,CASE WHEN i <= $7 THEN 'fast_success' ELSE 'dom_drift_fallback' END,
				CASE WHEN i > $7 THEN 3 END,'{"note":"private-receipt"}'
			FROM generate_series(1,$8::int) i`, run, owner.sid, owner.user, owner.agent, v, digest(key), hits, hits+fallbacks); err != nil {
			t.Fatal(err)
		}
	}
	record(a, 2, "a", 2, 1)
	record(a, 5, "a", 1, 0)
	record(a, 3, "b", 0, 1)
	for _, other := range []fundedAgent{peer, foreign} {
		record(other, 2, "a", 0, 1)
		if _, err := s.ListBrowserWorkflows(ctx, other.scope, a.agent); !errors.Is(err, wire.ErrNotFound) {
			t.Fatalf("a non-creator could see the Agent's workflows: %v", err)
		}
	}
	rows, err := s.ListBrowserWorkflows(ctx, a.scope, a.agent)
	if err != nil || len(rows) != 3 {
		t.Fatal(rows, err)
	}
	r := rows[0]
	if r.Version != 5 || r.AgentID != a.agent || r.SkillDigest != digest("a") || r.SkillName != "read-report" ||
		strings.Join(r.TargetDomains, ",") != "reports.example,assets.example" || r.FastSuccess != 3 || r.DriftFallback != 1 ||
		r.FastPathHitRate == nil || *r.FastPathHitRate != 0.75 || r.LifecycleState != "ARCHIVED" {
		t.Fatalf("wrong committed hit rate or metadata: %+v", r)
	}
	if rows[1].Version != 4 || rows[1].FastPathHitRate != nil || rows[2].Version != 3 || rows[2].FastPathHitRate == nil || *rows[2].FastPathHitRate != 0 {
		t.Fatalf("untried and drift-only workflows: %+v", rows)
	}
	raw, err := json.Marshal(rows)
	if err != nil || strings.Contains(string(raw), "private-trace") || strings.Contains(string(raw), "private-receipt") || !strings.Contains(string(raw), `"fast_path_hit_rate":null`) {
		t.Fatalf("unexpected workflow projection: %s (%v)", raw, err)
	}
}
