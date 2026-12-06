package memory_test

import (
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

func TestGraphRecallTwoHopsAndVisibility(t *testing.T) {
	db, repo := memoryTestPostgres(t)
	ctx := t.Context()
	s, _ := weaveSession(t, db, repo, api.Scope{TenantID: "graph", UserID: "owner"})
	other, _ := weaveSession(t, db, repo, api.Scope{TenantID: "other-graph", UserID: "owner"})
	if _, err := db.ExecContext(ctx, `BEGIN;
 INSERT INTO agent_definitions(id,visibility,archetype) VALUES ('graph-hidden','SYSTEM','TASK_SPECIALIST');
 INSERT INTO agent_versions(agent_id,version,system_prompt,model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids)
 VALUES ('graph-hidden',1,'test','{}','{}','{}','[]','NONE','AGENT_ONLY','[]'); COMMIT;`); err != nil {
		t.Fatal(err)
	}
	entity := func(dot, agent, name string) string {
		t.Helper()
		var id string
		err := db.QueryRowContext(ctx, `INSERT INTO memory_entities(dot_id,scope,agent_id,canonical_name,normalized_name,entity_type)
 VALUES($1,CASE WHEN $2='' THEN 'USER_GLOBAL' ELSE 'AGENT_SCOPED' END,nullif($2,''),$3,lower($3),'fixture') RETURNING id`,
			dot, agent, name).Scan(&id)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	edge := func(dot, agent, from, to, fact string) string {
		t.Helper()
		var id string
		err := db.QueryRowContext(ctx, `INSERT INTO memory_edges(dot_id,scope,agent_id,source_entity_id,target_entity_id,relation,fact)
 VALUES($1,CASE WHEN $2='' THEN 'USER_GLOBAL' ELSE 'AGENT_SCOPED' END,nullif($2,''),$3,$4,'relates', $5) RETURNING id`,
			dot, agent, from, to, fact).Scan(&id)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	a := entity(s.DotID, s.AgentID, "Acorn Station")
	b := entity(s.DotID, s.AgentID, "Beacon")
	c := entity(s.DotID, s.AgentID, "Copper")
	global := entity(s.DotID, "", "Shared")
	hidden := entity(s.DotID, "graph-hidden", "Hidden")
	otherA := entity(other.DotID, other.AgentID, "Acorn Station")
	otherB := entity(other.DotID, other.AgentID, "Foreign")
	ab := edge(s.DotID, s.AgentID, a, b, "Acorn Station belongs to Beacon")
	bc := edge(s.DotID, s.AgentID, b, c, "Copper handles overnight maintenance")
	gb := edge(s.DotID, "", b, global, "Shared connection")
	edge(s.DotID, s.AgentID, b, hidden, "Invisible endpoint")
	edge(s.DotID, "graph-hidden", b, c, "Invisible edge")
	edge(other.DotID, other.AgentID, otherA, otherB, "Foreign evidence")

	reader := memory.Postgres{DB: db}
	query := memory.Query{Text: "Who works with Acorn Station?"}
	check := func(session harness.Session, global bool, expected ...string) {
		t.Helper()
		rows, err := reader.HybridSearch(ctx, session, global, query)
		if err != nil || len(rows) != len(expected) {
			t.Fatalf("got %+v (%v), want %v", rows, err, expected)
		}
		seen := make(map[string]bool)
		for _, row := range rows {
			if row.Owner != session.Owner || row.DotID != session.DotID || row.Kind != harness.MemoryGraph {
				t.Fatalf("unscoped recall: %+v", row)
			}
			if row.ID == bc && strings.Contains(strings.ToLower(row.Fact), "acorn") {
				t.Fatal("multi-hop evidence must have zero seed overlap")
			}
			seen[row.ID] = true
		}
		for _, id := range expected {
			if !seen[id] {
				t.Fatalf("missing graph fact %s from %+v", id, rows)
			}
		}
	}
	check(s, false, ab, bc)
	check(s, true, ab, bc, gb)
	stale := s
	stale.AgentVersion++
	check(stale, true)
	wrongDot := s
	wrongDot.DotID = other.DotID
	check(wrongDot, true)

	var linked string
	if err := db.QueryRowContext(ctx, `INSERT INTO memories(id,dot_id,scope,agent_id,content,embedding)
 VALUES(gen_random_uuid(),$1,'AGENT_SCOPED',$2,'Copper handles overnight maintenance','[1,0]'::vector)
 RETURNING id`, s.DotID, s.AgentID).Scan(&linked); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE memory_edges SET source_memory_id=$1 WHERE id=$2`, linked, bc); err != nil {
		t.Fatal(err)
	}
	initialGeneration, err := repo.MemoryGeneration(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	query.Embedding = []float32{1, 0}
	rows, err := reader.HybridSearch(ctx, s, false, query)
	if err != nil || len(rows) != 2 || rows[0].ID != linked || rows[1].ID != ab {
		t.Fatalf("graph and vector ranks should fuse on the same source fact: %+v (%v)", rows, err)
	}
	var count int
	var accessed bool
	if err := db.QueryRowContext(ctx, `SELECT access_count,last_accessed_at IS NOT NULL FROM memories WHERE id=$1`, linked).Scan(&count, &accessed); err != nil || count != 1 || !accessed {
		t.Fatalf("expected one recall to update access accounting: %d %v (%v)", count, accessed, err)
	}
	if generation, err := repo.MemoryGeneration(ctx, s); err != nil || generation != initialGeneration {
		t.Fatalf("accounting changed recall generation: %d, want %d (%v)", generation, initialGeneration, err)
	}
	controller, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(controller)
	if err != nil {
		t.Fatal(err)
	}
	defer restore()
	if err = controller.Override(ctx, defcon.CoreSurvival); err != nil {
		t.Fatal(err)
	}
	rows, err = reader.HybridSearch(ctx, s, false, query)
	if err != nil || len(rows) != 0 {
		t.Fatalf("DEFCON 2 still used graph or vector recall: %+v (%v)", rows, err)
	}
}

func TestEpisodicRecallExcludesDiscardedLineage(t *testing.T) {
	db, repo := memoryTestPostgres(t)
	ctx := t.Context()
	s, evidence := weaveSession(t, db, repo, api.Scope{TenantID: "episodes", UserID: "owner"})
	add := func(seq int, text string) {
		t.Helper()
		run := evidence(text, "")
		if _, err := db.ExecContext(ctx, `UPDATE agent_runs SET status='COMPLETED',lease_owner=NULL,lease_expires_at=NULL WHERE id=$1`, run.RunID); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO episodic_digests(session_id,start_seq,end_seq,content,start_at,end_at)
 VALUES($1,$2,$2,$3,now(),now())`, s.ID, seq, text); err != nil {
			t.Fatal(err)
		}
	}
	add(1, "Notebook setup")
	add(2, "Notebook removed")
	reader := memory.Postgres{DB: db}
	check := func(s harness.Session, expected int) []string {
		t.Helper()
		episodes, err := reader.RecallEpisodes(ctx, s, false, "notebook")
		if err != nil || len(episodes) != expected {
			t.Fatalf("episodes: %v (%v), want %d", episodes, err, expected)
		}
		return episodes
	}
	check(s, 2)
	current, err := repo.RewindSession(ctx, s.Owner, s.ID, 1)
	if err != nil {
		t.Fatal(err)
	}
	current.AgentVersion = s.AgentVersion
	if episodes := check(current, 1); episodes[0] != "Notebook setup" {
		t.Fatalf("unexpected retained episode %q", episodes[0])
	}
	check(s, 0)
}
