package gateway

import (
	"database/sql"
	"errors"
	"os"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store"
)

// Start at the authenticated public endpoint, then verify independently
// against the runtime reader (including a stale speculative rank list).
func TestMemoryStudioForgetClosesEvidence(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	repo := store.NewPostgres(db)
	s := &service{roles: Roles{Gateway: true, Harness: true}, repo: repo, db: db, access: studioAccess()}
	h := s.handler(func() bool { return true })
	const fact = "Comet stays in Oslo"
	item := createStudioItem(t, h, "owner", fact, "SEMANTIC", harness.UserGlobal, "", 5)
	dot, session, err := repo.EnsureDot(ctx, studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	session.AgentID, session.AgentVersion = api.DefaultAgentID, 1
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE memories SET embedding='[1,0]'::vector,source_session_id=$2,source_start_seq=1,source_end_seq=1 WHERE id=$1`, item.ID, session.ID)
	exec(`INSERT INTO memory_entities (dot_id,scope,canonical_name,entity_type,normalized_name)
 VALUES($1,'USER_GLOBAL','Comet','PERSON','comet'),($1,'USER_GLOBAL','Oslo','PLACE','oslo')`, dot.ID)
	exec(`UPDATE memory_entities SET summary=$2,normalized_aliases=ARRAY['osloalias']
 WHERE dot_id=$1 AND normalized_name='comet'`, dot.ID, fact)
	exec(`INSERT INTO memory_entity_vectors(entity_id,embedding)
 SELECT id,array_fill(1::real,ARRAY[1536])::vector::halfvec FROM memory_entities WHERE dot_id=$1`, dot.ID)
	exec(`INSERT INTO memory_edges (dot_id,scope,source_entity_id,target_entity_id,relation,fact,source_memory_id)
 SELECT a.dot_id,'USER_GLOBAL',a.id,b.id,'lives',v.fact,v.src
 FROM memory_entities a JOIN memory_entities b USING(dot_id)
 CROSS JOIN (VALUES ('Resides in Norway',$2::uuid),($3::text,NULL::uuid)) v(fact,src)
 WHERE a.dot_id=$1 AND a.normalized_name='comet' AND b.normalized_name='oslo'`, dot.ID, item.ID, fact)
	e := harness.SessionEvent{ID: newUUID(), Owner: session.Owner, SessionID: session.ID, DotID: dot.ID, Role: api.User, Text: fact, Modality: api.Text}
	if err = repo.Append(ctx, e, 0); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO episodic_digests(session_id,start_seq,end_seq,content,start_at,end_at)
 VALUES($1,1,1,$2,now(),now())`, session.ID, fact)
	reader := memory.Postgres{DB: db}
	ranks, err := reader.PrefetchLexical(ctx, session, true, "Oslo")
	if err != nil || len(ranks) != 1 || ranks[0] != item.ID {
		t.Fatalf("missing active rank %v, %v", ranks, err)
	}
	search := func(q memory.Query) []harness.Memory {
		t.Helper()
		rows, err := reader.HybridSearch(ctx, session, true, q)
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}
	path := studioPath + "/items/" + item.ID
	studioRequest(t, h, "DELETE", path, "other-tenant", nil, 404)
	if len(search(memory.Query{Text: "Oslo"})) < 2 {
		t.Fatal("graph and active document must be available before deletion")
	}
	if episodes, err := reader.RecallEpisodes(ctx, session, true, "Oslo"); err != nil || len(episodes) != 1 {
		t.Fatalf("initial episodes: %v, %v", episodes, err)
	}
	exec(`INSERT INTO memories (id,dot_id,content,superseded_at,superseded_by_id,retraction_reason)
 VALUES(gen_random_uuid(),$1,$2,now(),$3,'duplicate'),(gen_random_uuid(),$1,'Comet used to live in Lima',now(),$3,'correction')`, dot.ID, fact, item.ID)
	if episodes, err := reader.RecallEpisodes(ctx, session, true, "Oslo"); err != nil || len(episodes) != 0 {
		t.Fatalf("superseded text in episodes: %v, %v", episodes, err)
	}
	before, err := repo.MemoryGeneration(ctx, session)
	if err != nil {
		t.Fatal(err)
	}
	studioRequest(t, h, "DELETE", path, "owner", nil, 204)
	studioRequest(t, h, "DELETE", path, "owner", nil, 404)
	if after, err := repo.MemoryGeneration(ctx, session); err != nil || after <= before {
		t.Fatalf("stale recall generation %d <= %d, %v", after, before, err)
	}
	for _, q := range []memory.Query{
		{Text: "Oslo"}, {Text: "Oslo", IncludeSupersededHistory: true},
		{LexicalIDs: ranks, GraphText: "Comet"}, {Embedding: []float32{1, 0}, IncludeSupersededHistory: true},
	} {
		if rows := search(q); len(rows) != 0 {
			t.Fatalf("recalled forgotten evidence: %+v", rows)
		}
	}
	if rows := search(memory.Query{Text: "Lima", IncludeSupersededHistory: true}); len(rows) != 1 || rows[0].SupersededAt == nil || rows[0].SupersededByID != "" {
		t.Fatalf("lost genuine correction: %+v", rows)
	}
	if found, err := reader.HasVectors(ctx, session, true, true); err != nil || found {
		t.Fatalf("forgotten vectors still visible: %t, %v", found, err)
	}
	if episodes, err := reader.RecallEpisodes(ctx, session, true, "Oslo"); err != nil || len(episodes) != 0 {
		t.Fatalf("forgotten episodes: %v, %v", episodes, err)
	}
	graph := studioJSON[studioTestGraph](t, studioRequest(t, h, "GET", studioPath+"/graph?q=oslo", "owner", nil, 200))
	if len(graph.Entities)+len(graph.Edges) != 0 {
		t.Fatalf("graph after deletion: %+v", graph)
	}
	if err := repo.Put(ctx, harness.Memory{Owner: session.Owner, ID: item.ID, DotID: dot.ID, Scope: harness.UserGlobal, Fact: fact}); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("stable ID replay: %v", err)
	}
	// An independently supported edge can keep the endpoint alive. It must
	// not revive the old cached summary or aliases for that endpoint.
	exec(`INSERT INTO memory_entities (dot_id,scope,canonical_name,entity_type,normalized_name)
 VALUES($1,'USER_GLOBAL','Nova','PERSON','nova')`, dot.ID)
	exec(`INSERT INTO memory_edges(dot_id,scope,source_entity_id,target_entity_id,relation,fact)
 SELECT a.dot_id,'USER_GLOBAL',a.id,b.id,'knows','Comet knows Nova'
 FROM memory_entities a JOIN memory_entities b USING(dot_id)
 WHERE a.dot_id=$1 AND a.normalized_name='comet' AND b.normalized_name='nova'`, dot.ID)
	for _, text := range []string{"osloalias", "Oslo"} {
		graph := studioJSON[studioTestGraph](t, studioRequest(t, h, "GET", studioPath+"/graph?q="+text, "owner", nil, 200))
		if len(graph.Entities)+len(graph.Edges) != 0 || len(search(memory.Query{Text: text})) != 0 {
			t.Fatalf("stale graph attributes visible for %q", text)
		}
	}
	graph = studioJSON[studioTestGraph](t, studioRequest(t, h, "GET", studioPath+"/graph?q=Comet", "owner", nil, 200))
	if len(graph.Edges) != 1 || len(graph.Entities) != 2 || graph.Entities[0].Summary != "" || graph.Entities[1].Summary != "" {
		t.Fatalf("independent evidence lost or stale summary exposed: %+v", graph)
	}
}
