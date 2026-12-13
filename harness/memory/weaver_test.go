package memory_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/attribute"
)

func sid() string {
	var b [16]byte
	rand.Read(b[:])
	s := hex.EncodeToString(b[:])
	return s[:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:]
}

type model struct {
	providers.Loopback
	output       string
	count        int
	lastEvidence string
}

func (m *model) Complete(ctx context.Context, req providers.ChatRequest) (providers.ChatResult, error) {
	m.count++
	for _, msg := range req.Messages {
		if msg.Role == api.User && len(msg.Parts) > 0 {
			m.lastEvidence = msg.Parts[0].Text
		}
	}
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: m.output}}}}, nil
}
func memoryTestPostgres(t *testing.T) (*sql.DB, *store.Postgres) {
	t.Helper()
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	pool, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Close() })
	schema := "weave_" + strings.ReplaceAll(sid(), "-", "")
	if _, err = pool.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Exec("DROP SCHEMA " + schema + " CASCADE") })
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, e := url.Parse(dsn)
		if e != nil {
			t.Fatal(e)
		}
		q := u.Query()
		q.Set("search_path", schema+",public")
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path=" + schema + ",public"
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	files, _ := filepath.Glob("../../deploy/postgres/migrations/*.up.sql")
	for _, p := range files {
		b, e := os.ReadFile(p)
		if e != nil {
			t.Fatal(e)
		}
		if e = pgpool.ApplyMigration(t.Context(), db, b); e != nil {
			t.Fatalf("%s: %v", filepath.Base(p), e)
		}
	}
	return db, store.NewPostgres(db)
}

func TestPostgresWeaveLineage(t *testing.T) {
	ctx := t.Context()
	db, repo := memoryTestPostgres(t)
	owner := api.Scope{TenantID: "weave-tenant", UserID: "resident"}
	s, appendEvidence := weaveSession(t, db, repo, owner)
	next := func(text string) memory.Lease { return appendEvidence(text, "") }
	m := &model{}
	w := memory.Weaver{Store: memory.Postgres{DB: db}, Chat: m}
	r := next("I live in Beijing and prefer Python")
	var err error
	m.output = `{"operations":[{"type":"ADD_FACT","content":"I live in Beijing"},{"type":"ADD_FACT","content":"I prefer Python"},{"type":"UPSERT_CORE_BLOCK","content":"Python developer","expected_version":0}],"episodic_digest":"At home in Beijing"}`
	if err = w.Run(ctx, s, r, true, 1, 1); err != nil {
		t.Fatal(err)
	}
	gen, err := repo.MemoryGeneration(ctx, s)
	if err != nil || gen < 4 {
		t.Fatal("fact, core block or episode write did not invalidate memory recall", gen, err)
	}
	if err = w.Run(ctx, s, r, true, 1, 1); err != nil || m.count != 1 {
		t.Fatal("replayed", err, m.count)
	}
	rows, err := w.Store.HybridSearch(ctx, s, true, memory.Query{Text: "where does user live"})
	if err != nil || len(rows) != 1 || rows[0].Fact != "I live in Beijing" {
		t.Fatalf("Beijing lookup: %+v, %v", rows, err)
	}
	old := rows[0].ID
	if _, err = db.Exec("UPDATE agent_runs SET status='COMPLETED',lease_owner=NULL,lease_expires_at=NULL WHERE id=$1", r.RunID); err != nil {
		t.Fatal(err)
	}
	r = next("I moved to Singapore this month")
	b, _ := json.Marshal(map[string]any{"operations": []map[string]string{{"type": "SUPERSEDE_FACT", "target_memory_id": old, "content": "I live in Singapore"}}})
	m.output = string(b)
	stale := r
	stale.Epoch++
	if err = w.Run(ctx, s, stale, true, 2, 2); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale lease", err)
	}
	if err = w.Run(ctx, s, r, true, 2, 2); err != nil {
		t.Fatal(err)
	}
	rows, err = w.Store.HybridSearch(ctx, s, true, memory.Query{Text: "where does user live"})
	if err != nil || len(rows) != 1 || rows[0].Fact != "I live in Singapore" {
		t.Fatal(rows, err)
	}
	rows, err = w.Store.HybridSearch(ctx, s, true, memory.Query{Text: "Singapore", IncludeSupersededHistory: true})
	if err != nil || len(rows) != 2 || rows[1].SupersededByID != rows[0].ID {
		t.Fatal(rows, err)
	}
	var cursor int
	db.QueryRow("SELECT last_weaved_seq_no FROM sessions WHERE id=$1", s.ID).Scan(&cursor)
	core, err := w.Store.ReadCore(ctx, s, true)
	if cursor != 2 || err != nil || len(core) != 1 || core[0].Content != "Python developer" {
		t.Fatal(cursor, core, err)
	}
	foreign := s
	// Independent semantic and lexical ranking puts the matching residence at
	// the head. Distance-only retrieval also works with no overlapping term.
	if _, e := db.Exec(`UPDATE memories SET embedding=CASE WHEN content LIKE '%Singapore%' THEN '[1,0]'::vector ELSE '[0,1]'::vector END`); e != nil {
		t.Fatal(e)
	}
	near, e := w.Store.HybridSearch(ctx, s, true, memory.Query{Text: "residence", Embedding: []float32{1, 0}, Limit: 1})
	if e != nil || len(near) != 1 || near[0].Fact != "I live in Singapore" {
		t.Fatal("semantic ranking", near, e)
	}
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	tp, e := telemetry.Init(ctx, "lamp-runtime", telemetry.Config{})
	if e != nil {
		t.Fatal(e)
	}
	defer tp.Shutdown(context.Background())
	fused, e := w.Store.HybridSearch(ctx, s, true, memory.Query{Text: "Singapore", Embedding: []float32{0, 1}})
	if e != nil || len(fused) != 2 || fused[0].Fact != "I live in Singapore" {
		t.Fatal("RRF merge", fused, e)
	}
	ranks, e := w.Store.PrefetchLexical(ctx, s, true, "Singapore")
	if e != nil || len(ranks) != 1 || ranks[0] != fused[0].ID {
		t.Fatal("unexpected active lexical ranking", ranks, e)
	}
	merged, e := w.Store.HybridSearch(ctx, s, true, memory.Query{LexicalIDs: ranks, Embedding: []float32{0, 1}})
	if e != nil || !reflect.DeepEqual(merged, fused) {
		t.Fatal("warm and cold RRF differ", merged, e)
	}
	lex, e := w.Store.HybridSearch(ctx, s, true, memory.Query{LexicalIDs: append(ranks, old)})
	if e != nil || len(lex) != 1 || lex[0].ID != fused[0].ID {
		t.Fatal("warm lexical query admitted a superseded fact", lex, e)
	}
	if after, e := repo.MemoryGeneration(ctx, s); e != nil || after <= gen {
		t.Fatal("supersession did not invalidate recall", after, e)
	}
	foreign.Owner.UserID = "someone-else"
	if rows, e := w.Store.HybridSearch(ctx, foreign, true, memory.Query{LexicalIDs: ranks}); e != nil || len(rows) > 0 {
		t.Fatal("cached rank bypassed scoped lookup", e)
	}
	leaked, err := w.Store.HybridSearch(ctx, foreign, true, memory.Query{Text: "Singapore"})
	if err != nil || len(leaked) > 0 {
		t.Fatal("scope", leaked, err)
	}
	spans := tp.Recorder.Ended()
	if len(spans) != 5 {
		t.Fatalf("expected five retrievals, got %d", len(spans))
	}
	for i, expected := range [][]harness.Memory{fused, merged, lex, nil, nil} {
		span := spans[i]
		attrs := attribute.NewSet(span.Attributes()...)
		ms, _ := attrs.Value("lamp.memory.latency_ms")
		idAttr, idsOK := attrs.Value("lamp.memory.ids")
		scoreAttr, scoresOK := attrs.Value("lamp.memory.rrf_scores")
		ids, scores := idAttr.AsStringSlice(), scoreAttr.AsFloat64Slice()
		if span.Name() != "retriever" || ms.AsFloat64() <= 0 || !idsOK || !scoresOK || len(ids) != len(expected) || len(scores) != len(expected) {
			t.Fatalf("invalid retrieval metadata for query %d", i)
		}
		for j, m := range expected {
			want := 1.0 / 61
			if i < 2 && j == 0 {
				want += 1.0 / 62
			}
			if ids[j] != m.ID || math.Abs(scores[j]-want) > 1e-12 {
				t.Fatalf("wrong authorized RRF result at %d/%d", i, j)
			}
		}
		for _, a := range span.Attributes() {
			if strings.Contains(a.Value.Emit(), "Singapore") {
				t.Fatal("query or memory content in retriever metadata")
			}
		}
	}
	t.Run("inactive events cannot become new personal facts", func(t *testing.T) {
		finish := func(lease memory.Lease) {
			t.Helper()
			if _, err := db.Exec("UPDATE agent_runs SET status='COMPLETED',lease_owner=NULL,lease_expires_at=NULL WHERE id=$1", lease.RunID); err != nil {
				t.Fatal(err)
			}
		}
		finish(r)
		finish(next("inactive-evidence-marker"))
		if _, err := repo.RewindSession(ctx, owner, s.ID, 2); err != nil {
			t.Fatal(err)
		}
		finish(appendEvidence("external-evidence-marker", harness.InteropSource))
		fresh := next("visible-evidence-marker")
		current, err := repo.Get(ctx, owner, s.ID)
		if err != nil {
			t.Fatal(err)
		}
		current.AgentVersion = s.AgentVersion
		m.output = `{"operations":[]}`
		if err := w.Run(ctx, current, fresh, true, 3, 5); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(m.lastEvidence, "external-evidence-marker") || strings.Contains(m.lastEvidence, "inactive-evidence-marker") || !strings.Contains(m.lastEvidence, "visible-evidence-marker") {
			t.Fatal("weaver used the wrong event set after divergence")
		}
	})
	t.Run("new and reused fact intervals", func(t *testing.T) {
		checkFactIntervals(t, db, repo)
	})
	t.Run("indexed recall preserves visibility and tracks vector writes", func(t *testing.T) {
		checkIndexedRecall(t, db, repo)
	})
	// The down migration must never resurrect this superseded fact.
	down, err := os.ReadFile("../../deploy/postgres/migrations/0007_scheduler_and_temporal_memory.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	if _, err = db.ExecContext(ctx, string(down)); err == nil || !strings.Contains(err.Error(), "cannot discard temporal memory lineage") {
		t.Fatalf("expected temporal memory downgrade guard, got %v", err)
	}
	if _, err := db.ExecContext(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
}

func checkIndexedRecall(t *testing.T, db *sql.DB, repo *store.Postgres) {
	ctx := t.Context()
	reader := memory.Postgres{DB: db}
	s, _ := weaveSession(t, db, repo, api.Scope{TenantID: "index-tenant", UserID: "resident"})
	other, _ := weaveSession(t, db, repo, api.Scope{TenantID: "other-index-tenant", UserID: "resident"})
	if _, err := db.ExecContext(ctx, `BEGIN;
 INSERT INTO agent_definitions(id,visibility,archetype) VALUES ('index-specialist','SYSTEM','TASK_SPECIALIST');
 INSERT INTO agent_versions(agent_id,version,system_prompt,model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids)
 VALUES ('index-specialist',1,'test','{}','{}','{}','[]','NONE','AGENT_ONLY','[]'); COMMIT;`); err != nil {
		t.Fatal(err)
	}
	v := make([]float32, 1536)
	v[0] = 100000 // valid float32, outside half precision's finite range
	embedding, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	insert := func(dot, agent, content string) string {
		t.Helper()
		var id string
		err := db.QueryRowContext(ctx, `INSERT INTO memories(id,dot_id,scope,agent_id,content,embedding)
 VALUES(gen_random_uuid(),$1,CASE WHEN $2='' THEN 'USER_GLOBAL' ELSE 'AGENT_SCOPED' END,NULLIF($2,''),$3,$4::vector)
 RETURNING id`, dot, agent, content, string(embedding)).Scan(&id)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	scoped := insert(s.DotID, s.AgentID, "visible")
	global := insert(s.DotID, "", "global")
	hidden := insert(s.DotID, "index-specialist", "other agent")
	foreign := insert(other.DotID, other.AgentID, "other tenant")
	old := insert(s.DotID, s.AgentID, "old")
	if _, err := db.ExecContext(ctx, `UPDATE memories SET superseded_at=now() WHERE id=$1`, old); err != nil {
		t.Fatal(err)
	}
	check := func(session harness.Session, allowGlobal bool, q memory.Query, ids ...string) {
		t.Helper()
		rows, err := reader.HybridSearch(ctx, session, allowGlobal, q)
		if err != nil || len(rows) != len(ids) {
			t.Fatalf("expected %v, got %+v (%v)", ids, rows, err)
		}
		for i, row := range rows {
			if row.ID != ids[i] {
				t.Fatalf("rank %d: got %s, want %s", i, row.ID, ids[i])
			}
		}
	}
	check(s, true, memory.Query{Text: "global", Embedding: v}, global, scoped)
	warm := memory.Query{LexicalIDs: []string{foreign, hidden, old, global}, Embedding: v}
	check(s, true, warm, global, scoped)
	check(s, false, warm, scoped)
	check(s, false, memory.Query{Text: "old", Embedding: v, IncludeSupersededHistory: true}, old, scoped)
	stale := s
	stale.AgentVersion++
	check(stale, true, warm)

	if _, err := db.ExecContext(ctx, `UPDATE memories SET embedding='[0,1]'::vector WHERE id=$1`, scoped); err != nil {
		t.Fatal(err)
	}
	check(s, false, memory.Query{Embedding: v})
	check(s, false, memory.Query{Embedding: []float32{0, 1}}, scoped)
	if _, err := db.ExecContext(ctx, `UPDATE memories SET embedding=$2::vector WHERE id=$1`, scoped, string(embedding)); err != nil {
		t.Fatal(err)
	}
	check(s, false, memory.Query{Embedding: v}, scoped)
	// An ordinary fact edit invalidates the old vector at the public writer.
	if err := repo.Put(ctx, harness.Memory{Owner: s.Owner, DotID: s.DotID, ID: scoped, AgentID: s.AgentID, Scope: harness.AgentScoped, Fact: "edited"}); err != nil {
		t.Fatal(err)
	}
	check(s, false, memory.Query{Embedding: v})
}

func weaveSession(t *testing.T, db *sql.DB, repo *store.Postgres, owner api.Scope) (harness.Session, func(string, string) memory.Lease) {
	t.Helper()
	ctx := t.Context()
	_, s, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	s.AgentID = "dot-default"
	s.AgentVersion = 1
	var sequence uint64
	return s, func(text string, source string) memory.Lease {
		t.Helper()
		e := harness.SessionEvent{ID: sid(), DotID: s.DotID, SessionID: s.ID, Owner: owner, Modality: api.Text, Role: api.User, Text: text}
		if source != "" {
			e.Tool, _ = json.Marshal(map[string]string{"lamp_untrusted_source": source})
		}
		if err := repo.Append(ctx, e, sequence); err != nil {
			t.Fatal(err)
		}
		sequence++
		return insertWeaveLease(t, db, s)
	}
}

func insertWeaveLease(t *testing.T, db *sql.DB, s harness.Session) memory.Lease {
	t.Helper()
	r := memory.Lease{RunID: sid(), Owner: "weaver", Epoch: 1}
	_, err := db.ExecContext(t.Context(), `INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,status,input,lease_owner,lease_epoch,lease_expires_at,origin,run_kind) SELECT $1,d.user_id,$2,d.id,$3,'immediate','RUNNING','{}',$4,1,now()+interval '2 minutes','MEMORY_WEAVE','MEMORY_WEAVE' FROM dots d WHERE d.id=$5`, r.RunID, []byte(s.Owner.TenantID), s.ID, r.Owner, s.DotID)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func checkFactIntervals(t *testing.T, db *sql.DB, repo *store.Postgres) {
	ctx := t.Context()
	s, evidence := weaveSession(t, db, repo, api.Scope{TenantID: "weave-tenant", UserID: "intervals"})
	m := &model{}
	w := memory.Weaver{Store: memory.Postgres{DB: db}, Chat: m}
	weave := func(seq uint64, ops ...memory.Operation) {
		t.Helper()
		r := evidence("Update the recorded compass directions", "")
		output, err := json.Marshal(map[string]any{"operations": ops})
		if err != nil {
			t.Fatal(err)
		}
		m.output = string(output)
		if err = w.Run(ctx, s, r, false, seq, seq); err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec("UPDATE agent_runs SET status='COMPLETED',lease_owner=NULL,lease_expires_at=NULL WHERE id=$1", r.RunID); err != nil {
			t.Fatal(err)
		}
	}
	lookup := func(history bool) map[string]harness.Memory {
		t.Helper()
		rows, err := w.Store.HybridSearch(ctx, s, false, memory.Query{Text: "compass", IncludeSupersededHistory: history})
		if err != nil {
			t.Fatal(err)
		}
		facts := make(map[string]harness.Memory, len(rows))
		for _, r := range rows {
			if _, dup := facts[r.Fact]; dup {
				t.Fatalf("duplicated fact %q", r.Fact)
			}
			facts[r.Fact] = r
		}
		return facts
	}
	weave(1, memory.Operation{Type: "ADD_FACT", Content: "compass north"}, memory.Operation{Type: "ADD_FACT", Content: "compass south"},
		memory.Operation{Type: "ADD_FACT", Content: "compass east"}, memory.Operation{Type: "ADD_FACT", Content: "compass west"})
	// Simulate an earlier writer seeing a clock ahead of this transaction.
	if _, err := db.Exec(`UPDATE memories SET valid_from=clock_timestamp()+interval '1 hour'
		WHERE dot_id=$1 AND content IN ('compass north','compass west')`, s.DotID); err != nil {
		t.Fatal(err)
	}
	before := lookup(false)
	weave(2, memory.Operation{Type: "SUPERSEDE_FACT", TargetMemoryID: before["compass north"].ID, Content: "compass northeast", Reason: "duplicate"},
		memory.Operation{Type: "SUPERSEDE_FACT", TargetMemoryID: before["compass south"].ID, Content: " COMPASS EAST "},
		memory.Operation{Type: "RETRACT_FACT", TargetMemoryID: before["compass west"].ID, Reason: "user correction"})
	history, active := lookup(true), lookup(false)
	former, latest := history["compass north"], active["compass northeast"]
	if len(history) != 5 || len(active) != 2 || former.SupersededByID != latest.ID || former.SupersededAt == nil || former.RetractionReason != "" ||
		former.SupersededAt.Before(former.ValidFrom) || !former.SupersededAt.Equal(latest.ValidFrom) {
		t.Fatalf("invalid replacement interval: %+v -> %+v", former, latest)
	}
	reused, previous := active["compass east"], history["compass south"]
	if !reflect.DeepEqual(reused, before["compass east"]) || previous.SupersededByID != reused.ID || previous.SupersededAt == nil ||
		previous.SupersededAt.Before(reused.ValidFrom) || previous.SupersededAt.Before(previous.ValidFrom) {
		t.Fatal("reused fact lost its evidence, validity or lineage", previous, reused)
	}
	withdrawn := history["compass west"]
	if withdrawn.SupersededAt == nil || withdrawn.SupersededAt.Before(withdrawn.ValidFrom) || withdrawn.SupersededByID != "" || withdrawn.RetractionReason != "user correction" {
		t.Fatalf("invalid retraction: %+v", withdrawn)
	}
}
