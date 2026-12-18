package memory_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/providers"
)

func TestPostgresEpisodeRecallExcludesRetiredFacts(t *testing.T) {
	ctx := t.Context()
	db, repo := memoryTestPostgres(t)
	s, evidence := weaveSession(t, db, repo, api.Scope{TenantID: "episodes", UserID: "reader"})
	other, _ := weaveSession(t, db, repo, api.Scope{TenantID: "foreign", UserID: "reader"})
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	digest := func(seq int, text string) {
		t.Helper()
		lease := evidence(text, "")
		exec(`UPDATE agent_runs SET status='COMPLETED',lease_owner=NULL,lease_expires_at=NULL WHERE id=$1`, lease.RunID)
		exec(`INSERT INTO episodic_digests(session_id,start_seq,end_seq,content,start_at,end_at)
 VALUES($1,$2,$2,$3,now(),now())`, s.ID, seq, text)
	}
	const current = "Notebook remains on Mars"
	digest(1, current)
	digest(2, "Notebook relocated to another city")
	exec(`INSERT INTO memories(id,dot_id,content,source_session_id,source_start_seq,source_end_seq,superseded_at)
 VALUES(gen_random_uuid(),$1,'I live in Oslo',$2,2,2,now())`, s.DotID, s.ID)
	exec(`INSERT INTO memories(id,dot_id,content,superseded_at,forgotten_at) VALUES
 (gen_random_uuid(),$1,'老王的分片方案。',now(),now()),
 (gen_random_uuid(),$1,'Blue   notebook.',now(),NULL),
 (gen_random_uuid(),$2,$3,now(),now())`, s.DotID, other.DotID, current)
	// A digest created later can still cite a retired fact without its source.
	digest(3, "Notebook about 老王的分片方案")
	digest(4, "The blue notebook is ready")
	episodes, err := (memory.Postgres{DB: db}).RecallEpisodes(ctx, s, true, "notebook")
	if err != nil || len(episodes) != 1 || episodes[0] != current {
		t.Fatalf("retired evidence in episodes: %q, %v", episodes, err)
	}
}

type memoryVectors struct{ onEmbed func([]string) }

func (v memoryVectors) Embed(_ context.Context, texts []string) ([][]float32, providers.Usage, error) {
	if v.onEmbed != nil {
		v.onEmbed(texts)
	}
	result := make([][]float32, len(texts))
	for i, text := range texts {
		result[i] = make([]float32, 1536)
		if strings.Contains(text, "Wang Ming (") {
			result[i][0] = 1
		} else {
			result[i][1] = 1
		}
	}
	return result, providers.Usage{}, nil
}

func TestMemoryWeaveForgetFenceAndTakeover(t *testing.T) {
	ctx := t.Context()
	db, repo := memoryTestPostgres(t)
	s, evidence := weaveSession(t, db, repo, api.Scope{TenantID: "weave", UserID: "forget"})
	lease := evidence("Comet reports to Rhea", "")
	id := sid()
	fact := harness.Memory{ID: id, Owner: s.Owner, DotID: s.DotID, Scope: harness.AgentScoped, AgentID: s.AgentID,
		Fact: "Rhea manages the Comet team", SourceSessionID: s.ID, SourceStart: 1, SourceEnd: 1}
	if err := repo.Put(ctx, fact); err != nil {
		t.Fatal(err)
	}
	rebound := fact
	rebound.SourceSessionID, rebound.SourceStart, rebound.SourceEnd = "", 0, 0
	if err := repo.Put(ctx, rebound); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("detached evidence during retry: %v", err)
	}
	m := &model{output: `{"operations":[{"type":"ADD_FACT","content":"Rhea leads Comet"}],"episodic_digest":"Rhea's team"}`}
	embeds := 0
	w := memory.Weaver{Store: memory.Postgres{DB: db}, Chat: m, Embedding: memoryVectors{onEmbed: func([]string) {
		embeds++
		if embeds == 2 {
			// The proposal is durable, but not yet applied.
			if _, err := db.ExecContext(ctx, `UPDATE memories SET superseded_at=now(),forgotten_at=now() WHERE id=$1`, id); err != nil {
				t.Fatal(err)
			}
		}
	}}}
	if err := w.Run(ctx, s, lease, true, 1, 1); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("stale proposal: %v", err)
	}
	lease.Epoch++
	if _, err := db.ExecContext(ctx, `UPDATE agent_runs SET lease_epoch=$2 WHERE id=$1`, lease.RunID, lease.Epoch); err != nil {
		t.Fatal(err)
	}
	if err := w.Run(ctx, s, lease, true, 1, 1); err != nil {
		t.Fatal(err)
	}
	var clean bool
	err := db.QueryRowContext(ctx, `SELECT last_weaved_seq_no=1
 AND NOT EXISTS(SELECT FROM memories WHERE dot_id=$1 AND forgotten_at IS NULL)
 AND NOT EXISTS(SELECT FROM episodic_digests WHERE session_id=$2)
 AND NOT EXISTS(SELECT FROM memory_weave_plans WHERE run_id=$3 AND plan::text LIKE '%Rhea%')
 FROM sessions WHERE id=$2`, s.DotID, s.ID, lease.RunID).Scan(&clean)
	if err != nil || !clean || embeds != 2 || m.count != 1 {
		t.Fatalf("stale evidence reused: clean=%v embeds=%d model=%d err=%v", clean, embeds, m.count, err)
	}
}

func TestGraphEntityAliasSemanticSeedAndTimeRange(t *testing.T) {
	ctx := t.Context()
	db, repo := memoryTestPostgres(t)
	s, evidence := weaveSession(t, db, repo, api.Scope{TenantID: "entity", UserID: "reader"})
	lease := evidence("Wang Ming (老王) uses C++ rather than C or C#.", "")
	m := &model{output: `{"operations":[
 {"type":"UPSERT_ENTITY","canonical_name":"Wang Ming","entity_type":"person","aliases":["老王"]},
 {"type":"UPSERT_ENTITY","canonical_name":"C","entity_type":"language"},
 {"type":"UPSERT_ENTITY","canonical_name":"C#","entity_type":"language"},
 {"type":"UPSERT_ENTITY","canonical_name":"C++","entity_type":"language"},
 {"type":"ADD_EDGE","source_entity":"Wang Ming","target_entity":"C++","relation":"uses","content":"Prefers compiled code","valid_from":"2024-03-12T00:00:00+08:00","valid_to":"2024-03-13T00:00:00+08:00"}
 ]}`}
	w := memory.Weaver{Store: memory.Postgres{DB: db}, Chat: m, Embedding: memoryVectors{}}
	if err := w.Run(ctx, s, lease, false, 1, 1); err != nil {
		t.Fatal(err)
	}
	if present, err := w.Store.HasVectors(ctx, s, false, false); err != nil || !present {
		t.Fatalf("entity vector unavailable: %v", err)
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM memory_entity_vectors`).Scan(&count); err != nil || count != 4 {
		t.Fatalf("merged distinct entities: %d (%v)", count, err)
	}
	query := func(q memory.Query, want int) {
		t.Helper()
		rows, err := w.Store.HybridSearch(ctx, s, false, q)
		if err != nil || len(rows) != want || (want == 1 && rows[0].Fact != "Prefers compiled code") {
			t.Fatalf("%s: got %+v, %v, want %d", q.Text, rows, err, want)
		}
	}
	vector := make([]float32, 1536)
	vector[0] = 1
	query(memory.Query{Text: "老王用什么", IncludeSupersededHistory: true}, 1)
	query(memory.Query{Text: "interlocutor", Embedding: vector, IncludeSupersededHistory: true}, 1)
	query(memory.Query{Text: "C#", Embedding: vector, IncludeSupersededHistory: true}, 0)
	start := time.Date(2024, 3, 11, 16, 0, 0, 0, time.UTC)
	during := &harness.MemoryRange{From: start, Until: start.Add(24 * time.Hour), Axis: "valid"}
	q := memory.Query{Text: "老王", Range: during, IncludeSupersededHistory: true}
	query(q, 1)
	during.Axis = "recorded"
	query(q, 0)
	during.Axis = "valid"
	during.From, during.Until = during.Until, during.Until.Add(24*time.Hour)
	query(q, 0)
	during.From = during.Until
	if _, err := w.Store.HybridSearch(ctx, s, false, q); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("accepted empty interval: %v", err)
	}
}

func TestMemoryTimeRangeBeforeRanking(t *testing.T) {
	db, repo := memoryTestPostgres(t)
	ctx := t.Context()
	s, evidence := weaveSession(t, db, repo, api.Scope{TenantID: "time", UserID: "owner"})
	evidence("Preferred comet 2024", "")
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO memories(id,dot_id,scope,agent_id,content,valid_from,created_at,source_session_id,source_start_seq,source_end_seq)
 VALUES(gen_random_uuid(),$1,'AGENT_SCOPED',$2,'Preferred comet 2024','2024-01-01','2024-02-01',$3,1,1)`, s.DotID, s.AgentID, s.ID)
	exec(`INSERT INTO memories(id,dot_id,scope,agent_id,content)
 SELECT gen_random_uuid(),$1,'AGENT_SCOPED',$2,'Other comet '||n FROM generate_series(1,110) n`, s.DotID, s.AgentID)
	reader := memory.Postgres{DB: db}
	check := func(r harness.MemoryRange) {
		t.Helper()
		rows, err := reader.HybridSearch(ctx, s, false, memory.Query{Text: "comet", Range: &r, Limit: 1})
		if err != nil || len(rows) != 1 || rows[0].Fact != "Preferred comet 2024" {
			t.Fatalf("range %+v: got %+v (%v)", r, rows, err)
		}
	}
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	check(harness.MemoryRange{Axis: "valid", From: start, Until: start.Add(time.Hour)})
	start = start.AddDate(0, 1, 0)
	check(harness.MemoryRange{Axis: "recorded", From: start, Until: start.Add(time.Hour)})
	var authored time.Time
	if err := db.QueryRowContext(ctx, `SELECT created_at FROM session_events WHERE session_id=$1 AND seq_no=1`, s.ID).Scan(&authored); err != nil {
		t.Fatal(err)
	}
	check(harness.MemoryRange{Axis: "evidence", From: authored, Until: authored.Add(time.Second)})
}
