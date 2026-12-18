package memory_test

import (
	"context"
	"slices"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
)

type recallProbe struct {
	query      string
	docs       []string
	duringCall func()
}

func (p *recallProbe) Rerank(_ context.Context, query string, docs []string) ([]float64, error) {
	p.query, p.docs = query, docs
	if p.duringCall != nil {
		p.duringCall()
	}
	scores := make([]float64, len(docs))
	for i, text := range docs {
		if text == "请联系老王确认" {
			scores[i] = 1
		}
	}
	return scores, nil
}

func TestPostgresRerankScopedCJKRecall(t *testing.T) {
	db, repo := memoryTestPostgres(t)
	ctx := t.Context()
	s, _ := weaveSession(t, db, repo, api.Scope{TenantID: "rerank", UserID: "owner"})
	other, _ := weaveSession(t, db, repo, api.Scope{TenantID: "foreign", UserID: "owner"})
	save := func(ss harness.Session, text string) string {
		f := harness.Memory{ID: sid(), Fact: text, Owner: ss.Owner, DotID: ss.DotID, Scope: harness.AgentScoped, AgentID: ss.AgentID}
		if err := repo.Put(ctx, f); err != nil {
			t.Fatal(err)
		}
		return f.ID
	}
	want := save(s, "请联系老王确认")
	save(s, "需要更新PG分片方案")
	old := save(s, "老王的旧记录")
	save(other, "老王的私密记录")
	// Cover a direct save created before CJK spans were indexed.
	if _, err := db.ExecContext(ctx, "UPDATE memories SET normalized_search='' WHERE id=$1", want); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE memories SET superseded_at=clock_timestamp() WHERE id=$1", old); err != nil {
		t.Fatal(err)
	}
	reader := memory.Postgres{DB: db}
	const text = "上周二和老王讨论的PG分片方案"
	ranks, err := reader.PrefetchLexical(ctx, s, false, text)
	if err != nil || len(ranks) != 2 || !slices.Contains(ranks, want) {
		t.Fatalf("prefetch %v (%v)", ranks, err)
	}
	for _, ids := range [][]string{nil, ranks} {
		probe := &recallProbe{}
		got, err := reader.HybridSearch(ctx, s, false, memory.Query{Text: text, Limit: 1, LexicalIDs: ids, Reranker: probe})
		if err != nil || len(got) != 1 || got[0].ID != want {
			t.Fatalf("recall %v (%v)", got, err)
		}
		if probe.query != text || !slices.Equal(probe.docs, []string{"需要更新PG分片方案", "请联系老王确认"}) {
			t.Fatalf("unexpected model input %q %q", probe.query, probe.docs)
		}
	}
	// The owner can forget an item while the cross-encoder is running.
	db.SetMaxOpenConns(1)
	probe := &recallProbe{duringCall: func() {
		if _, err := db.ExecContext(ctx, "UPDATE memories SET superseded_at=clock_timestamp(), forgotten_at=clock_timestamp() WHERE id=$1", want); err != nil {
			t.Fatal(err)
		}
	}}
	got, err := reader.HybridSearch(ctx, s, false, memory.Query{Text: text, Reranker: probe})
	if err != nil || len(got) != 1 || got[0].Fact != "需要更新PG分片方案" {
		t.Fatalf("stale recall after deletion %v (%v)", got, err)
	}
}
