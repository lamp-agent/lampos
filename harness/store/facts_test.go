package store_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

func exerciseFacts(t *testing.T, r store.Repository, owner api.Scope) {
	t.Helper()
	ctx := context.Background()
	d, session, err := r.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	other := api.Scope{TenantID: owner.TenantID + "-other", UserID: owner.UserID}
	foreign, otherSession, err := r.EnsureDot(ctx, other)
	if err != nil {
		t.Fatal(err)
	}
	generation := func(s harness.Session) uint64 {
		t.Helper()
		gen, e := r.MemoryGeneration(ctx, s)
		if e != nil {
			t.Fatal(e)
		}
		return gen
	}
	initial, beforeOther := generation(session), generation(otherSession)
	forged := session
	forged.Owner = other
	if _, err := r.MemoryGeneration(ctx, forged); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("read another tenant's memory generation", err)
	}
	f := harness.Memory{ID: d.ID, DotID: d.ID, Owner: owner, Fact: "literal %_! characters"}
	if err := r.Put(ctx, f); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("memory write without a scope", err)
	}
	f.Scope = harness.UserGlobal
	if _, err := r.SearchAgent(ctx, owner, d.ID, "", true, f.Fact); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("memory search without an agent", err)
	}
	for i := 0; i < 2; i++ {
		if err = r.Put(ctx, f); err != nil {
			t.Fatal(err)
		}
	}
	afterInsert := generation(session)
	if afterInsert <= initial || generation(otherSession) != beforeOther {
		t.Fatal("insert did not invalidate exactly the owner's memory")
	}
	for _, query := range []string{"%", "_", "!"} {
		a, err := r.SearchAgent(ctx, owner, d.ID, api.DefaultAgentID, true, query)
		if err != nil || len(a) != 1 || a[0] != f {
			t.Fatal(a, err)
		}
	}
	f.Fact = "replacement"
	if err = r.Put(ctx, f); err != nil {
		t.Fatal(err)
	}
	if generation(session) <= afterInsert {
		t.Fatal("fact update did not invalidate memory")
	}
	a, err := r.SearchAgent(ctx, owner, d.ID, api.DefaultAgentID, true, "%")
	if err != nil || len(a) != 0 {
		t.Fatal(a, err)
	}
	e := f
	e.DotID = foreign.ID
	e.Owner = other
	if err = r.Put(ctx, e); !errors.Is(err, api.ErrConflict) {
		t.Fatal("foreign UUID collision", err)
	}
	e.DotID = d.ID
	if err = r.Put(ctx, e); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("foreign dot write", err)
	}
	if _, err = r.SearchAgent(ctx, other, d.ID, api.DefaultAgentID, true, ""); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("foreign dot search", err)
	}
	a, err = r.SearchAgent(ctx, owner, d.ID, api.DefaultAgentID, true, "replacement")
	if err != nil || len(a) != 1 || a[0] != f {
		t.Fatal(a, err)
	}
	scoped := harness.Memory{ID: foreign.ID, Owner: owner, DotID: d.ID, Fact: "scoped replacement", Scope: harness.AgentScoped, AgentID: api.DefaultAgentID}
	if err := r.Put(ctx, scoped); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		agent  string
		global bool
		want   int
	}{
		{api.DefaultAgentID, true, 2}, {api.DefaultAgentID, false, 1}, {"other-agent", true, 1}, {"other-agent", false, 0},
	} {
		rows, err := r.SearchAgent(ctx, owner, d.ID, tc.agent, tc.global, "replacement")
		if err != nil || len(rows) != tc.want {
			t.Fatal(tc, rows, err)
		}
		for _, row := range rows {
			if row.Scope == harness.AgentScoped && row.AgentID != tc.agent || row.Scope == harness.UserGlobal && !tc.global {
				t.Fatal(tc, row)
			}
		}
	}
	scoped.Scope, scoped.AgentID = harness.UserGlobal, ""
	if err := r.Put(ctx, scoped); !errors.Is(err, api.ErrConflict) {
		t.Fatal("memory ownership changed", err)
	}
	if _, err := r.SearchAgent(ctx, other, d.ID, api.DefaultAgentID, true, "replacement"); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("foreign memory search", err)
	}
}

func TestMemoryFactOwnershipAndSearchLimit(t *testing.T) {
	r, err := store.NewCached(store.NewMemory(), newCache(), store.CacheOptions{})
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "fixture", UserID: "a"}
	exerciseFacts(t, r, owner)
	ctx := context.Background()
	d, _, err := r.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < store.MemorySearchLimit+1; i++ {
		id := fmt.Sprintf("00000000-0000-4000-8000-%012x", i)
		if err = r.Put(ctx, harness.Memory{ID: id, DotID: d.ID, Owner: owner, Scope: harness.UserGlobal, Fact: "limit fixture"}); err != nil {
			t.Fatal(err)
		}
	}
	got, err := r.SearchAgent(ctx, owner, d.ID, api.DefaultAgentID, true, "limit fixture")
	if err != nil || len(got) != store.MemorySearchLimit || got[0].ID != "00000000-0000-4000-8000-000000000000" {
		t.Fatal(len(got), err)
	}
}

func TestMemoryStudioRetiredFactsCannotBeRecalledOrReinserted(t *testing.T) {
	ctx := t.Context()
	repo := store.NewMemory()
	owner := api.Scope{TenantID: "studio", UserID: "owner"}
	dot, session, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	fact := harness.Memory{Owner: owner, DotID: dot.ID, Scope: harness.UserGlobal, Fact: "use a printed checklist"}
	fact.ValidFrom = now.Add(-time.Second)
	earlier, err := repo.PutFactStudio(ctx, fact, 4)
	if err != nil {
		t.Fatal(err)
	}
	fact.ValidFrom = now
	latest, err := repo.PutFactStudio(ctx, fact, 5)
	if err != nil {
		t.Fatal(err)
	}
	legacy := fact
	legacy.ID = "00000000-0000-4000-8000-000000000000"
	legacy.SupersededAt = &now
	if err := repo.Put(ctx, legacy); err != nil {
		t.Fatal(err)
	}
	assertRecall := func(ids ...string) {
		t.Helper()
		facts, err := repo.SearchAgent(ctx, owner, dot.ID, api.DefaultAgentID, true, fact.Fact)
		if err != nil || len(facts) != len(ids) {
			t.Fatalf("recall returned %d facts, want %d: %v", len(facts), len(ids), err)
		}
		for i, id := range ids {
			if facts[i].ID != id {
				t.Fatalf("recall returned %s, want %s", facts[i].ID, id)
			}
		}
	}
	before, err := repo.MemoryGeneration(ctx, session)
	if err != nil {
		t.Fatal(err)
	}
	if count, err := repo.ConsolidateStudio(ctx, owner); count != 1 || err != nil {
		t.Fatalf("consolidated %d facts, want 1: %v", count, err)
	}
	if after, err := repo.MemoryGeneration(ctx, session); after <= before || err != nil {
		t.Fatalf("memory generation after consolidation is %d, was %d: %v", after, before, err)
	}
	assertRecall(latest.ID)
	if err := repo.DeleteFact(ctx, owner, latest.ID); err != nil {
		t.Fatal(err)
	}
	for _, row := range []store.StudioMemoryRecord{earlier, latest} {
		if err := repo.Put(ctx, row.Memory); !errors.Is(err, api.ErrConflict) {
			t.Fatalf("rewrote retired fact %s: %v", row.ID, err)
		}
	}
	assertRecall()
}

func TestAgentMemorySQLScopes(t *testing.T) {
	env := "LAMP_TEST_POSTGRES_DSN"
	if os.Getenv(env) == "" {
		t.Skip("requires " + env)
	}
	db, err := sql.Open("postgres", os.Getenv(env))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	facts := store.NewPostgres(db)
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		t.Fatal(err)
	}
	exerciseFacts(t, facts, api.Scope{TenantID: "agent-memory-sql", UserID: fmt.Sprintf("%x", id)})
}
