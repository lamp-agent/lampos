package store_test

import (
	"context"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestEmptyPrimaryAndOwnershipAcrossTenants(t *testing.T) {
	ctx := context.Background()
	var memory store.Memory
	first := api.Scope{TenantID: "d0fb5e00-0b14-4200-8111-000000000001", UserID: "d0fb5e00-0b14-4200-8111-100000000001"}
	second := api.Scope{TenantID: "d0fb5e00-0b14-4200-8111-000000000002", UserID: first.UserID}
	d1, s1, err := memory.EnsureDot(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	d2, s2, err := memory.EnsureDot(ctx, second)
	if err != nil || d1.ID == d2.ID || s1.ID == s2.ID {
		t.Fatal(d1, d2, s1, s2, err)
	}

	cached, err := store.NewCached(&memory, newCache(), store.CacheOptions{})
	if err != nil {
		t.Fatal(err)
	}
	w, err := cached.Recall(ctx, first, s1.ID)
	if err != nil || w.Head != 0 || len(w.Events) != 0 || w.Summary != nil {
		t.Fatal(w, err)
	}
	for _, read := range []func() error{
		func() error {
			_, err := cached.Get(ctx, second, s1.ID)
			return err
		},
		func() error {
			_, err := cached.Recall(ctx, second, s1.ID)
			return err
		},
		func() error {
			_, err := cached.History(ctx, second, s1.ID, 0, 3)
			return err
		},
		func() error {
			return cached.CreateTask(ctx, harness.Session{ID: "task", Owner: second, DotID: d1.ID, Kind: harness.Task, AgentID: api.DefaultAgentID, AgentVersion: 1})
		},
	} {
		if err := read(); !errors.Is(err, store.ErrNotFound) {
			t.Fatal(err)
		}
	}
}

func TestTaskHistoryIsPrivateAndCacheCannotReopenArchivedSession(t *testing.T) {
	ctx := context.Background()
	r := store.NewMemory()
	s := session(t, r)
	raw := appendMsg(t, r, s, "origin", "please start", api.User, 0)
	s.LastSeq = raw.Seq
	child, err := harness.Spawn(s, raw, "task")
	if err != nil {
		t.Fatal(err)
	}
	if err = r.CreateTask(ctx, child); err != nil {
		t.Fatal(err)
	}
	cache, err := store.NewCached(r, newCache(), store.CacheOptions{})
	if err != nil {
		t.Fatal(err)
	}
	appendMsg(t, r, child, "child-turn", "private", api.User, 0)
	w, err := cache.Recall(ctx, s.Owner, child.ID)
	if err != nil || len(w.Events) != 1 || w.Events[0].ID != "child-turn" {
		t.Fatal(w, err)
	}
	if err = cache.ArchiveTask(ctx, s.Owner, child.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = cache.Recall(ctx, s.Owner, child.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
}
