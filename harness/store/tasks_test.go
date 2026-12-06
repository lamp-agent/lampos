package store_test

import (
	"context"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

func exerciseTasks(t *testing.T, r store.Repository, owner api.Scope) {
	t.Helper()
	ctx := context.Background()
	d, primary, err := r.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	_, other, err := r.EnsureDot(ctx, api.Scope{TenantID: owner.TenantID + "-foreign", UserID: owner.UserID})
	if err != nil {
		t.Fatal(err)
	}
	// Use UUIDs with a known lexical order and a run-specific prefix.
	prefix := primary.ID[:24]
	ids := []string{prefix + "000000000001", prefix + "000000000002", prefix + "000000000003"}
	for _, idx := range []int{2, 0, 1} {
		s, err := harness.Manual(d, ids[idx], harness.Task)
		if err != nil {
			t.Fatal(err)
		}
		s.Title = "initial"
		if err = r.CreateTask(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	if err = r.RenameTask(ctx, owner, primary.ID, "wrong"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	if err = r.ArchiveTask(ctx, owner, primary.ID); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	if err = r.RenameTask(ctx, other.Owner, ids[1], "wrong"); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
	if err = r.RenameTask(ctx, owner, ids[1], " "); !errors.Is(err, api.ErrInvalid) {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err = r.RenameTask(ctx, owner, ids[1], "new title"); err != nil {
			t.Fatal(err)
		}
	}
	got, err := r.ListTasks(ctx, owner, "", 1)
	if err != nil || len(got) != 1 || got[0].ID != ids[0] || got[0].Title != "initial" {
		t.Fatal(got, err)
	}
	if err = r.ArchiveTask(ctx, owner, ids[0]); err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{primary.ID, ids[1]} {
		if _, err = r.GetArchivedTask(ctx, owner, target); !errors.Is(err, store.ErrNotFound) {
			t.Fatal("active session visible for purge", err)
		}
	}
	if _, err = r.GetArchivedTask(ctx, other.Owner, ids[0]); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("foreign archive visible for purge", err)
	}
	for range 2 {
		archived, err := r.GetArchivedTask(ctx, owner, ids[0])
		if err != nil || archived.ID != ids[0] || archived.Owner != owner || archived.Kind != harness.Task || archived.AgentID != api.DefaultAgentID || archived.AgentVersion != 1 {
			t.Fatalf("invalid archived task identity: %+v, %v", archived, err)
		}
	}
	if err = r.RenameTask(ctx, owner, ids[0], "archived"); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
	got, err = r.ListTasks(ctx, owner, ids[0], 5)
	if err != nil || len(got) != 2 || got[0].ID != ids[1] || got[0].Title != "new title" || got[1].ID != ids[2] {
		t.Fatal(got, err)
	}
	got, err = r.ListTasks(ctx, other.Owner, "", 5)
	if err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
}

func TestTaskManagement(t *testing.T) {
	cached, err := store.NewCached(store.NewMemory(), newCache(), store.CacheOptions{})
	if err != nil {
		t.Fatal(err)
	}
	exerciseTasks(t, cached, api.Scope{TenantID: "fixture", UserID: "alice"})
}
