package storetest

import (
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type mutationRepository interface {
	contracts.Repository
	contracts.LineageStore
}

// ExerciseBoundedMutationExpiry advances persisted deadlines without relying on
// either the test runner's wall clock or a database server's clock.
func ExerciseBoundedMutationExpiry(t *testing.T, a mutationRepository, b contracts.MutationStore, expire func(api.Scope, string, [32]byte)) {
	t.Helper()
	ctx := t.Context()
	o := api.Scope{TenantID: contracts.NewID(), UserID: "owner"}
	_, s, err := a.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := a.ForkSession(ctx, o, s.ID, contracts.NewID(), 0)
	if err != nil {
		t.Fatal(err)
	}
	key := api.ToolIdempotencyKey(contracts.NewID(), 1, "command")
	read := func(usable bool) uint64 {
		t.Helper()
		gen, ok, err := b.MutationGeneration(ctx, o, sibling.ID)
		if err != nil || ok != usable {
			t.Fatalf("generation %d usable=%v, expected %v: %v", gen, ok, usable, err)
		}
		return gen
	}
	epoch := read(true)
	changed := func(action string) {
		t.Helper()
		next := read(true)
		if next <= epoch {
			t.Fatalf("%s was invisible to a sibling", action)
		}
		epoch = next
	}
	expireDesktop := func(key string) {
		t.Helper()
		digest, err := contracts.JobMutationHash(s.ID, key)
		if err != nil {
			t.Fatal(err)
		}
		expire(o, s.ID, digest)
	}
	// A disconnected desktop can lose its closing callback. Only a hard
	// deadline can release that marker without a terminal receipt.
	const desktop = "bounded-desktop"
	if err := a.BeginBoundedMutation(ctx, o, s.ID, desktop, time.Now().Add(-time.Minute)); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("accepted an already expired desktop", err)
	}
	if err := a.BeginBoundedMutation(ctx, o, s.ID, desktop, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	read(false)
	expireDesktop(desktop)
	changed("abandoned desktop")
	if err := b.BeginJobMutation(ctx, o, s.ID, key); err != nil {
		t.Fatal(err)
	}
	if err := a.BeginBoundedMutation(ctx, o, s.ID, key, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	expireDesktop(key)
	read(false)
	if err := a.FinishJobMutation(ctx, o, s.ID, key); err != nil {
		t.Fatal(err)
	}
	changed("unbounded job completion")
}
