package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
)

func TestShadowStorageDisruptionPreservesLiveReadCapacity(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(time.Now)
	if err != nil {
		t.Fatal(err)
	}
	signer := keys[identity.Gateway]
	gate, err := chaos.NewGate(true, signer)
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "drill_storage", UserID: "drill_user"}
	scope, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	if err != nil {
		t.Fatal(err)
	}
	token, err := signer.MintChaosToken(identity.ChaosGrant{Compartment: scope, FaultRules: []string{string(chaos.ValkeyDown), string(chaos.ArtifactLatency)}}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := gate.Admit(t.Context(), scope, token)
	if err != nil {
		t.Fatal(err)
	}
	db := store.NewMemory()
	live := session(t, db)
	_, shadow, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	cold := &cold{Repository: db}
	cache := &restartingWindowCache{fakeCache: newCache()}
	repo, err := store.NewCached(cold, cache, store.CacheOptions{FallbackPerSecond: 1, FallbackConcurrency: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.Recall(ctx, owner, shadow.ID); err != nil {
		t.Fatal(err)
	}
	if cold.calls.Load() != 1 || cache.stores != 0 {
		t.Fatalf("shadow did not take the bounded fallback: reads=%d cache writes=%d", cold.calls.Load(), cache.stores)
	}
	cache.down.Store(true)
	if _, err = repo.Recall(t.Context(), live.Owner, live.ID); err != nil {
		t.Fatalf("live fallback budget consumed by drill: %v", err)
	}
	if cold.calls.Load() != 2 {
		t.Fatalf("live fallback reads=%d", cold.calls.Load())
	}

	objects := artifacts.NewMemoryWithSessions(db)
	ref, err := objects.Put(ctx, owner, shadow.ID, "text/plain", []byte("scoped fixture"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = objects.Inspect(ctx, live.Owner, live.ID, ref.ID); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("foreign read was not rejected before fault evaluation: %v", err)
	}
	if _, err = objects.Read(ctx, owner, shadow.ID, artifacts.ReadRequest{URI: ref.URI}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected scoped timeout, got %v", err)
	}
	if _, err = objects.Read(ctx, owner, shadow.ID, artifacts.ReadRequest{URI: ref.URI}); err != nil {
		t.Fatal("read after one-shot timeout:", err)
	}
}
