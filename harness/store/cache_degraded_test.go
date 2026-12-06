package store_test

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/redis/go-redis/v9"
)

type restartingWindowCache struct {
	*fakeCache
	down      atomic.Bool
	unbounded atomic.Bool
}

type rejectedWindowCache struct {
	*fakeCache
	err   error
	reads int
}

func (c *rejectedWindowCache) Load(context.Context, string, uint64, time.Duration) (harness.Window, bool, error) {
	c.reads++
	return harness.Window{}, false, c.err
}

func TestCacheAdmissionRefusalDoesNotReadThrough(t *testing.T) {
	for _, err := range []error{fault.Limit(time.Minute, api.ErrQuotaExceeded), api.ErrForbidden, api.ErrInvalid, errors.New("invalid cache configuration")} {
		mem := store.NewMemory()
		s := session(t, mem)
		cold := &cold{Repository: mem}
		cache := &rejectedWindowCache{fakeCache: newCache(), err: err}
		repo, e := store.NewCached(cold, cache, store.CacheOptions{})
		if e != nil {
			t.Fatal(e)
		}
		_, e = repo.Recall(t.Context(), s.Owner, s.ID)
		if !errors.Is(e, err) || cache.reads != 1 || cold.calls.Load() != 0 {
			t.Fatalf("err=%v reads=%d snapshots=%d", e, cache.reads, cold.calls.Load())
		}
	}
}

func (c *restartingWindowCache) Load(ctx context.Context, key string, head uint64, ttl time.Duration) (harness.Window, bool, error) {
	if c.down.Load() {
		if _, ok := ctx.Deadline(); !ok {
			c.unbounded.Store(true)
		}
		return harness.Window{}, false, fault.New(fault.TransientUpstream, errors.New("disconnected"))
	}
	return c.fakeCache.Load(ctx, key, head, ttl)
}

func TestFallbackLimitsOnlyDegradedSnapshotsAndRecovers(t *testing.T) {
	ctx := t.Context()
	mem := store.NewMemory()
	s := session(t, mem)
	appendMsg(t, mem, s, "saved", "committed", api.User, 0)
	cold := &cold{Repository: mem}
	cache := &restartingWindowCache{fakeCache: newCache()}
	cache.down.Store(true)
	hot, err := store.NewCached(cold, cache, store.CacheOptions{FallbackPerSecond: 1, FallbackConcurrency: 1})
	if err != nil {
		t.Fatal(err)
	}
	foreign := api.Scope{TenantID: "foreign", UserID: s.Owner.UserID}
	if _, err := hot.Recall(ctx, foreign, s.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("foreign session reached fallback", err)
	}
	if w, err := hot.Recall(ctx, s.Owner, s.ID); err != nil || w.Head != 1 || w.Events[0].Text != "committed" {
		t.Fatal(w, err)
	}
	if _, err := hot.Recall(ctx, s.Owner, s.ID); !errors.Is(err, store.ErrFallbackLimited) || cold.calls.Load() != 1 {
		t.Fatal("snapshot rate limit not enforced", err, cold.calls.Load())
	}
	if cache.unbounded.Load() {
		t.Fatal("cache probe had no deadline")
	}
	cache.down.Store(false)
	for range 2 {
		if w, err := hot.Recall(ctx, s.Owner, s.ID); err != nil || w.Head != 1 {
			t.Fatal(w, err)
		}
	}
	if cold.calls.Load() != 2 || cache.stores != 1 {
		t.Fatal("healthy miss and subsequent hit", cold.calls.Load(), cache.stores)
	}
}

func TestErasureFenceRejectsInflightWindowAndRankFills(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("set LAMP_TEST_VALKEY_ADDR for erasure fencing")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	ctx := t.Context()
	owner := api.Scope{TenantID: t.Name(), UserID: time.Now().UTC().Format(time.RFC3339Nano)}
	mem := store.NewMemory()
	_, s, err := mem.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	event := appendMsg(t, mem, s, "one", "private", api.User, 0)
	cold := &cold{Repository: mem, entered: make(chan struct{}), release: make(chan struct{})}
	cache := store.NewRedisCache(client)
	hot, err := store.NewCached(cold, cache, store.CacheOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fence, key := ownerkeys.ErasureFence(owner), ownerkeys.Window(owner, s.ID)
	ranks := ownerkeys.MemoryRecall(owner, "rank")
	claim := store.Run{ID: "run", Owner: owner, SessionID: s.ID, LeaseEpoch: 1}
	hint := ownerkeys.Heartbeat(owner, s.ID, claim.ID, claim.LeaseEpoch)
	defer client.Del(ctx, key, fence, ranks, hint)
	result := make(chan error, 1)
	go func() {
		_, err := hot.Recall(ctx, owner, s.ID)
		result <- err
	}()
	select {
	case <-cold.entered:
	case <-time.After(5 * time.Second):
		close(cold.release)
		t.Fatal("snapshot did not start")
	}
	err = client.Set(ctx, fence, "1", time.Minute).Err()
	close(cold.release)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if _, err := cache.AppendRaw(ctx, key, event, time.Minute); err != nil {
		t.Fatal(err)
	}
	cache.StoreMemoryRanks(ctx, ranks, []byte("rank"), time.Second)
	if err := cache.Heartbeat(ctx, claim, time.Second); err != nil {
		t.Fatal(err)
	}
	if n, err := client.Exists(ctx, key, ranks, hint).Result(); err != nil || n != 0 {
		t.Fatal("erased owner was repopulated", n, err)
	}
}

func TestValkeyAdvisoryHeartbeatHasOwnerEpochAndExpiry(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("set LAMP_TEST_VALKEY_ADDR for heartbeat TTL assertions")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	ctx := t.Context()
	claim := store.Run{ID: "run", Owner: api.Scope{TenantID: "tenant", UserID: t.Name()}, SessionID: "session", LeaseEpoch: 7}
	key := ownerkeys.Heartbeat(claim.Owner, claim.SessionID, claim.ID, claim.LeaseEpoch)
	defer client.Del(ctx, key)
	cache := store.NewRedisCache(client)
	if err := cache.Heartbeat(ctx, claim, time.Second); err != nil {
		t.Fatal(err)
	}
	if ttl := client.PTTL(ctx, key).Val(); ttl <= 0 || ttl > time.Second {
		t.Fatal("missing heartbeat expiry", ttl)
	}
	next := ownerkeys.Heartbeat(claim.Owner, claim.SessionID, claim.ID, claim.LeaseEpoch+1)
	claim.Owner.TenantID = "another"
	foreign := ownerkeys.Heartbeat(claim.Owner, claim.SessionID, claim.ID, claim.LeaseEpoch)
	if n, err := client.Exists(ctx, next, foreign).Result(); err != nil || n != 0 {
		t.Fatal("heartbeat crossed epoch or tenant", n, err)
	}
}
