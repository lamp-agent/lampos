package store_test

import (
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/redis/go-redis/v9"
)

func TestDrillValkeyScopeAndTTL(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("set LAMP_TEST_VALKEY_ADDR")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	cache := store.NewRedisCache(client)
	owner := api.Scope{TenantID: fmt.Sprintf("drill_valkey_%d", time.Now().UnixNano()), UserID: "drill_user"}
	live := api.Scope{TenantID: "consumer", UserID: fmt.Sprintf("test-valkey-%d", time.Now().UnixNano())}
	comp, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := traffic.WithContext(t.Context(), comp)
	if err != nil {
		t.Fatal(err)
	}
	s, l := ownerkeys.Window(owner, "session"), ownerkeys.Window(live, "session")
	defer client.Del(t.Context(), s, l)
	if err := cache.Store(t.Context(), l, harness.Window{Head: 4}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := cache.Store(ctx, s, harness.Window{Head: 1}, 150*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if ttl, err := client.PTTL(ctx, s).Result(); err != nil || ttl <= 0 || ttl > 150*time.Millisecond {
		t.Fatal(ttl, err)
	}
	if _, hit, err := cache.Load(ctx, s, 1, 0); err != nil || !hit {
		t.Fatal(hit, err)
	}
	if _, _, err := cache.Load(ctx, l, 4, 0); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("foreign read", err)
	}
	if err := cache.Store(ctx, l, harness.Window{Head: 8}, time.Minute); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("foreign write", err)
	}
	for until := time.Now().Add(3 * time.Second); ; {
		n, err := client.Exists(ctx, s).Result()
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		if time.Now().After(until) {
			t.Fatal("shadow cache did not expire")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, hit, err := cache.Load(t.Context(), l, 4, 0); err != nil || !hit {
		t.Fatal("live control changed", hit, err)
	}
}
