package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/redis/go-redis/v9"
)

func TestTenantRateLimitConcurrencyExpiryAndResponse(t *testing.T) {
	l, err := newTenantLimiter(RateLimitConfig{Requests: 3, Window: 1250 * time.Millisecond}, nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1, 0)
	l.now = func() time.Time {
		return now
	}
	var wg sync.WaitGroup
	var admitted atomic.Int32
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, _, err := l.admit(context.Background(), "t")
			if err != nil {
				t.Error(err)
			}
			if ok {
				admitted.Add(1)
			}
		}()
	}
	wg.Wait()
	if admitted.Load() != 3 {
		t.Fatal(admitted.Load())
	}
	s := service{roles: Roles{Gateway: true}, limits: l}
	rec := httptest.NewRecorder()
	if s.admit(rec, httptest.NewRequest("GET", "/", nil), api.Scope{TenantID: "t", UserID: "another"}) || rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "2" {
		t.Fatal("shared tenant limit", rec.Code, rec.Header())
	}
	ok, _, err := l.admit(context.Background(), "other")
	if !ok || err != nil {
		t.Fatal(ok, err)
	}
	now = now.Add(1250 * time.Millisecond)
	ok, _, err = l.admit(context.Background(), "t")
	if !ok || err != nil {
		t.Fatal(ok, err)
	}
}

func TestSharedTenantRateLimitAcrossTwoGateways(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		addr = os.Getenv("LAMP_TEST_REDIS_ADDR")
	}
	if addr == "" {
		t.Skip("set LAMP_TEST_VALKEY_ADDR to use Valkey or Redis")
	}
	a := redis.NewClient(&redis.Options{Addr: addr})
	defer a.Close()
	b := redis.NewClient(&redis.Options{Addr: addr})
	defer b.Close()
	cfg := RateLimitConfig{Requests: 1, Window: time.Second}
	left, err := newTenantLimiter(cfg, a)
	if err != nil {
		t.Fatal(err)
	}
	right, err := newTenantLimiter(cfg, b)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	tenant := newUUID()
	ok, _, err := left.admit(ctx, tenant)
	if !ok || err != nil {
		t.Fatal(ok, err)
	}
	ok, ttl, err := right.admit(ctx, tenant)
	if ok || ttl <= 0 || err != nil {
		t.Fatal(ok, ttl, err)
	}
}
