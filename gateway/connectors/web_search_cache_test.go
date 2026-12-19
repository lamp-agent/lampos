package connectors

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/gateway/speculative"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/search"
	"github.com/redis/go-redis/v9"
)

func TestWebSearchSharedLookupSurvivesOneCancellation(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var count atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if count.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"results":[]}`)
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	stop := sync.OnceFunc(func() { close(release) })
	defer stop()
	web, err := NewWebTools(WebToolsConfig{Providers: []search.Endpoint{{Protocol: "searxng", URL: srv.URL}}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	call := providers.ToolCall{Name: "web_search", Arguments: `{"query":"shared"}`}
	first, cancel := context.WithCancel(t.Context())
	defer cancel()
	one, two := make(chan error, 1), make(chan error, 1)
	go func() { _, err := web.Invoke(first, webTestOwner, call); one <- err }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("provider did not start")
	}
	go func() { _, err := web.Invoke(t.Context(), webTestOwner, call); two <- err }()
	until := time.Now().Add(2 * time.Second)
	for {
		web.resultCache.mu.Lock()
		var waiters int
		for _, f := range web.resultCache.flights {
			waiters += f.waiters
		}
		web.resultCache.mu.Unlock()
		if waiters == 2 {
			break
		}
		if time.Now().After(until) {
			t.Fatal("second caller did not join")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-one; !errors.Is(err, context.Canceled) {
		t.Fatalf("first lookup = %v", err)
	}
	stop()
	if err := <-two; err != nil || count.Load() != 1 {
		t.Fatalf("second lookup = %v; observed %d calls", err, count.Load())
	}
}

func TestWebSearchValkeyAcrossReplicas(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		addr = os.Getenv("LAMP_TEST_REDIS_ADDR")
	}
	if addr == "" {
		t.Skip("set LAMP_TEST_VALKEY_ADDR to exercise shared search cache")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	otherClient := redis.NewClient(&redis.Options{Addr: addr})
	defer otherClient.Close()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		num := calls.Add(1)
		if num == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"results":[{"title":"cache test","url":"https://example.org/cache"}]}`)
	}))
	defer srv.Close()
	cfg := WebToolsConfig{Providers: []search.Endpoint{{Protocol: "searxng", URL: srv.URL}}}
	a, err := NewWebTools(cfg, client, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewWebTools(cfg, otherClient, nil)
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: contracts.NewID(), UserID: contracts.NewID()}
	keyFor := func(o api.Scope, q search.Request) string {
		t.Helper()
		q, err := q.Normalize()
		if err != nil {
			t.Fatal(err)
		}
		return ownerkeys.WebSearch(o, searchHash([]any{a.resultCache.namespace, q}))
	}
	ctx := t.Context()
	call := providers.ToolCall{Name: "web_search", Arguments: `{"query":"cache scope"}`}
	if _, err := a.Invoke(ctx, owner, call); err == nil {
		t.Fatal("provider failure lost")
	}
	for _, w := range []*WebTools{a, b, a} {
		raw, err := w.Invoke(ctx, owner, call)
		if err != nil || !strings.Contains(string(raw), "https://example.org/cache") {
			t.Fatalf("result=%s err=%v", raw, err)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("cross-replica lookup called provider %d times", calls.Load())
	}
	query := search.Request{Query: "cache scope"}
	standard := keyFor(owner, query)
	other := api.Scope{TenantID: contracts.NewID(), UserID: owner.UserID}
	if _, err := b.Invoke(ctx, other, call); err != nil || calls.Load() != 3 {
		t.Fatalf("other tenant: %v calls=%d", err, calls.Load())
	}
	call.Arguments = `{"query":"cache scope","topic":"news"}`
	if _, err := b.Invoke(ctx, owner, call); err != nil || calls.Load() != 4 {
		t.Fatalf("news filter: %v calls=%d", err, calls.Load())
	}
	query.Topic = "news"
	news := keyFor(owner, query)
	defer client.Del(context.Background(), standard, news, keyFor(other, search.Request{Query: "cache scope"}))
	for key, want := range map[string]time.Duration{standard: 10 * time.Minute, news: 2 * time.Minute} {
		got, err := client.PTTL(ctx, key).Result()
		if err != nil || got <= want-15*time.Second || got > want {
			t.Fatalf("TTL=%s want near %s: %v", got, want, err)
		}
	}
	fence := ownerkeys.ErasureFence(owner)
	defer client.Del(ctx, fence)
	if err := client.Set(ctx, fence, "1", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.Del(ctx, standard).Err(); err != nil {
		t.Fatal(err)
	}
	a.resultCache.put(ctx, standard, `{"results":[]}`, time.Minute)
	if _, ok := a.resultCache.get(ctx, standard); ok {
		t.Fatal("late search response repopulated an erased cache")
	}
	if speculative.CacheOwnerValue(ctx, client, ownerkeys.Prewarm(owner), "1", time.Second, true) {
		t.Fatal("late prewarm escaped erasure fence")
	}
}
