package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	prefetch "github.com/lamp-agent/lampos/harness/speculative"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/search"
)

func prefetchRequest(call providers.ToolCall) prefetch.Request {
	return prefetch.Request{Owner: webTestOwner, AgentID: "agent", SessionID: "session", RunID: "run", Step: 1,
		Name: call.Name, Arguments: call.Arguments, Effect: api.ReadOnly, Profile: "fixture", Snapshot: "revision",
		Generation: func(context.Context) (uint64, bool, error) { return 1, true, nil }}
}

func TestSearchPressureSurvivesSuccessfulFallback(t *testing.T) {
	var attempts atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		if r.URL.Path == "/limited" {
			switch r.URL.Query().Get("q") {
			case "hint", "throttled":
				w.Header().Set("Retry-After", "7")
				w.WriteHeader(http.StatusTooManyRequests)
			default:
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"results":[]}`)
	}))
	defer upstream.Close()
	cfg := WebToolsConfig{Providers: []search.Endpoint{
		{Protocol: "searxng", URL: upstream.URL + "/limited"},
		{Protocol: "searxng", URL: upstream.URL},
	}}
	web, err := NewWebTools(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	spec := prefetch.New(web.budget.Allow)
	call := providers.ToolCall{Name: "web_search", Arguments: `{"query":"hint"}`}
	hint := prefetchRequest(call)
	if spec.Prefetch(ctx, hint, func(child context.Context) (json.RawMessage, error) {
		return web.Invoke(child, webTestOwner, call)
	}) == nil {
		t.Fatal("eligible search was rejected")
	}
	if _, ok := spec.Join(ctx, hint); ok || attempts.Load() != 1 || web.budget.Allow() {
		t.Fatal("rate-limited speculative search should not fall back")
	}
	committed, err := NewWebTools(cfg, nil, nil)
	if err != nil || !committed.budget.Allow() {
		t.Fatalf("independent runtime was already rate limited: %v", err)
	}
	_, err = committed.Invoke(ctx, webTestOwner, providers.ToolCall{Name: "web_search", Arguments: `{"query":"throttled"}`})
	var capacity *fault.Fault
	if !errors.As(err, &capacity) || capacity.Category() != fault.CapacityExhausted ||
		capacity.Envelope("").RetryAfterSeconds != 7 || attempts.Load() != 2 || committed.budget.Allow() {
		t.Fatalf("committed rate limit did not stop at the first provider or shed speculation: %v (attempts %d)", err, attempts.Load())
	}
	for _, arg := range []string{`{"query":"first"}`, `{"query":"next"}`} {
		_, err := committed.Invoke(t.Context(), webTestOwner, providers.ToolCall{Name: "web_search", Arguments: arg})
		if err != nil || committed.budget.Allow() {
			t.Fatalf("committed search must still work while speculation is shed: %v", err)
		}
	}
	if attempts.Load() != 6 {
		t.Fatalf("wrong number of provider attempts: %d", attempts.Load())
	}
}

func TestWebPrefetchIsolationAndReservedCapacity(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"results":[{"url":"https://docs.example.org/item","title":"version %d"}]}`, calls.Add(1))
	}))
	defer upstream.Close()
	web, err := NewWebTools(WebToolsConfig{Providers: []search.Endpoint{{Protocol: "searxng", URL: upstream.URL}}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	call := providers.ToolCall{Name: "web_search", Arguments: `{"query":"example"}`}
	r := prefetchRequest(call)
	executor := prefetch.New(web.budget.Allow)
	read := func(child context.Context) (json.RawMessage, error) {
		return web.Invoke(child, webTestOwner, call)
	}
	if executor.Prefetch(ctx, r, read) == nil {
		t.Fatal("refused eligible read")
	}
	first, ok := executor.Join(ctx, r)
	if !ok || calls.Load() != 1 {
		t.Fatal("expected one speculative request")
	}
	for range cap(web.prefetchSlots) {
		web.prefetchSlots <- struct{}{}
	}
	r.Step++
	if executor.Prefetch(ctx, r, read) == nil {
		t.Fatal("expected to exercise the saturated upstream")
	}
	if _, ok := executor.Join(ctx, r); ok || calls.Load() != 1 {
		t.Fatal("saturated prefetch slots must shed without a request")
	}
	next, err := read(ctx)
	if err != nil || string(next) == string(first) || calls.Load() != 2 {
		t.Fatalf("prefetch occupied a formal slot or polluted the ordinary search cache: %v", err)
	}
}

func TestPrefetchRedirectRequiresGrantEvenOnCleanTurn(t *testing.T) {
	state, err := ifc.NewState()
	if err != nil {
		t.Fatal(err)
	}
	state.Seed(nil, []string{"docs.example.org"})
	ctx, err := ifc.WithTracker(t.Context(), state, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := prefetchRequest(providers.ToolCall{Name: "web_fetch", Arguments: `{"url":"https://docs.example.org/"}`})
	spec := prefetch.New(nil)
	if spec.Prefetch(ctx, r, func(child context.Context) (json.RawMessage, error) {
		for _, tc := range []struct {
			url  string
			want error
		}{{"https://docs.example.org/page", nil}, {"https://media.example.org/page", api.ErrForbidden}} {
			req, err := http.NewRequestWithContext(child, http.MethodGet, tc.url, nil)
			if err != nil || !errors.Is(CheckWebRedirect(req, nil), tc.want) {
				return nil, api.ErrInvalid
			}
		}
		return json.RawMessage(`{}`), nil
	}) == nil {
		t.Fatal("authorized prefetch was not admitted")
	}
	if _, ok := spec.Join(ctx, r); !ok {
		t.Fatal("incorrect redirect policy during prefetch")
	}
}
