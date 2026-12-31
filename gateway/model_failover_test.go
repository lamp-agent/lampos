package gateway

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

// Exercise the provider boundary as well as route selection. A deliberately
// tiny latency ceiling makes the four real HTTP handshakes count as slow
// without relying on sleeps or changing any provider timeout.
func TestSmartRouterLearnsFromAuthenticatedTurns(t *testing.T) {
	var frontier, standard atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q struct{ Model string }
		if json.NewDecoder(r.Body).Decode(&q) != nil {
			t.Error("invalid request")
			w.WriteHeader(400)
			return
		}
		switch q.Model {
		case "frontier":
			frontier.Add(1)
		case "standard":
			standard.Add(1)
		default:
			t.Errorf("unexpected model %q", q.Model)
			w.WriteHeader(400)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, `data: {"type":"response.output_text.delta","delta":"served-`+q.Model+`"}

data: {"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":9,"output_tokens":2,"total_tokens":11}}}

`)
	}))
	t.Cleanup(upstream.Close)
	t.Setenv("LAMP_CALL_SIGNING_KEY", newUUID())
	t.Setenv("LAMP_SMART_A", "token-owner-a")
	t.Setenv("LAMP_SMART_B", "token-owner-b")
	routes := map[providers.Role][]string{providers.Frontier: {"frontier"}, providers.DotChat: {"standard"}}
	for _, role := range []providers.Role{providers.Economy, providers.Worker, providers.Compactor, providers.DotRealtime, providers.Judge} {
		routes[role] = []string{"local"}
	}
	ep := map[string]providers.Endpoint{"local": {Protocol: "loopback", Model: "echo", Timeout: time.Second, MaxConcurrency: 2}}
	for _, name := range []string{"frontier", "standard"} {
		ep[name] = providers.Endpoint{Protocol: "openai-responses", BaseURL: upstream.URL, Model: name, Timeout: 5 * time.Second, MaxConcurrency: 1}
	}
	s, err := newService(t.Context(), Config{
		Storage: StorageConfig{Driver: "memory"}, MediaDir: t.TempDir(), CacheTTL: time.Minute,
		Principals: []Principal{{TenantID: "team-a", UserID: "alex", TokenEnv: "LAMP_SMART_A"}, {TenantID: "team-b", UserID: "alex", TokenEnv: "LAMP_SMART_B"}},
		Providers:  providers.Config{SmartRouting: providers.RouterConfig{Enabled: true, SlowFirstToken: time.Nanosecond}, Routes: routes, Endpoints: ep},
	}, Roles{Gateway: true, Harness: true, Realtime: true}, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	h := s.handler(func() bool { return true })
	for _, token := range []string{"token-owner-a", "token-owner-b"} {
		requestAPI(t, h, http.MethodPost, "/v1/me/bootstrap", token, "", "", http.StatusOK)
	}
	ask := func(token, want, override string) {
		t.Helper()
		q := `{"text":"Design and debug the concurrency architecture"` + override + "}"
		resp := requestAPI(t, h, http.MethodPost, "/v1/me/dot/messages", token, q, "text/event-stream", http.StatusOK)
		if !strings.Contains(resp.Body.String(), "served-"+want) || !strings.Contains(resp.Body.String(), "turn.completed") {
			t.Fatalf("want %s, frontend=%d standard=%d", want, frontier.Load(), standard.Load())
		}
	}
	for range 4 {
		ask("token-owner-a", "frontier", "")
	}
	ask("token-owner-a", "standard", "")
	ask("token-owner-b", "frontier", "")
	ask("token-owner-a", "frontier", `,"overrides":{"model_tier":"frontier"}`)
	if frontier.Load() != 6 || standard.Load() != 1 {
		t.Fatal("unexpected retry", frontier.Load(), standard.Load())
	}
}

func TestSmartRouterServesNativeResponsesThroughAuthenticatedTurn(t *testing.T) {
	var calls atomic.Int32
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model  string `json:"model"`
			Stream bool   `json:"stream"`
			Store  *bool  `json:"store"`
		}
		if r.Method != http.MethodPost || r.URL.Path != "/proxy/v1/responses" || json.NewDecoder(r.Body).Decode(&req) != nil ||
			req.Model != "frontier-fixture" || !req.Stream || req.Store == nil || *req.Store {
			t.Error("invalid frontier request")
			http.Error(w, "", http.StatusBadRequest)
			return
		}
		calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, `data: {"type":"response.output_text.delta","delta":"frontier reply"}

data: {"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":8,"output_tokens":3,"total_tokens":11,"input_tokens_details":{"cached_tokens":2}}}}

`)
	}))
	t.Cleanup(model.Close)
	t.Setenv("LAMP_CALL_SIGNING_KEY", strings.Repeat("s", 32))
	t.Setenv("LAMP_ROUTER_TEST_TOKEN", "router-token")
	routes := map[providers.Role][]string{providers.Frontier: {"frontier"}}
	for _, role := range []providers.Role{providers.DotChat, providers.Economy, providers.Worker, providers.Compactor, providers.DotRealtime, providers.Judge} {
		routes[role] = []string{"local"}
	}
	s, err := newService(t.Context(), Config{
		Storage: StorageConfig{Driver: "memory"}, MediaDir: t.TempDir(), CacheTTL: time.Minute,
		Principals: []Principal{{TenantID: "tenant-x", UserID: "alex", TokenEnv: "LAMP_ROUTER_TEST_TOKEN"}},
		Providers: providers.Config{SmartRouting: providers.RouterConfig{Enabled: true}, Routes: routes, Endpoints: map[string]providers.Endpoint{
			"frontier": {Protocol: "openai-responses", BaseURL: model.URL + "/proxy", Model: "frontier-fixture", Timeout: 5 * time.Second, MaxConcurrency: 1},
			"local":    {Protocol: "loopback", Model: "echo", Timeout: time.Second, MaxConcurrency: 2},
		}},
	}, Roles{Gateway: true, Harness: true, Realtime: true}, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	h := s.handler(func() bool { return true })
	requestAPI(t, h, http.MethodPost, "/v1/me/bootstrap", "router-token", "", "", http.StatusOK)
	got := requestAPI(t, h, http.MethodPost, "/v1/me/dot/messages", "router-token",
		`{"text":"hello","overrides":{"model_tier":"frontier"}}`, "text/event-stream", http.StatusOK)
	if !strings.Contains(got.Body.String(), "frontier reply") || !strings.Contains(got.Body.String(), "turn.completed") || calls.Load() != 1 {
		t.Fatalf("frontier calls=%d response=%s", calls.Load(), got.Body)
	}
}

// Exercise the authenticated gateway, signed runtime RPC, durable turn and
// native HTTP adapters. Neither a role-only delta nor a heartbeat is a token.
func TestFirstTokenFailoverCompletesAuthenticatedTurn(t *testing.T) {
	var primary, secondary atomic.Int32
	disconnect := make(chan struct{})
	models := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q struct {
			Model  string
			Stream bool
		}
		if json.NewDecoder(r.Body).Decode(&q) != nil || !q.Stream {
			t.Error("expected streaming chat request")
			http.Error(w, "", 400)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		switch q.Model {
		case "primary":
			if primary.Add(1) == 1 {
				defer close(disconnect)
			}
			io.WriteString(w, ": ping\n\ndata: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
			case <-time.After(4 * time.Second):
				t.Error("orphaned primary connection")
			}
		case "secondary":
			secondary.Add(1)
			io.WriteString(w, `data: {"choices":[{"delta":{"content":"recovered"},"finish_reason":"stop"}]}

data: {"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12,"prompt_tokens_details":{"cached_tokens":4}}}

data: [DONE]

`)
		default:
			t.Errorf("unexpected model %q", q.Model)
		}
	}))
	t.Cleanup(models.Close)
	t.Setenv("LAMP_RUNTIME_TOKEN", "")
	t.Setenv("LAMP_CALL_SIGNING_KEY", newUUID())
	token := newUUID()
	t.Setenv("LAMP_FAILOVER_TEST_TOKEN", token)
	anchor := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return anchor.Add(time.Since(anchor)) })
	if err != nil {
		t.Fatal(err)
	}
	serve := func(cfg Config, roles Roles) string {
		t.Helper()
		s, err := newService(t.Context(), cfg, roles, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.close)
		srv := httptest.NewServer(s.handler(func() bool { return true }))
		t.Cleanup(srv.Close)
		return srv.URL
	}
	routes := map[providers.Role][]string{providers.DotChat: {"primary", "secondary"}}
	for _, role := range []providers.Role{providers.Worker, providers.Compactor, providers.DotRealtime, providers.MemoryEmbedding, providers.Judge} {
		routes[role] = []string{"local"}
	}
	backend := serve(Config{Storage: StorageConfig{Driver: "memory"}, CacheTTL: time.Minute, MediaDir: t.TempDir(),
		authorities: map[string]*identity.Authority{identity.Runtime: keys[identity.Runtime]},
		Providers: providers.Config{Routes: routes, Endpoints: map[string]providers.Endpoint{
			"primary":   {Protocol: "openai-chat", BaseURL: models.URL, Model: "primary", Timeout: 5 * time.Second, FirstTokenTimeout: 200 * time.Millisecond, FailureThreshold: 1, MaxConcurrency: 1},
			"secondary": {Protocol: "openai-chat", BaseURL: models.URL, Model: "secondary", Timeout: 5 * time.Second, MaxConcurrency: 1},
			"local":     {Protocol: "loopback", Model: "echo", Timeout: time.Second, MaxConcurrency: 2},
		}}}, Roles{Harness: true})
	front := serve(Config{Storage: StorageConfig{Driver: "memory"}, RuntimeURL: backend,
		Principals:  []Principal{{TenantID: "tenant-x", UserID: "alex", TokenEnv: "LAMP_FAILOVER_TEST_TOKEN"}},
		authorities: map[string]*identity.Authority{identity.Gateway: keys[identity.Gateway]}}, Roles{Gateway: true})
	client := splitAgentClient{t, front, token}
	client.request("POST", "/v1/me/bootstrap", "", nil, nil, 200)
	const path = "/v1/agents/" + api.DefaultAgentID + "/messages"
	first := client.submit(path, "timeout-1", "hello", "")
	client.verifyTurns(first, "recovered")
	select {
	case <-disconnect:
	case <-time.After(time.Second):
		t.Fatal("primary transport was not cancelled by timeout")
	}
	second := client.submit(path, "timeout-2", "hello again", first.Session)
	client.verifyTurns(second, "recovered", "recovered")
	var events []eventInfo
	client.request("GET", "/v1/sessions/"+first.Session+"/events", "", nil, &events, 200)
	var in, out, cached uint64
	for _, e := range events {
		if e.Role == api.Assistant {
			in += e.InputTokens
			out += e.OutputTokens
			cached += e.CachedPromptTokens
		}
	}
	if in != 20 || out != 4 || cached != 8 {
		t.Fatalf("expected one usage receipt per turn, got input=%d output=%d cached=%d", in, out, cached)
	}
	if primary.Load() != 1 || secondary.Load() != 2 {
		t.Fatalf("primary attempts=%d secondary attempts=%d", primary.Load(), secondary.Load())
	}
}
