package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

func TestPrewarmSettings(t *testing.T) {
	load := func(extra string) (Config, error) {
		return Load(strings.NewReader("listen: 127.0.0.1:8080\n"+extra), func(string) string { return "" })
	}
	defaults, err := load("")
	if err != nil || defaults.Speculative.MinDraftChars != 8 || defaults.Speculative.SpeculativeHoldTTL != 90*time.Second {
		t.Fatal("unexpected defaults", err)
	}
	custom, err := load("speculative: {min_draft_chars: 12, speculative_hold_ttl: 40s}")
	if err != nil || custom.Speculative.MinDraftChars != 12 || custom.Speculative.SpeculativeHoldTTL != 40*time.Second {
		t.Fatal("invalid overrides", err)
	}
	for _, field := range []string{"min_draft_chars: -1", "min_draft_chars: 8193", "speculative_hold_ttl: -5s", "speculative_hold_ttl: 6m", "speculative_hold_ttl: 1ns"} {
		if _, err := load("speculative: {" + field + "}"); err == nil {
			t.Fatal("accepted", field)
		}
	}
}

func TestPrewarmAdmissionDoesNotStarveCommittedRequests(t *testing.T) {
	limits, err := newTenantLimiter(RateLimitConfig{Requests: 1, Window: time.Minute}, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := service{roles: Roles{Gateway: true}, limits: limits}
	owner := api.Scope{TenantID: "t", UserID: "a"}
	r := httptest.NewRequest("POST", "/", nil)
	r.Pattern = prewarmRoute
	if !s.admit(httptest.NewRecorder(), r, owner) {
		t.Fatal("first prewarm rejected")
	}
	w := httptest.NewRecorder()
	if s.admit(w, r, owner) || w.Code != http.StatusNoContent {
		t.Fatal("over-budget prewarm was not silently dropped")
	}
	r.Pattern = "POST /v1/agent-api/sessions/{session_id}/messages"
	if !s.admit(httptest.NewRecorder(), r, owner) {
		t.Fatal("draft used the foreground bucket")
	}
}

func TestAuthenticatedDraftValidationAndDebounce(t *testing.T) {
	f := newIdentityFixture(t)
	s := f.service
	s.roles.Gateway = true
	s.access = &access{userAuthority: f.keys[identity.Gateway]}
	var requests atomic.Int32
	wrapped := &prewarmRepository{Repository: f.repo}
	s.repo = wrapped
	k, err := engine.New(engine.Config{Store: s.repo, Agents: s.agents, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		requests.Add(1)
		return providers.Loopback{}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	s.kernel = k
	defer s.close()
	token, err := f.keys[identity.Gateway].MintAccess(f.root.Owner)
	if err != nil {
		t.Fatal(err)
	}
	apiHandler := s.handler(func() bool { return true })
	post := func(body, auth string, want int) {
		t.Helper()
		r := httptest.NewRequest("POST", agentAPIPrefix+"/sessions/"+f.root.ID+"/prewarm", strings.NewReader(body))
		if auth != "" {
			r.Header.Set("Authorization", "Bearer "+auth)
		}
		w := httptest.NewRecorder()
		apiHandler.ServeHTTP(w, r)
		if w.Code != want || want == 204 && (w.Body.Len() != 0 || w.Header().Get("Cache-Control") != "no-store") {
			t.Fatalf("status %d, wanted %d", w.Code, want)
		}
	}
	const valid = `{"draft_text":"hi","client_timestamp_ms":0}`
	post(valid, "", 401)
	for _, bad := range []string{`{}`, `{"draft_text":"hi"}`, `{"client_timestamp_ms":0}`, `{"draft_text":"hi","client_timestamp_ms":-1}`, `{"draft_text":"hi","client_timestamp_ms":0,"agent_id":"x"}`, `{"draft_text":"` + strings.Repeat("x", 8193) + `","client_timestamp_ms":0}`} {
		post(bad, token, 400)
	}
	for range 5 {
		post(valid, token, 204)
	}
	until := time.Now().Add(2 * time.Second)
	for wrapped.recalls.Load() == 0 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	s.stopPrewarm()
	if wrapped.recalls.Load() != 1 || requests.Load() != 0 {
		t.Fatalf("recalls=%d inference=%d", wrapped.recalls.Load(), requests.Load())
	}
}
