package gateway

import (
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	policy "github.com/lamp-agent/lampos/api/interop"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestInteropPublicOrigin(t *testing.T) {
	for _, bad := range []string{"http://agents.example", "https://a.example/agents", "https://*.example", "https://a.example?name=x", "https://user@a.example"} {
		if _, err := interopOrigin(bad); err == nil {
			t.Fatalf("accepted invalid origin %q", bad)
		}
	}
	for _, good := range []string{"https://agents.example", "http://127.0.0.1:8080", "http://[::1]:8080"} {
		if got, e := interopOrigin(good); e != nil || got != good {
			t.Errorf("public origin %q became %q (%v)", good, got, e)
		}
	}
	s := &service{}
	r := httptest.NewRequest("GET", "https://unconfigured.example/.well-known/agent.json", nil)
	r.Header.Set("X-Forwarded-Host", "other.example")
	if s.publicInteropOrigin(r) != "" {
		t.Fatal("inferred public endpoint without deployment origin")
	}
}

func TestInteropDiscoveryAndQuotaAtIngress(t *testing.T) {
	owner := api.Scope{TenantID: "demo", UserID: "owner"}
	const fixture = "test-only-principal"
	db := store.NewMemory()
	s := &service{roles: Roles{Gateway: true, Harness: true}, repo: db, agents: db.AgentRegistry(), runs: db, interopLedger: quota.NewMemory(),
		access: &access{keys: []credentials{{owner: owner, digest: sha256.Sum256([]byte(fixture))}}}}
	s.config.InteropPublicOrigin = "https://agents.example"
	s.config.Storage.Driver = "memory"
	s.config.Quota = quota.Limits{UserDailyTokens: 5}
	mux := http.NewServeMux()
	s.mountInterop(mux)
	request := func(method, path, body string, auth bool, want int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		if auth {
			r.Header.Set("Authorization", "Bearer "+fixture)
		}
		r.Header.Set("X-Forwarded-Host", "other.example")
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Accept", "application/json, text/event-stream")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s returned %d, wanted %d", method, path, w.Code, want)
		}
		return w
	}
	request("GET", defaultCard, "", false, 401)
	request("GET", defaultCard, "", true, 403)
	s.interopPolicy.configs = map[string]policy.Config{api.DefaultAgentID: {A2AEnabled: true}}
	got := request("GET", defaultCard, "", true, 200)
	var card struct {
		URL          string
		Capabilities struct{ Streaming, PushNotifications bool }
	}
	if err := json.Unmarshal(got.Body.Bytes(), &card); err != nil || card.URL != "https://agents.example/a2a/v1/agents/dot-default" || !card.Capabilities.Streaming || card.Capabilities.PushNotifications || got.Header().Get("X-Lamp-Interop-Origin") != s.config.InteropPublicOrigin {
		t.Fatal("incorrect advertised capabilities or origin", err)
	}
	_, err := s.interopLedger.Reserve(t.Context(), quota.Scope{Tenant: owner.TenantID, User: owner.UserID, Agent: api.DefaultAgentID, Run: "spent", CreatedAt: time.Now()}, s.config.Quota, quota.Charge{Operation: "model", Prompt: 4, Output: 1})
	if err != nil {
		t.Fatal(err)
	}
	request("GET", defaultCard, "", true, 429)
	blocked := request("POST", "/a2a/v1/agents/dot-default", `{"id":1,"jsonrpc":"2.0","method":"tasks/send","params":{"id":"new","message":{"role":"user","parts":[{"type":"text","text":"hello"}]}}}`, true, 200)
	var reply struct{ Error *struct{ Code int } }
	if err = json.Unmarshal(blocked.Body.Bytes(), &reply); err != nil || reply.Error == nil || reply.Error.Code == 0 || len(s.interopTasks.tasks) != 0 {
		t.Fatal("expected refusal before reserving a task", err)
	}
}
