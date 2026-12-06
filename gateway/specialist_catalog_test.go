package gateway

import (
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/specialists"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestSpecialistCardsBusinessDiscoveryIsReadOnly(t *testing.T) {
	const app = "museum"
	key := strings.Repeat("q", 32)
	reg := &tenantAppRegistry{apps: map[string]tenantApp{app: {appPolicy: appPolicy{ID: app, Allowed: []string{"museum-concierge"}}, settings: TenantAppConfig{Status: "ACTIVE"}, key: sha256.Sum256([]byte(key))}}}
	repo := store.NewMemory()
	svc := &service{roles: Roles{Gateway: true, Harness: true}, access: &access{}, repo: repo, runs: repo, agents: repo.AgentRegistry(), tenantApps: reg}
	h := svc.handler(func() bool { return true })
	get := func(path string, auth bool) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		if auth {
			r.Header.Set("X-Lamp-App-Key", key)
			r.Header.Set("X-Lamp-User-ID", "user")
			r.Header.Set("X-Lamp-Actor-ID", "viewer")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	path := agentAPIPrefix + "/specialists"
	if w := get(path, false); w.Code == 200 {
		t.Fatal("anonymous discovery")
	}
	w := get(path, true)
	if w.Code != 200 {
		t.Fatalf("app discovery %d %s", w.Code, w.Body)
	}
	var response struct{ Specialists []specialistCard }
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil || len(response.Specialists) != 5 {
		t.Fatal("expected five public cards", err)
	}
	seen := map[string]bool{}
	for _, c := range response.Specialists {
		if !api.IsSystemAgentID(c.AgentID) || seen[c.AgentID] || c.Version != 1 || len(c.Skills) != 1 || c.Contract == nil || c.Contract.MaxSummaryTokens != 800 || c.Benchmark == nil || c.Benchmark.Track != specialists.Track(c.AgentID) || !c.Benchmark.MeetsBaseline || c.Benchmark.Source != "reference" {
			t.Fatalf("incorrect card for %s", c.AgentID)
		}
		seen[c.AgentID] = true
	}
	if strings.Contains(w.Body.String(), "system_prompt") || strings.Contains(w.Body.String(), key) {
		t.Fatal("private data in cards")
	}
	if w := get(path+"?tenant_id=someone", true); w.Code != 400 {
		t.Fatalf("unexpected query admitted %d", w.Code)
	}
}
