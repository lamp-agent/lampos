package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/evolution/controlrpc"
	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type ownerEvolutionFixture struct {
	owner      api.Scope
	agent      string
	mu         sync.Mutex
	operations map[string]string
	campaign   evolution.Campaign
	policy     evolution.Policy
}

func (f *ownerEvolutionFixture) authorize(o api.Scope, agent string) error {
	if o != f.owner || agent != f.agent {
		return evolution.ErrNotFound
	}
	return nil
}
func (f *ownerEvolutionFixture) List(_ context.Context, o api.Scope, a string) ([]evolution.Campaign, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.authorize(o, a); err != nil {
		return nil, err
	}
	if f.campaign.ID == "" {
		return nil, nil
	}
	return []evolution.Campaign{f.campaign}, nil
}
func (f *ownerEvolutionFixture) ListBrowserWorkflows(_ context.Context, o api.Scope, a string) ([]evolution.BrowserWorkflowStats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.authorize(o, a); err != nil {
		return nil, err
	}
	if f.campaign.ID == "" {
		return nil, nil
	}
	rate := 0.75
	return []evolution.BrowserWorkflowStats{{
		AgentID: a, Version: 2, LifecycleState: "CANARY", SkillName: "read-report",
		SkillDigest: "sha256:" + strings.Repeat("a", 64), TargetDomains: []string{"reports.example"},
		FastSuccess: 3, DriftFallback: 1, FastPathHitRate: &rate,
	}}, nil
}
func (f *ownerEvolutionFixture) Trigger(_ context.Context, o api.Scope, a, id string) (evolution.Campaign, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.authorize(o, a); err != nil {
		return evolution.Campaign{}, err
	}
	if _, exists := f.operations[id]; !exists {
		f.campaign = evolution.Campaign{ID: newUUID(), AgentID: a, BaselineVersion: 1, Status: evolution.PendingApproval, Candidates: []evolution.Candidate{{Version: 2, Blueprint: json.RawMessage(`"private-blueprint"`), Score: &evolution.Scorecard{Verdict: evolution.Passed, Evidence: json.RawMessage(`"private-audit"`)}}}}
		f.operations[id] = f.campaign.ID
	}
	return f.campaign, nil
}
func (f *ownerEvolutionFixture) Decide(_ context.Context, o api.Scope, a, id, action string) (evolution.Campaign, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.authorize(o, a); err != nil {
		return evolution.Campaign{}, err
	}
	if id != f.campaign.ID {
		return evolution.Campaign{}, evolution.ErrNotFound
	}
	switch action {
	case "approve":
		if f.campaign.Status != evolution.PendingApproval {
			return evolution.Campaign{}, api.ErrConflict
		}
		f.campaign.Status = evolution.CanaryActive
	case "start-trial":
		if f.campaign.Status != evolution.CanaryActive {
			return evolution.Campaign{}, api.ErrConflict
		}
		if f.campaign.Trial == nil {
			f.campaign.Trial = &evolution.CanaryTrial{BaselineSessionID: newUUID(), CandidateSessionID: newUUID()}
		}
	case "rollback":
		if f.campaign.Status != evolution.CanaryActive {
			return evolution.Campaign{}, api.ErrConflict
		}
		f.campaign.Status = evolution.RolledBack
		f.campaign.Trial = nil
	case "reject":
		if f.campaign.Status != evolution.PendingApproval {
			return evolution.Campaign{}, api.ErrConflict
		}
		f.campaign.Status = evolution.Rejected
	default:
		return evolution.Campaign{}, api.ErrInvalid
	}
	return f.campaign, nil
}
func (f *ownerEvolutionFixture) GetPolicy(_ context.Context, o api.Scope, a string) (evolution.Policy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.policy, f.authorize(o, a)
}
func (f *ownerEvolutionFixture) ConfigurePolicy(_ context.Context, o api.Scope, a string, p evolution.Policy) (evolution.Policy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.authorize(o, a); err != nil {
		return evolution.Policy{}, err
	}
	f.policy = p
	return p, nil
}

func TestEvolutionPublicBFFOwnerAndSignedControl(t *testing.T) {
	start := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return start.Add(time.Since(start)) })
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "tenant-a", UserID: "editor"}
	store := &ownerEvolutionFixture{owner: owner, agent: "release-editor", operations: map[string]string{}}
	rpc := httptest.NewServer(controlrpc.NewHandler(store, func(token string) error {
		_, err := keys[identity.Evolved].VerifyWorkload(token, identity.Gateway)
		return err
	}))
	defer rpc.Close()
	edge := &service{roles: Roles{Gateway: true}, config: Config{EvolutionURL: rpc.URL, authorities: map[string]*identity.Authority{identity.Gateway: keys[identity.Gateway]}}, access: &access{userAuthority: keys[identity.Gateway]}}
	if err := edge.initEvolutionControl(); err != nil {
		t.Fatal(err)
	}
	ingress := httptest.NewServer(edge.handler(func() bool { return true }))
	defer ingress.Close()
	workbench, err := app.Open(t.Context(), app.Config{GatewayURL: ingress.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer workbench.Close()
	bff := httptest.NewServer(workbench)
	defer bff.Close()
	mint := func(scope api.Scope) string {
		t.Helper()
		token, err := keys[identity.Gateway].MintAccess(scope)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	token := mint(owner)
	cross := mint(api.Scope{TenantID: "tenant-b", UserID: owner.UserID})
	other := mint(api.Scope{TenantID: owner.TenantID, UserID: "other"})
	base := "/bff/v1/agents/" + store.agent + "/evolution/"
	req := func(method, path, bearer, body, key string, want int) []byte {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), method, bff.URL+base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if bearer != "" {
			r.Header.Set("Authorization", "Bearer "+bearer)
		}
		if key != "" {
			r.Header.Set("Idempotency-Key", key)
		}
		if body != "" {
			r.Header.Set("Content-Type", "application/json")
		}
		resp, err := bff.Client().Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if want != resp.StatusCode || strings.Contains(string(b), "private-audit") || strings.Contains(string(b), "private-blueprint") {
			t.Fatalf("%s %s got %d: %.500s", method, path, resp.StatusCode, b)
		}
		return b
	}
	req("GET", "campaigns", "", "", "", 401)
	req("GET", "campaigns", cross, "", "", 404)
	req("GET", "campaigns", other, "", "", 404)
	if got := strings.TrimSpace(string(req("GET", "campaigns", token, "", "", 200))); got != "[]" {
		t.Fatalf("initial list: %s", got)
	}
	req("GET", "browser-workflows", "", "", "", 401)
	req("GET", "browser-workflows", cross, "", "", 404)
	req("GET", "browser-workflows", other, "", "", 404)
	if got := strings.TrimSpace(string(req("GET", "browser-workflows", token, "", "", 200))); got != "[]" {
		t.Fatalf("initial workflows: %s", got)
	}
	req("PUT", "policy", cross, `{"mode":"DISABLED"}`, "", 404)
	p := req("PUT", "policy", token, `{"enabled":true,"mode":"SUGGEST_ONLY","allowed_targets":["PROMPT"]}`, "", 200)
	var policy evolution.Policy
	if json.Unmarshal(p, &policy) != nil || policy.CanaryTrafficPct != 10 {
		t.Fatalf("default canary: %s", p)
	}
	req("GET", "policy", token, "", "", 200)
	req("PUT", "policy", token, `{"enabled":true,"mode":"AUTO_CANARY","allowed_targets":["SANDBOX_POLICY"]}`, "", 400)
	req("POST", "trigger", token, "", "", 400)
	op := newUUID()
	req("POST", "trigger", token, `{"owner":{"TenantID":"other"}}`, op, 400)
	var campaign, again evolution.Campaign
	if json.Unmarshal(req("POST", "trigger", token, "{}", op, 202), &campaign) != nil || !validCallID(campaign.ID) {
		t.Fatal("missing campaign")
	}
	if json.Unmarshal(req("POST", "trigger", token, "", op, 202), &again) != nil || again.ID != campaign.ID {
		t.Fatal("repeated trigger created another campaign")
	}
	req("POST", campaign.ID+"/approve", cross, "", "", 404)
	req("POST", newUUID()+"/approve", token, "", "", 404)
	trialPath := campaign.ID + "/start-trial"
	req("POST", trialPath, token, "", "", 409)
	req("POST", campaign.ID+"/approve", token, "", "", 200)
	req("POST", trialPath, "", "", "", 401)
	req("POST", trialPath, cross, "", "", 404)
	req("POST", trialPath, other, "", "", 404)
	req("POST", trialPath, token, `{"session_id":"client-selected"}`, "", 400)
	if err := json.Unmarshal(req("POST", trialPath, token, "{}", "", 200), &again); err != nil || again.Trial == nil || !validCallID(again.Trial.BaselineSessionID) || !validCallID(again.Trial.CandidateSessionID) {
		t.Fatal("missing trial session IDs", err)
	}
	var workflows []evolution.BrowserWorkflowStats
	body := req("GET", "browser-workflows", token, "", "", 200)
	if err := json.Unmarshal(body, &workflows); err != nil || len(workflows) != 1 || workflows[0].AgentID != store.agent ||
		workflows[0].FastPathHitRate == nil || *workflows[0].FastPathHitRate != 0.75 ||
		workflows[0].FastSuccess != 3 || workflows[0].DriftFallback != 1 || strings.Join(workflows[0].TargetDomains, ",") != "reports.example" {
		t.Fatalf("workflow stats: %s (%v)", body, err)
	}
	req("POST", campaign.ID+"/reject", token, "", "", 409)
	req("POST", campaign.ID+"/rollback", token, "", "", 200)
	req("POST", trialPath, token, "", "", 409)
	if !strings.Contains(string(req("GET", "campaigns", token, "", "", 200)), evolution.RolledBack) {
		t.Fatal("missing rollback")
	}
	wrong, _ := keys[identity.Runtime].MintWorkload(identity.Evolved)
	wrongAudience, _ := keys[identity.Gateway].MintWorkload(identity.Runtime)
	for _, raw := range []string{"", token, wrong, wrongAudience} {
		r, err := http.NewRequest("POST", rpc.URL+controlrpc.Path, strings.NewReader(fmt.Sprintf(`{"action":"list","agent_id":"%s","owner":{"TenantID":"tenant-a","UserID":"editor"}}`, store.agent)))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Authorization", "Bearer "+raw)
		resp, err := rpc.Client().Do(r)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 401 {
			t.Fatalf("invalid workload accepted: %d", resp.StatusCode)
		}
	}
}
