package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/evolution/controlrpc"
	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type qualityFixture struct {
	*ownerEvolutionFixture
	suite evolution.AgentSuite
}

func (f *qualityFixture) PublishAgentSuite(_ context.Context, o api.Scope, a string, in evolution.AgentSuiteInput) (evolution.AgentSuiteRef, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.authorize(o, a); err != nil {
		return evolution.AgentSuiteRef{}, err
	}
	if in.ExpectedVersion != f.suite.Version {
		return evolution.AgentSuiteRef{}, api.ErrConflict
	}
	s, err := in.Normalized()
	if err == nil {
		f.suite = s
	}
	return s.AgentSuiteRef, err
}
func (f *qualityFixture) GetAgentSuite(_ context.Context, o api.Scope, a string, v int) (evolution.AgentSuite, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.authorize(o, a) != nil || v != f.suite.Version {
		return evolution.AgentSuite{}, evolution.ErrNotFound
	}
	return f.suite, nil
}
func (f *qualityFixture) ListAgentSuites(_ context.Context, o api.Scope, a string) ([]evolution.AgentSuiteRef, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.authorize(o, a); err != nil {
		return nil, err
	}
	if f.suite.Version == 0 {
		return nil, nil
	}
	return []evolution.AgentSuiteRef{f.suite.AgentSuiteRef}, nil
}
func (f *qualityFixture) TriggerForSuite(_ context.Context, o api.Scope, a, id string, v int, sum string) (evolution.Campaign, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.authorize(o, a); err != nil {
		return evolution.Campaign{}, err
	}
	if v != f.suite.Version || sum != f.suite.Digest {
		return evolution.Campaign{}, api.ErrConflict
	}
	ref := f.suite.AgentSuiteRef
	return evolution.Campaign{ID: id, AgentID: a, AgentSuite: &ref}, nil
}

func TestCreatorSuiteThroughBFFAndSignedControl(t *testing.T) {
	start := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return start.Add(time.Since(start)) })
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "enterprise", UserID: "creator"}
	store := &qualityFixture{ownerEvolutionFixture: &ownerEvolutionFixture{owner: owner, agent: "contract-checker"}}
	rpc := httptest.NewServer(controlrpc.NewHandler(store, func(raw string) error {
		_, err := keys[identity.Evolved].VerifyWorkload(raw, identity.Gateway)
		return err
	}))
	defer rpc.Close()
	edge := &service{roles: Roles{Gateway: true}, config: Config{EvolutionURL: rpc.URL, authorities: map[string]*identity.Authority{identity.Gateway: keys[identity.Gateway]}}, access: &access{userAuthority: keys[identity.Gateway]}}
	if err := edge.initEvolutionControl(); err != nil {
		t.Fatal(err)
	}
	gateway := httptest.NewServer(edge.handler(func() bool { return true }))
	defer gateway.Close()
	server, err := app.Open(t.Context(), app.Config{GatewayURL: gateway.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	req := func(o api.Scope, method, path, body string, want int) string {
		t.Helper()
		r := httptest.NewRequest(method, "/bff/v1/agents/"+store.agent+path, strings.NewReader(body))
		access, err := keys[identity.Gateway].MintAccess(o)
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Authorization", "Bearer "+access)
		r.Header.Set("Idempotency-Key", newUUID())
		if body != "" {
			r.Header.Set("Content-Type", "application/json")
		}
		w := httptest.NewRecorder()
		server.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s got %d want %d: %.200s", method, path, w.Code, want, w.Body.String())
		}
		return w.Body.String()
	}
	cross := api.Scope{TenantID: "different", UserID: owner.UserID}
	const suites = "/eval-suites"
	const trigger = "/evolution/trigger"
	if got := req(owner, "GET", suites, "", 200); strings.TrimSpace(got) != `{"items":[]}` {
		t.Fatal(got)
	}
	input := evolution.AgentSuiteInput{OperationID: newUUID()}
	for i := 0; i < 8; i++ {
		input.Cases = append(input.Cases, evolution.AgentSuiteCase{ID: newUUID(), Prompt: strings.Repeat("input ", 640), Answer: "only-for-grading"})
	}
	data, _ := json.Marshal(input)
	for _, missing := range []string{"", `"expected_version":null,`} {
		req(owner, "POST", suites, strings.Replace(string(data), `"expected_version":0,`, missing, 1), 400)
	}
	req(cross, "POST", suites, string(data), 404)
	var ref evolution.AgentSuiteRef
	if json.Unmarshal([]byte(req(owner, "POST", suites, string(data), 201)), &ref) != nil || ref.CaseCount != 8 || ref.Version != 1 || !ref.DiagnosticOnly {
		t.Fatal("invalid publication")
	}
	req(owner, "POST", suites, string(data), 409)
	req(owner, "GET", suites+"/01", "", 400)
	req(cross, "GET", suites+"/1", "", 404)
	req(owner, "GET", suites+"/1?owner=foo", "", 400)
	if !strings.Contains(req(owner, "GET", suites+"/1", "", 200), "only-for-grading") {
		t.Fatal("owner cannot load cases")
	}
	if strings.Contains(req(owner, "GET", suites, "", 200), "only-for-grading") {
		t.Fatal("answer exposed in index")
	}
	pin := `{"suite_version":1,"suite_sha256":"` + ref.Digest + `"}`
	req(owner, "POST", trigger, strings.Replace(pin, ":1,", ":2,", 1), 409)
	req(owner, "POST", trigger, `{"suite_version":1}`, 400)
	req(owner, "POST", trigger, `{"suite_version":null,"suite_sha256":null}`, 400)
	req(owner, "POST", trigger, "null", 400)
	req(cross, "POST", trigger, pin, 404)
	var projection struct {
		Suite    *evolution.AgentSuiteRef `json:"agent_suite"`
		Feedback *int                     `json:"business_feedback_count"`
	}
	if got := req(owner, "POST", trigger, pin, 202); json.Unmarshal([]byte(got), &projection) != nil || projection.Suite == nil ||
		projection.Suite.Digest != ref.Digest || !projection.Suite.DiagnosticOnly || projection.Feedback == nil || *projection.Feedback != 0 || strings.Contains(got, "only-for-grading") {
		t.Fatal("incorrect trigger projection")
	}
	req(owner, "POST", "/eval-jobs", `{"agent_version":1}`, 400)
	req(owner, "GET", "/eval-jobs/bad", "", 400)
	resp, err := rpc.Client().Post(rpc.URL+controlrpc.Path, "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 401 {
		t.Fatal("unsigned RPC accepted")
	}
}
