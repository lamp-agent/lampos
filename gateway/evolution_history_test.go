package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/evolution/controlrpc"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type ownerHistoryFixture struct{ *ownerEvolutionFixture }

func (f ownerHistoryFixture) ListHistory(ctx context.Context, o api.Scope, agent string, q evo.HistoryQuery) ([]evo.Campaign, error) {
	if q.Days != 30 {
		return nil, api.ErrInvalid
	}
	return f.List(ctx, o, agent)
}

func TestEvolutionHistorySignedOwnerOnly(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(time.Now)
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "company", UserID: "author"}
	const agent = "author-review"
	fixture := ownerHistoryFixture{&ownerEvolutionFixture{owner: owner, agent: agent,
		campaign: evo.Campaign{ID: newUUID(), AgentID: agent, CreatedAt: time.Now(), Status: evo.RolledBack, BaselineVersion: 1, Winner: 2,
			Reason: "private reason", Diagnosis: "private diagnosis", CaseIDs: []string{"private case"},
			Candidates: []evo.Candidate{{MutationDiff: json.RawMessage(`{"prompt_guidance":"private guidance"}`)}},
			History:    &evo.CampaignHistory{Candidates: []evo.CandidateHistory{{Ordinal: 1, Version: 2, Verdict: evo.Passed}}}}}}
	rpc := httptest.NewServer(controlrpc.NewHandler(fixture, func(token string) error {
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
	const path = "/v1/agent-api/agents/" + agent + "/evolution/campaigns"
	request := func(o api.Scope, query string, want int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ingress.URL+path+query, nil)
		if err != nil {
			t.Fatal(err)
		}
		if o.UserID != "" {
			token, err := keys[identity.Gateway].MintAccess(o)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+token)
		}
		response, err := ingress.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		raw, err := io.ReadAll(response.Body)
		if err != nil || response.StatusCode != want {
			t.Fatalf("status=%d want=%d err=%v", response.StatusCode, want, err)
		}
		if want != 200 && strings.Contains(string(raw), "history") {
			t.Fatal("unauthorized response disclosed history")
		}
		return string(raw)
	}
	const query = "?history_days=30"
	request(api.Scope{}, query, 401)
	request(api.Scope{TenantID: "other", UserID: owner.UserID}, query, 404)
	request(api.Scope{TenantID: owner.TenantID, UserID: "other"}, query, 404)
	for _, bad := range []string{"?history_days=31", "?history_days=0", "?history_days=1&history_days=30", "?before=" + newUUID(), query + "&before=", query + "&unused=1"} {
		request(owner, bad, 400)
	}
	got := request(owner, query, 200)
	if strings.Contains(got, "private") || !strings.Contains(got, `"history"`) {
		t.Fatal("history projection leaked private material or omitted receipts")
	}
	fixture.mu.Lock()
	fixture.campaign.Reason = "canary_expired"
	fixture.mu.Unlock()
	if got = request(owner, query, 200); !strings.Contains(got, `"reason":"canary_expired"`) || strings.Contains(got, "private") {
		t.Fatal("signed history did not retain just the approved decision code")
	}
	if strings.Contains(request(owner, "", 200), `"history"`) {
		t.Fatal("default list returned an unrequested history projection")
	}
	// A business credential cannot opt into this projection even if its
	// authenticated subject has the creator's display name.
	req := httptest.NewRequest(http.MethodGet, path+query, nil)
	req.SetPathValue("agent_id", agent)
	req = req.WithContext(context.WithValue(t.Context(), appContextKey{}, appPrincipal{}))
	rec := httptest.NewRecorder()
	edge.evolutionHTTP(rec, req, owner, "list")
	if rec.Code != http.StatusForbidden || strings.Contains(rec.Body.String(), "history") {
		t.Fatal("application saw private history", rec.Code)
	}
}
