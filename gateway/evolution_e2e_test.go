package gateway

import (
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/evolution/controlrpc"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestPhase28PlatformEvolutionTriggerSignedGateway(t *testing.T) {
	const agent = "sys.travel-planner"
	t.Setenv("LAMP_SPECIALIST_ADMINS", `[{"tenant_id":"operations","user_id":"release"}]`)
	start := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return start.Add(time.Since(start)) })
	if err != nil {
		t.Fatal(err)
	}
	operator := api.Scope{TenantID: "operations", UserID: "release"}
	backend := &ownerEvolutionFixture{owner: operator, agent: agent, operations: map[string]string{}}
	var verified atomic.Int32
	evolved := httptest.NewServer(controlrpc.NewHandler(backend, func(token string) error {
		_, err := keys[identity.Evolved].VerifyWorkload(token, identity.Gateway)
		if err == nil {
			verified.Add(1)
		}
		return err
	}))
	t.Cleanup(evolved.Close)
	appKey := newUUID()
	app := tenantApp{appPolicy: appPolicy{ID: "museum", Allowed: []string{agent}}, key: sha256.Sum256([]byte(appKey)), settings: TenantAppConfig{Status: "ACTIVE"}}
	edge := &service{
		roles: Roles{Gateway: true}, access: &access{userAuthority: keys[identity.Gateway]},
		tenantApps: &tenantAppRegistry{apps: map[string]tenantApp{app.ID: app}},
		config:     Config{EvolutionURL: evolved.URL, authorities: map[string]*identity.Authority{identity.Gateway: keys[identity.Gateway]}},
	}
	if err := edge.initEvolutionControl(); err != nil {
		t.Fatal(err)
	}
	public := httptest.NewServer(edge.handler(func() bool { return true }))
	t.Cleanup(public.Close)
	bearer := func(o api.Scope) http.Header {
		t.Helper()
		token, err := keys[identity.Gateway].MintAccess(o)
		if err != nil {
			t.Fatal(err)
		}
		return http.Header{"Authorization": {"Bearer " + token}}
	}
	post := func(path string, h http.Header, operation, body string, want int) []byte {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), "POST", public.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		for k, values := range h {
			for _, v := range values {
				r.Header.Add(k, v)
			}
		}
		if operation != "" {
			r.Header.Set("Idempotency-Key", operation)
		}
		resp, err := public.Client().Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		if err != nil || resp.StatusCode != want {
			t.Fatalf("%s returned %d, want %d, read error %v", path, resp.StatusCode, want, err)
		}
		return b
	}
	trigger := agentAPIPrefix + "/agents/" + agent + "/evolution/trigger"
	op := newUUID()
	appHeaders := http.Header{"X-Lamp-App-Key": {appKey}, "X-Lamp-User-ID": {operator.UserID}}
	var exchange struct {
		Access string `json:"access_token"`
	}
	if json.Unmarshal(post(agentAPIPrefix+"/auth/token", appHeaders, "", "", http.StatusOK), &exchange) != nil || exchange.Access == "" {
		t.Fatal("application credential did not authenticate")
	}
	post(trigger, appHeaders, op, "", http.StatusForbidden)
	post(trigger, http.Header{"Authorization": {"Bearer " + exchange.Access}}, op, "", http.StatusForbidden)
	post(trigger, nil, op, "", http.StatusUnauthorized)
	post(trigger, bearer(api.Scope{TenantID: operator.TenantID, UserID: "visitor"}), op, "", http.StatusForbidden)
	post(trigger, bearer(api.Scope{TenantID: "another-tenant", UserID: operator.UserID}), op, "", http.StatusForbidden)
	signed := bearer(operator)
	post(trigger, signed, "", "", http.StatusBadRequest)
	post(trigger, signed, "release", "", http.StatusBadRequest)
	post(trigger, signed, op, `{"owner":{"tenant_id":"another-tenant","user_id":"someone"}}`, http.StatusBadRequest)
	if got := verified.Load(); got != 0 {
		t.Fatalf("rejected requests reached evolved %d times", got)
	}

	var campaignID string
	for _, body := range []string{"{}", ""} {
		var c evolution.Campaign
		b := post(trigger, signed, op, body, http.StatusAccepted)
		if json.Unmarshal(b, &c) != nil || !controlrpc.ValidUUID(c.ID) || c.AgentID != agent || c.BaselineVersion != 1 {
			t.Fatal("missing published specialist campaign receipt")
		}
		if campaignID != "" && c.ID != campaignID {
			t.Fatal("retry returned a different campaign")
		}
		campaignID = c.ID
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if verified.Load() != 2 || len(backend.operations) != 1 || backend.operations[op] != campaignID {
		t.Fatal("signed gateway calls did not preserve the same operation ID")
	}
}
