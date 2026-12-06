package gateway

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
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
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/resilience"
	"github.com/lamp-agent/lampos/providers"
)

type drillIngressFixture struct {
	server  *httptest.Server
	service *service
	issuer  *identity.Authority
	live    *identity.Authority
}

func newDrillIngressFixture(t *testing.T, ttl time.Duration) drillIngressFixture {
	t.Helper()
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	issuer, public, err := identity.NewChaosSigner("drill-operator", private)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	d, err := newDrillRouter(ResilienceConfig{ChaosEnabled: true, DrillRetentionTTL: ttl}, func(string) string { return string(public) }, ids[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	db := store.NewMemory()
	k, err := engine.New(engine.Config{Store: db, Agents: db.AgentRegistry(), Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	s := &service{config: Config{}, roles: Roles{Gateway: true, Harness: true}, access: &access{userAuthority: ids[identity.Gateway]}, repo: db, kernel: k, agents: db.AgentRegistry(), drills: d}
	srv := httptest.NewServer(s.handler(func() bool { return true }))
	srv.Client().Timeout = 18 * time.Second
	t.Cleanup(func() { srv.Close(); d.close(); k.Close() })
	return drillIngressFixture{srv, s, issuer, ids[identity.Gateway]}
}

func (f drillIngressFixture) credentials(t *testing.T, owner api.Scope, rules ...string) (string, http.Header) {
	t.Helper()
	token, err := f.live.MintAccess(owner)
	if err != nil {
		t.Fatal(err)
	}
	h := http.Header{"Authorization": {"Bearer " + token}}
	c, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	if err != nil {
		t.Fatal(err)
	}
	if c.Class == traffic.DrillShadow {
		raw, err := f.issuer.MintChaosToken(identity.ChaosGrant{Compartment: c, FaultRules: rules}, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		h.Set(resilience.ChaosTokenHeader, raw)
		h.Set(resilience.DrillRunHeader, c.DrillID)
		h.Set(resilience.TrafficClassHeader, string(c.Class))
	}
	return token, h
}

func (f drillIngressFixture) call(method, path, body string, h http.Header) (int, string, error) {
	req, err := http.NewRequest(method, f.server.URL+path, strings.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	req.Header = h.Clone()
	req.Header.Set("Content-Type", "application/json")
	resp, err := f.server.Client().Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), err
}

func TestPublicDrillMixedTraffic(t *testing.T) {
	f := newDrillIngressFixture(t, time.Minute)
	const liveN, drillN = 30, 10
	type job struct {
		owner   api.Scope
		headers http.Header
		fail    bool
	}
	var batch []job
	for n := 0; n < liveN+drillN; n++ {
		owner := api.Scope{TenantID: "consumer", UserID: fmt.Sprintf("user-%d", n)}
		var rules []string
		if n >= liveN {
			owner = api.Scope{TenantID: "drill_wave", UserID: fmt.Sprintf("drill_user%d", n)}
			rules = []string{"llm.http_503"}
		}
		_, headers := f.credentials(t, owner, rules...)
		batch = append(batch, job{owner, headers, len(rules) > 0})
	}
	var group sync.WaitGroup
	start := make(chan struct{})
	for _, j := range batch {
		group.Add(1)
		go func() {
			defer group.Done()
			<-start
			status, body, err := f.call("POST", "/v1/me/dot/messages", `{"text":"healthy turn"}`, j.headers)
			if err != nil || j.fail && status != 503 || !j.fail && (status != 200 || !strings.Contains(body, "healthy turn")) {
				t.Errorf("%s: status=%d body=%s err=%v", j.owner.UserID, status, body, err)
			}
		}()
	}
	close(start)
	group.Wait()
}

func TestPublicDrillIngressRejectsBeforeProvisioning(t *testing.T) {
	f := newDrillIngressFixture(t, time.Minute)
	_, live := f.credentials(t, api.Scope{TenantID: "consumer", UserID: "real-user"})
	_, drill := f.credentials(t, api.Scope{TenantID: "drill_run", UserID: "drill_alice"})
	deny := func(name, path string, h http.Header) {
		t.Helper()
		n, b, err := f.call("POST", path, "{}", h)
		if err != nil || n != 403 || !strings.Contains(b, "POLICY_VIOLATION") {
			t.Errorf("%s: %d %s %v", name, n, b, err)
		}
	}
	for _, path := range []string{"/v1/me/bootstrap", "/v1/agent-api/auth/token", "/bff/v1/rooms", "/internal/brain", "/v1/agent-api/sessions/real-session/prewarm", "/metrics"} {
		h := drill.Clone()
		h.Set("Authorization", live.Get("Authorization"))
		deny("real credential", path, h)
	}
	h := drill.Clone()
	h.Add(resilience.ChaosTokenHeader, h.Get(resilience.ChaosTokenHeader))
	deny("duplicate token", "/v1/me/bootstrap", h)
	for _, name := range []string{resilience.ChaosTokenHeader, resilience.DrillRunHeader, resilience.TrafficClassHeader} {
		h = live.Clone()
		h[name] = []string{""}
		deny("blank "+name, "/v1/me/bootstrap", h)
	}
	h = drill.Clone()
	h.Del(resilience.ChaosTokenHeader)
	deny("class without token", "/v1/me/bootstrap", h)
	h = drill.Clone()
	h.Set("X-Lamp-User-ID", "real-user")
	deny("overridden owner", "/v1/me/bootstrap", h)
	_, other := f.credentials(t, api.Scope{TenantID: "drill_run", UserID: "drill_bob"})
	h = drill.Clone()
	h.Set("Authorization", other.Get("Authorization"))
	deny("other subject", "/v1/me/bootstrap", h)
	h = drill.Clone()
	h.Set("X-Lamp-App-Key", "any")
	deny("business lookup", "/v1/me/bootstrap", h)
	deny("query marker", "/v1/me/bootstrap?traffic_class=DRILL_SHADOW", live)
	deny("query override", "/v1/me/bootstrap?user_id=real-user", drill)
	h = drill.Clone()
	h.Del(resilience.ChaosTokenHeader)
	h.Del(resilience.TrafficClassHeader)
	h.Del(resilience.DrillRunHeader)
	if n, b, _ := f.call("POST", "/v1/me/bootstrap", "{}", h); n != 401 && n != 403 {
		t.Errorf("unmarked synthetic %d %s", n, b)
	}
	f.service.drills.mu.Lock()
	hosts := len(f.service.drills.hosts)
	f.service.drills.mu.Unlock()
	if hosts != 0 {
		t.Fatalf("%d compartments allocated for denied requests", hosts)
	}

	for _, headers := range []http.Header{live, drill} {
		n, b, err := f.call("POST", "/v1/me/bootstrap", "{}", headers)
		if n != 200 || err != nil {
			t.Fatalf("bootstrap: %d %s %v", n, b, err)
		}
		var out struct {
			Primary sessionInfo `json:"primary_session"`
		}
		if err = json.Unmarshal([]byte(b), &out); err != nil || out.Primary.ID == "" {
			t.Fatal("missing primary session")
		}
		peer := drill
		if headers.Get(resilience.ChaosTokenHeader) != "" {
			peer = live
		}
		if n, b, _ := f.call("GET", "/v1/sessions/"+out.Primary.ID+"/history", "", peer); n != 404 && n != 403 {
			t.Fatalf("cross-compartment session read: %d %s", n, b)
		}
	}
	// A marked unsupported route can never enter the live API router.
	deny("edge", "/v1/edge/pair", drill)
}

func TestPublicDrillTopLevelClassBeforeLiveWork(t *testing.T) {
	f := newDrillIngressFixture(t, time.Minute)
	owner := api.Scope{TenantID: "consumer", UserID: "never-provisioned"}
	_, h := f.credentials(t, owner)
	limit, err := newTenantLimiter(RateLimitConfig{Requests: 10, Window: time.Minute}, nil)
	if err != nil {
		t.Fatal(err)
	}
	f.service.limits = limit
	for _, path := range []string{"/v1/me/bootstrap", "/v1/me/dot/messages", "/v1/agent-api/sessions/live/messages"} {
		for _, body := range []string{`{"traffic_class":"DRILL_SHADOW","text":"turn"}`, `{"text":"turn","traffic_class":"DRILL_SHADOW","traffic_class":"LIVE"}`, `{"text":"turn","traffic_\u0063lass":"DRILL_SHADOW"}`} {
			n, b, err := f.call("POST", path, body, h)
			if n != 403 || err != nil || !strings.Contains(b, "POLICY_VIOLATION") {
				t.Fatalf("%s: %d %s %v", path, n, b, err)
			}
		}
	}
	limit.mu.Lock()
	debits := len(limit.buckets)
	limit.mu.Unlock()
	if debits != 0 {
		t.Fatalf("marked traffic reached live admission: %d debits", debits)
	}
	req := `{"text":"traffic_class DRILL_SHADOW is user text"}`
	n, b, err := f.call("POST", "/v1/me/dot/messages", req, h)
	if err != nil || n != 200 || !strings.Contains(b, "is user text") {
		t.Fatalf("unmarked live turn: %d %s %v", n, b, err)
	}
	var result struct {
		Session string `json:"session_id"`
	}
	if err = json.Unmarshal([]byte(b), &result); err != nil {
		t.Fatal(err)
	}
	n, b, err = f.call("GET", "/v1/sessions/"+result.Session+"/history", `{"traffic_class":"DRILL_SHADOW"}`, h)
	if err != nil || n != 403 || strings.Contains(b, "is user text") {
		t.Fatalf("body-marked live history: %d %s %v", n, b, err)
	}
	events, err := f.service.repo.History(t.Context(), owner, result.Session, 0, 100)
	if err != nil || len(events) != 2 {
		t.Fatalf("live conversation should contain only the valid turn pair: %d %v", len(events), err)
	}
}

func TestPublicDrillNeutralAPIRoundTrip(t *testing.T) {
	f := newDrillIngressFixture(t, time.Minute)
	_, h := f.credentials(t, api.Scope{TenantID: "drill_neutral", UserID: "drill_agent"})
	n, b, err := f.call("POST", "/v1/me/bootstrap", "{}", h)
	var initial struct {
		Primary sessionInfo `json:"primary_session"`
	}
	if err != nil || n != 200 || json.Unmarshal([]byte(b), &initial) != nil {
		t.Fatalf("bootstrap %d %s %v", n, b, err)
	}
	session := agentAPIPrefix + "/sessions/" + initial.Primary.ID
	n, b, err = f.call("POST", session+"/messages", `{"text":"neutral API echo","idempotency_key":"drill-neutral"}`, h)
	var receipt struct {
		Run string `json:"run_id"`
	}
	if n != 202 || err != nil || json.Unmarshal([]byte(b), &receipt) != nil || receipt.Run == "" {
		t.Fatalf("submit %d %s %v", n, b, err)
	}
	by := time.Now().Add(3 * time.Second)
	for {
		n, b, err = f.call("GET", agentAPIPrefix+"/runs/"+receipt.Run, "", h)
		if n != 200 || err != nil {
			t.Fatalf("get run %d %s %v", n, b, err)
		}
		if strings.Contains(b, "COMPLETED") {
			break
		}
		if time.Now().After(by) {
			t.Fatalf("run never completed: %s", b)
		}
		time.Sleep(15 * time.Millisecond)
	}
	n, b, err = f.call("GET", session+"/events", "", h)
	if n != 200 || err != nil || !strings.Contains(b, "neutral API echo") {
		t.Fatalf("history %d %s %v", n, b, err)
	}
	n, b, err = f.call("GET", session, "", h)
	if n != 200 || err != nil || !strings.Contains(b, "drill_agent") {
		t.Fatalf("get session %d %s %v", n, b, err)
	}
	req, err := http.NewRequestWithContext(t.Context(), "GET", f.server.URL+session+"/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header = h.Clone()
	resp, err := f.server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || resp.StatusCode != 200 || !strings.HasPrefix(line, ": connected") {
		t.Fatalf("shadow SSE %d %q %v", resp.StatusCode, line, err)
	}

}

func TestPublicDrillExpirationAndAppIdentity(t *testing.T) {
	f := newDrillIngressFixture(t, 2*time.Second)
	tenant, user := "drill_shop", "drill_viewer"
	token, err := f.live.MintAppService(tenant, user, user, "HUMAN")
	if err != nil {
		t.Fatal(err)
	}
	c, err := traffic.ForOwner("app."+tenant, user)
	if err != nil {
		t.Fatal(err)
	}
	grant, err := f.issuer.MintChaosToken(identity.ChaosGrant{Compartment: c}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	h := http.Header{"Authorization": {"Bearer " + token}, resilience.ChaosTokenHeader: {grant}}
	n, b, err := f.call("POST", "/v1/me/bootstrap", "{}", h)
	if n != 200 || err != nil {
		t.Fatalf("authenticated synthetic app bootstrap: %d %s %v", n, b, err)
	}
	var out struct {
		Primary sessionInfo `json:"primary_session"`
	}
	if err = json.Unmarshal([]byte(b), &out); err != nil || out.Primary.ID == "" {
		t.Fatal("missing primary")
	}
	n, b, err = f.call("POST", "/v1/me/dot/messages", `{"text":"signed synthetic app turn"}`, h)
	if err != nil || n != 200 || !strings.Contains(b, "signed synthetic app turn") {
		t.Fatalf("app turn: %d %s %v", n, b, err)
	}
	d := f.service.drills
	deadline := time.Now().Add(4 * time.Second)
	for {
		d.mu.Lock()
		empty := len(d.hosts) == 0
		d.mu.Unlock()
		if empty {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("fixed lifetime did not release the host")
		}
		time.Sleep(10 * time.Millisecond)
	}
	n, b, err = f.call("GET", "/v1/sessions/"+out.Primary.ID+"/history", "", h)
	if err != nil || n != 404 && n != 403 {
		t.Fatalf("expired compartment still has its previous session: %d %s %v", n, b, err)
	}
}

func TestProvisionedSyntheticBusinessPrincipalWithoutWorkloadSigner(t *testing.T) {
	f := newDrillIngressFixture(t, time.Minute)
	owner := api.Scope{TenantID: "app.drill_sales", UserID: "drill_order"}
	cfg := Config{Principals: []Principal{{TenantID: owner.TenantID, UserID: owner.UserID, TokenEnv: "DRILL_FIXTURE_TOKEN"}}, Resilience: ResilienceConfig{ChaosEnabled: true}}
	load := func(k string) string {
		if k == "DRILL_FIXTURE_TOKEN" {
			return "private-fixture-bearer"
		}
		return ""
	}
	a, err := cfg.configuredAccess(Roles{}, load)
	if err != nil {
		t.Fatal(err)
	}
	f.service.access = a
	c, _ := traffic.ForOwner(owner.TenantID, owner.UserID)
	grant, err := f.issuer.MintChaosToken(identity.ChaosGrant{Compartment: c}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	h := http.Header{"Authorization": {"Bearer private-fixture-bearer"}, resilience.ChaosTokenHeader: {grant}}
	n, b, err := f.call("POST", "/v1/me/dot/messages", `{"text":"scoped fixture"}`, h)
	if n != 200 || err != nil || !strings.Contains(b, "scoped fixture") {
		t.Fatalf("static synthetic app %d %s %v", n, b, err)
	}
	h.Del(resilience.ChaosTokenHeader)
	if n, _, _ := f.call("POST", "/v1/me/bootstrap", "{}", h); n != 403 {
		t.Fatalf("unmarked synthetic business: %d", n)
	}
	cfg.Principals[0].TenantID = "app.consumer"
	if _, err = cfg.configuredAccess(Roles{}, load); err == nil {
		t.Fatal("live business principal accepted static authentication")
	}
}

func TestStaticSyntheticBearerRequiresSignedCompartment(t *testing.T) {
	owner := api.Scope{TenantID: "drill_local", UserID: "drill_viewer"}
	a := access{keys: []credentials{{owner, sha256.Sum256([]byte("operator-only-principal"))}}}
	req := httptest.NewRequest("POST", "/v1/me/bootstrap", nil)
	req.Header.Set("Authorization", "Bearer operator-only-principal")
	if _, ok := a.authenticate(req); ok {
		t.Fatal("synthetic static credential reached ordinary owner authorization")
	}
	if got, _, ok := a.personalCredential(req); !ok || got != owner {
		t.Fatal("dedicated admission cannot authenticate operator-configured principal")
	}
}
