package gateway

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestOrganizationRoleRankAndConfiguration(t *testing.T) {
	for rank, role := range []string{"OWNER", "viewer", "member", "admin", "owner"} {
		if actual := orgRoleRank(role); actual != rank {
			t.Errorf("%q rank = %d, want %d", role, actual, rank)
		}
	}
	cfg := Config{Storage: StorageConfig{Driver: "memory"}, OrganizationRBAC: OrganizationRBACConfig{Enabled: true}}
	if cfg.validateOrganizationRBAC() == nil {
		t.Fatal("organization RBAC enabled without PostgreSQL")
	}
	cfg.Storage.Driver = "postgres"
	cfg.OrganizationRBAC.Bootstrap = []OrganizationBootstrap{{TenantID: "tenant", UserID: "first"}, {TenantID: "tenant", UserID: "second"}}
	if cfg.validateOrganizationRBAC() == nil {
		t.Fatal("multiple first owners accepted for one tenant")
	}
	cfg.OrganizationRBAC.Bootstrap = cfg.OrganizationRBAC.Bootstrap[:1]
	if err := cfg.validateOrganizationRBAC(); err != nil {
		t.Fatal(err)
	}
}

func TestOrganizationRBACThroughPublicGateway(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for RBAC integration tests")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	pg := store.NewPostgres(db)
	cfg := Config{Storage: StorageConfig{Driver: "postgres"}, OrganizationRBAC: OrganizationRBACConfig{
		Enabled: true, Bootstrap: []OrganizationBootstrap{{TenantID: "acme", UserID: "owner"}},
	}}
	runtime := &service{db: db, repo: pg, agents: registry.NewPostgres(db), config: cfg, roles: Roles{Harness: true}, runtimeAuthority: keys[identity.Runtime]}
	private := http.NewServeMux()
	runtime.mountBrain(private)
	server := httptest.NewServer(private)
	t.Cleanup(server.Close)
	brain, err := newBrainClient(server.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	a := &access{userAuthority: keys[identity.Gateway], signingKey: []byte("organization-integration-test-call-key")}
	gateway := &service{brain: brain, access: a, config: cfg, roles: Roles{Gateway: true}}
	public := gateway.handler(func() bool { return true })
	actors := map[string]api.Scope{
		"owner":  {TenantID: "acme", UserID: "owner"},
		"admin":  {TenantID: "acme", UserID: "admin"},
		"member": {TenantID: "acme", UserID: "member"},
		"viewer": {TenantID: "acme", UserID: "viewer"},
		"former": {TenantID: "acme", UserID: "former"},
		"other":  {TenantID: "foreign", UserID: "owner"},
		"alien":  {TenantID: "foreign", UserID: "alien"},
	}
	tokens := map[string]string{}
	for name, scope := range actors {
		tokens[name], err = a.userAuthority.MintAccess(scope)
		if err != nil {
			t.Fatal(err)
		}
	}
	call := func(actor, method, path, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		w := authRequest(public, method, path, body, tokens[actor])
		if w.Code != status {
			t.Fatalf("%s %s %s = %d, want %d. %s", actor, method, path, w.Code, status, w.Body)
		}
		return w
	}
	const orgs = "/v1/orgs"
	const members = orgs + "/acme/members"
	call("other", "GET", orgs, "", 200)
	call("member", "POST", orgs, `{"id":"acme","name":"Acme"}`, 403)
	call("other", "POST", orgs, `{"id":"acme","name":"Other"}`, 403)
	call("owner", "POST", orgs, `{"id":"acme","name":"Acme"}`, 201)
	call("owner", "POST", orgs, `{"id":"acme","name":"Acme"}`, 409)
	call("owner", "PUT", members+"/alien", `{"role":"viewer"}`, 403)
	call("other", "GET", members, "", 403)
	var viewerSession string
	for _, role := range []string{"admin", "member", "viewer", "former", "alien"} {
		_, session, err := pg.EnsureDot(t.Context(), actors[role])
		if err != nil {
			t.Fatal(err)
		}
		if role == "viewer" {
			viewerSession = session.ID
		}
	}
	call("owner", "PUT", members+"/admin", `{"role":"admin"}`, 200)
	call("admin", "PUT", members+"/member", `{"role":"member"}`, 200)
	call("admin", "PUT", members+"/viewer", `{"role":"viewer"}`, 200)
	call("admin", "PUT", members+"/former", `{"role":"member"}`, 200)
	call("admin", "PUT", members+"/member", `{"role":"owner"}`, 403)
	call("admin", "DELETE", members+"/owner", "", 403)
	call("member", "PUT", members+"/viewer", `{"role":"member"}`, 403)
	call("viewer", "DELETE", members+"/viewer", "", 403)
	call("viewer", "POST", "/v1/me/subsessions", `{"title":"write"}`, 403)
	call("viewer", "GET", "/v1/me", "", 200)
	call("viewer", "GET", agentAPIPrefix+"/sessions/"+viewerSession, "", 200)
	call("viewer", "GET", "/v1/sessions/"+viewerSession+"/history", "", 200)
	if _, err := brain.control(t.Context(), "CreateTask", controlRequest{Owner: actors["viewer"], ID: newUUID()}); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("viewer bypassed Gateway via signed RPC: %v", err)
	}
	if _, err := runtime.localWorkbench(t.Context(), workbenchRequest{Owner: actors["viewer"], Action: "interactive.submit", ID: viewerSession}); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("viewer submitted a run via internal workbench: %v", err)
	}
	call("member", "POST", "/v1/me/subsessions", `{"title":"write"}`, 201)
	call("admin", "DELETE", members+"/former", "", 204)
	call("former", "GET", "/v1/me", "", 403)
	call("owner", "DELETE", members+"/owner", "", 409)
	call("owner", "PUT", members+"/owner", `{"role":"admin"}`, 409)
	page := call("viewer", "GET", members+"?limit=1", "", 200)
	var got struct {
		Items []organizationMember `json:"items"`
		Next  string               `json:"next_cursor"`
	}
	if err := json.Unmarshal(page.Body.Bytes(), &got); err != nil || len(got.Items) != 1 || got.Items[0].UserID != "admin" || got.Next != "admin" {
		t.Fatalf("first page = %+v, err = %v", got, err)
	}
	page = call("viewer", "GET", members+"?limit=1&after=admin", "", 200)
	if err := json.Unmarshal(page.Body.Bytes(), &got); err != nil || len(got.Items) != 1 || got.Items[0].UserID != "member" || got.Next != "member" {
		t.Fatalf("next page = %+v, err = %v", got, err)
	}
	call("owner", "PUT", members+"/admin", `{"role":"owner"}`, 200)
	results := make(chan error, 2)
	for _, name := range []string{"owner", "admin"} {
		go func() {
			_, err := runtime.organizationControl(t.Context(), organizationRequest{
				Owner: actors[name], ID: "acme", Action: "put", UserID: name, Role: "member",
			})
			results <- err
		}()
	}
	first, second := <-results, <-results
	if !(first == nil && errors.Is(second, api.ErrConflict) || second == nil && errors.Is(first, api.ErrConflict)) {
		t.Fatalf("concurrent owner demotions = %v, %v", first, second)
	}
	var owners int
	if err := db.QueryRowContext(t.Context(), "SELECT count(*) FROM org_memberships WHERE org_id='acme' AND role='owner'").Scan(&owners); err != nil || owners != 1 {
		t.Fatalf("remaining owners = %d, err = %v", owners, err)
	}
	callID := newUUID()
	ticket, err := a.issue(callTicket{Owner: actors["viewer"], SessionID: viewerSession, CallID: callID, Expires: time.Now().Add(time.Minute).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/v1/realtime/calls/"+callID, nil)
	r.SetPathValue("call_id", callID)
	r.Header.Set("Authorization", "Bearer "+ticket)
	gateway.proxyCall(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatalf("viewer call ticket = %d, want 403. %s", w.Code, w.Body)
	}
	if _, err := db.ExecContext(t.Context(), "UPDATE organizations SET status='SUSPENDED' WHERE id='acme'"); err != nil {
		t.Fatal(err)
	}
	call("owner", "GET", orgs, "", 403)
	call("other", "GET", orgs, "", 200)
}
