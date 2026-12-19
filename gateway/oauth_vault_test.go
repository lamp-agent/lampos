package gateway

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/redis/go-redis/v9"
)

func TestConnectorSplitInventory(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	runtime := &service{runtimeAuthority: keys[identity.Runtime]}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q connectors.Request
		if r.Method != http.MethodPost || r.URL.Path != "/internal/lamp/runtime/v1/Connector" ||
			!runtime.verifyBrainCaller(r, identity.Gateway) || r.Header.Get("Cookie") != "" ||
			json.NewDecoder(r.Body).Decode(&q) != nil || q.Action != "list" || q.Owner != studioOwner {
			t.Error("expected an authenticated, owner-scoped runtime inventory request")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		writeJSON(w, http.StatusOK, connectors.Reply{Connections: []connectors.Metadata{{Provider: "github", AccountLabel: "Work"}}})
	}))
	defer server.Close()
	brain, err := newBrainClient(server.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	defer brain.HTTP().CloseIdleConnections()
	// Listing never needs Valkey or a client secret on a dedicated gateway.
	cache := redis.NewClient(&redis.Options{})
	defer cache.Close()
	edge := &service{roles: Roles{Gateway: true}, brain: brain, cache: cache, access: studioAccess(),
		config: Config{Storage: StorageConfig{Driver: "postgres"}, Connectors: []ConnectorOAuthConfig{{
			Provider: "github", ClientID: "fixture", ClientSecretEnv: "FIXTURE_CLIENT_SECRET",
			RedirectURL: "https://fixture.example/v1/connectors/github/callback", Scopes: []string{"repo"},
		}}}}
	if err := edge.initConnectorVault(func(string) string { t.Fatal("gateway requested a client secret"); return "" }); err != nil {
		t.Fatal(err)
	}
	h := edge.handler(func() bool { return true })
	studioRequest(t, h, "GET", "/v1/connectors", "unknown", nil, 401)
	got := studioJSON[connectors.Reply](t, studioRequest(t, h, "GET", "/v1/connectors", "owner", nil, 200))
	if len(got.Connections) != 1 || got.Connections[0].AccountLabel != "Work" {
		t.Fatal("runtime inventory missing from gateway response")
	}
}

// Real database, state cookies and Valkey. Only the external OAuth provider
// is replaced. An authorization started in another tab must not take over a
// newer approval, even with the same owner, label and scopes.
func TestConnectorAccountAuthorization(t *testing.T) {
	addr := edgeTestValkey(t)
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cache := redis.NewClient(&redis.Options{Addr: addr})
	defer cache.Close()
	const fixtureToken = "oauth-fixture-bearer"
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/token" || !connectors.ValidOAuthNonce(r.FormValue("code_verifier")) {
			t.Error("unexpected OAuth request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		fmt.Fprintf(w, `{"access_token":%q,"scope":"repo","token_type":"Bearer"}`, fixtureToken)
	}))
	defer provider.Close()
	repo := store.NewPostgres(db)
	for _, scope := range []api.Scope{studioOwner, studioOtherTenant} {
		if _, _, err := repo.EnsureDot(t.Context(), scope); err != nil {
			t.Fatal(err)
		}
	}
	s := &service{
		access: studioAccess(), roles: Roles{Gateway: true, Harness: true}, db: db, cache: cache, repo: repo, runs: repo,
		config: Config{Storage: StorageConfig{Driver: "postgres"}, Connectors: []ConnectorOAuthConfig{{
			Provider: "github", ClientID: "fixture", ClientSecretEnv: "TEST_GITHUB_SECRET", BaseURL: provider.URL,
			AuthorizeURL: provider.URL + "/authorize", TokenURL: provider.URL + "/token",
			RedirectURL: "https://fixture.example/v1/connectors/github/callback", Scopes: []string{"repo"},
		}}},
	}
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	t.Setenv("TEST_GITHUB_SECRET", "fixture-client-secret")
	if err := s.initConnectorVault(os.Getenv); err != nil {
		t.Fatal(err)
	}
	h := s.handler(func() bool { return true })
	begin := func(owner, label, replace string, status int) *http.Request {
		t.Helper()
		rec := studioRequest(t, h, "POST", connectorPath+"/github/authorize", owner, connectors.Intent{AccountLabel: label, ReplaceID: replace}, status)
		if status != http.StatusOK {
			return nil
		}
		u, err := url.Parse(studioJSON[map[string]string](t, rec)["authorize_url"])
		if err != nil || !connectors.ValidOAuthNonce(u.Query().Get("state")) || u.Query().Get("code_challenge_method") != "S256" ||
			u.Query().Has("account_label") || u.Query().Has("replace_connection_id") || len(rec.Result().Cookies()) != 1 {
			t.Fatal("invalid authorization response")
		}
		r := httptest.NewRequest("GET", connectorPath+"/github/callback?code=fixture&state="+url.QueryEscape(u.Query().Get("state")), nil)
		r.AddCookie(rec.Result().Cookies()[0])
		return r
	}
	finish := func(r *http.Request, status int) connectorMetadata {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != status || strings.Contains(w.Body.String(), fixtureToken) {
			t.Fatalf("unexpected callback response (HTTP %d, want %d)", w.Code, status)
		}
		if status == http.StatusOK {
			return studioJSON[connectorMetadata](t, w)
		}
		return connectorMetadata{}
	}
	initialPending := begin("owner", "Work", "", 200)
	first := finish(begin("owner", "Work", "", 200), 200)
	if !connectors.ValidID(first.ID) || first.AccountLabel != "Work" {
		t.Fatal("missing initial binding")
	}
	begin("owner", "Work", "", 409)
	begin("other-tenant", "Work", first.ID, 409)
	begin("owner", "Other", first.ID, 409)
	a := begin("owner", "Work", first.ID, 200)
	b := begin("owner", "Work", first.ID, 200)
	second := finish(b, 200)
	if second.ID == first.ID {
		t.Fatal("reconnect reused an old grant")
	}
	finish(a, 409)
	studioRequest(t, h, "DELETE", connectorPath+"/"+first.ID, "owner", nil, 404)
	pending := begin("owner", "Work", second.ID, 200)
	studioRequest(t, h, "DELETE", connectorPath+"/"+second.ID, "owner", nil, 204)
	finish(pending, 409)
	finish(initialPending, 409)
	revokedPending := begin("owner", "Work", "", 200)
	temporary := finish(begin("owner", "Work", "", 200), 200)
	studioRequest(t, h, "DELETE", connectorPath+"/"+temporary.ID, "owner", nil, 204)
	finish(revokedPending, 409)
	last := finish(begin("owner", "Work", "", 200), 200)
	if last.ID == first.ID || last.ID == second.ID {
		t.Fatal("reuse of a revoked grant")
	}
	got := studioJSON[connectors.Reply](t, studioRequest(t, h, "GET", connectorPath, "owner", nil, 200))
	if len(got.Connections) != 1 || got.Connections[0].ID != last.ID {
		t.Fatal("unexpected account inventory")
	}
}

const connectorPath = connectors.Path
const googleScope = connectors.GoogleScope

// Use the same authorization checks and encrypted commit as a real callback.
// Only the token endpoint is replaced, on a copy so live dispatches cannot
// observe a transport change while an account is being rotated.
func seedConnector(t *testing.T, v *connectors.Vault, provider, label, replace string, scopes []string, token string) (*connectors.Metadata, error) {
	t.Helper()
	verifier, _, err := identity.NewPKCE()
	if err != nil {
		return nil, err
	}
	tx := connectors.Transaction{
		Intent: connectors.Intent{AccountLabel: label, ReplaceID: replace, Scopes: scopes}, Owner: studioOwner, Provider: provider,
		Expiry: time.Now().Add(time.Minute), Verifier: verifier,
	}
	fixture := *v
	fixture.Client = &http.Client{Transport: snapshotTransport(func(r *http.Request) (*http.Response, error) {
		body := fmt.Sprintf(`{"access_token":%q,"token_type":"Bearer"}`, token)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
	})}
	reply, err := fixture.Apply(t.Context(), connectors.Request{Action: "callback", Owner: studioOwner, Code: "fixture", Transaction: &tx})
	return reply.Connection, err
}
