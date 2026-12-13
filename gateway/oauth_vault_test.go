package gateway

import (
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/redis/go-redis/v9"
)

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
		if r.Method != http.MethodPost || r.URL.Path != "/token" || !validOAuthNonce(r.FormValue("code_verifier")) {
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
		rec := studioRequest(t, h, "POST", connectorPath+"/github/authorize", owner, connectorIntent{AccountLabel: label, ReplaceID: replace}, status)
		if status != http.StatusOK {
			return nil
		}
		u, err := url.Parse(studioJSON[map[string]string](t, rec)["authorize_url"])
		if err != nil || !validOAuthNonce(u.Query().Get("state")) || u.Query().Get("code_challenge_method") != "S256" ||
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
	if !connectorID.MatchString(first.ID) || first.AccountLabel != "Work" {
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
	got := studioJSON[connectorReply](t, studioRequest(t, h, "GET", connectorPath, "owner", nil, 200))
	if len(got.Connections) != 1 || got.Connections[0].ID != last.ID {
		t.Fatal("unexpected account inventory")
	}
}
