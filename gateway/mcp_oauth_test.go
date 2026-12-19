package gateway

import (
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/harness/tools/vault"
	"github.com/redis/go-redis/v9"
)

func testMCPOAuth(issuer string) *MCPOAuthConfig {
	return &MCPOAuthConfig{Issuer: issuer, AuthorizeURL: issuer + "/authorize", TokenURL: issuer + "/token",
		ClientID: "fixture", RedirectURL: "https://fixture.example/v1/connectors/mcp.github/callback", Scopes: []string{"repo:read"}}
}

func TestMCPOAuthPinnedDeployment(t *testing.T) {
	for name, edit := range map[string]func(*MCPConfig){
		"plain":      func(v *MCPConfig) { v.URL = "http://localhost/mcp" },
		"swapped":    func(v *MCPConfig) { v.OAuth.TokenURL = "https://different.example/token" },
		"stdio":      func(v *MCPConfig) { v.Transport = "stdio" },
		"static":     func(v *MCPConfig) { v.RequireInstall = false },
		"credential": func(v *MCPConfig) { v.TokenEnv = "STATIC_TOKEN" },
		"scope":      func(v *MCPConfig) { v.OAuth.Scopes = nil },
		"callback":   func(v *MCPConfig) { v.OAuth.RedirectURL = "https://fixture.example/v1/connectors/github/callback" },
		"cimd":       func(v *MCPConfig) { v.OAuth.ClientID = "https://unrelated.example/client.json" },
	} {
		t.Run(name, func(t *testing.T) {
			v := MCPConfig{Name: "github", Transport: "streamable_http", URL: "https://resource.example/mcp",
				RequireInstall: true, OAuth: testMCPOAuth("https://issuer.example")}
			edit(&v)
			if err := (Config{MCP: []MCPConfig{v}, Storage: StorageConfig{Driver: "postgres"}}).validateConnectors(Roles{Gateway: true}, os.Getenv); err == nil {
				t.Fatal("invalid deployment was admitted")
			}
		})
	}
}

// The fixture replaces only external services. Gateway state and PKCE use real
// cookies, Valkey, PostgreSQL envelopes and Runtime's per-request token lease.
func configureMCPTestOAuth(t *testing.T, s *service, catalog http.Handler) func(string) string {
	t.Helper()
	s.cache = redis.NewClient(&redis.Options{Addr: edgeTestValkey(t)})
	t.Cleanup(func() { s.cache.Close() })
	const token = "delegated-mcp-fixture-only"
	var challenge atomic.Value
	var badMetadata atomic.Bool
	var refreshes atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		issuer := "https://" + r.Host
		resource := issuer + "/mcp"
		if r.URL.Path != "/mcp" && r.Header.Get("Authorization") != "" {
			t.Error("unexpected bearer at discovery or token endpoint")
			w.WriteHeader(400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/.well-known/oauth-protected-resource/mcp":
			fmt.Fprintf(w, `{"resource":%q,"authorization_servers":[%q]}`, resource, issuer)
		case "/.well-known/oauth-authorization-server":
			method := "S256"
			if badMetadata.Load() {
				method = "plain"
			}
			fmt.Fprintf(w, `{"issuer":%q,"authorization_endpoint":%q,"token_endpoint":%q,"code_challenge_methods_supported":[%q],"authorization_response_iss_parameter_supported":true}`,
				issuer, issuer+"/authorize", issuer+"/token", method)
		case "/token":
			if r.Method != "POST" || r.FormValue("resource") != resource || r.FormValue("client_id") != "fixture" || r.Form.Has("client_secret") {
				t.Error("wrong resource binding")
				w.WriteHeader(400)
				return
			}
			if r.FormValue("grant_type") == "refresh_token" {
				if r.FormValue("refresh_token") != "fixture-refresh" {
					t.Error("invalid refresh")
				}
				refreshes.Add(1)
				fmt.Fprintf(w, `{"access_token":%q,"token_type":"Bearer","expires_in":3600}`, token)
				return
			}
			sum := sha256.Sum256([]byte(r.FormValue("code_verifier")))
			if r.FormValue("grant_type") != "authorization_code" || base64.RawURLEncoding.EncodeToString(sum[:]) != challenge.Load() {
				t.Error("invalid PKCE")
				w.WriteHeader(400)
				return
			}
			fmt.Fprint(w, `{"access_token":"near-expiry","scope":"repo:read","refresh_token":"fixture-refresh","token_type":"Bearer","expires_in":5}`)
		case "/mcp":
			if r.Header.Get("Authorization") != "Bearer "+token {
				t.Error("missing delegated lease")
				w.WriteHeader(401)
				return
			}
			catalog.ServeHTTP(w, r)
		default:
			t.Errorf("unexpected request to %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() {
		if !t.Failed() && refreshes.Load() != 1 {
			t.Error("expected one refresh, none during stale approval")
		}
	})
	s.config.MCP[0].URL, s.config.MCP[0].OAuth = srv.URL+"/mcp", testMCPOAuth(srv.URL)
	provider := connectors.MCPProviderID(s.config.MCP[0].Name)
	s.config.MCP[0].OAuth.RedirectURL = "https://fixture.example/v1/connectors/" + provider + "/callback"
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	if err := s.initConnectorVault(os.Getenv); err != nil {
		t.Fatal(err)
	}
	v := s.connectorVault
	v.MCPClient.Transport = srv.Client().Transport
	v.Client.Transport = srv.Client().Transport
	return func(replaceID string) string {
		t.Helper()
		path := connectorPath + "/" + provider
		h := s.handler(func() bool { return true })
		intent := connectors.Intent{ReplaceID: replaceID}
		studioRequest(t, h, "POST", path+"/authorize", "other-tenant", intent, 404)
		studioRequest(t, h, "POST", path+"/authorize", "owner", connectors.Intent{Scopes: []string{"repo:write"}}, 400)
		badMetadata.Store(true)
		studioRequest(t, h, "POST", path+"/authorize", "owner", intent, 502)
		badMetadata.Store(false)
		rec := studioRequest(t, h, "POST", path+"/authorize", "owner", intent, 200)
		u, err := url.Parse(studioJSON[map[string]string](t, rec)["authorize_url"])
		if err != nil || u.Query().Get("resource") != srv.URL+"/mcp" || u.Query().Get("scope") != "repo:read" ||
			u.Query().Get("code_challenge_method") != "S256" || len(rec.Result().Cookies()) != 1 {
			t.Fatal("missing resource or PKCE")
		}
		challenge.Store(u.Query().Get("code_challenge"))
		callback := func(iss string, expected int) string {
			r := httptest.NewRequest("GET", path+"/callback?code=test&state="+url.QueryEscape(u.Query().Get("state"))+"&iss="+url.QueryEscape(iss), nil)
			r.AddCookie(rec.Result().Cookies()[0])
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != expected || strings.Contains(w.Body.String(), "fixture-refresh") || strings.Contains(w.Body.String(), "near-expiry") {
				t.Fatalf("callback HTTP %d wanted %d", w.Code, expected)
			}
			if expected != 200 {
				return ""
			}
			return studioJSON[connectorMetadata](t, w).ID
		}
		callback("https://unrelated.example", 400)
		id := callback(srv.URL, 200)
		callback(srv.URL, 403)
		if id == replaceID || !connectors.ValidID(id) {
			t.Fatal("grant did not rotate")
		}
		next := s.config
		next.MCP = append([]MCPConfig(nil), s.config.MCP...)
		next.MCP[0].URL = srv.URL + "/another-resource"
		changed, err := connectors.NewVault(next.connectorConfig(), s.roles.connectorRoles(), s.db, s.cache, connectors.Policy{}, os.Getenv)
		if err != nil {
			t.Fatal(err)
		}
		if err := changed.CheckConnection(t.Context(), vault.Request{Owner: studioOwner, Provider: provider, ConnectionID: id}); err == nil {
			t.Fatal("old grant was reusable at a new resource")
		}
		return id
	}
}
