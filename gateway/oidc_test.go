package gateway

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v3"
	"github.com/lamp-agent/lampos/gateway/connectors"
	agentreg "github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/redis/go-redis/v9"
)

func TestPostgresOIDCThroughSplitGateway(t *testing.T) {
	dsn, addr := os.Getenv("LAMP_TEST_POSTGRES_DSN"), os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if dsn == "" || addr == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN and LAMP_TEST_VALKEY_ADDR to exercise OIDC provisioning")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cache := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = cache.Close() })
	authorities, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	org := "org-" + newUUID()
	if _, err := db.ExecContext(t.Context(), `INSERT INTO organizations (id,name) VALUES ($1,'OIDC Test')`, org); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Storage: StorageConfig{Driver: "postgres"}, OrganizationRBAC: OrganizationRBACConfig{Enabled: true}}
	runtime := &service{config: cfg, roles: Roles{Harness: true}, db: db, agents: agentreg.NewPostgres(db), repo: store.NewPostgres(db), runtimeAuthority: authorities[identity.Runtime]}
	internal := http.NewServeMux()
	runtime.mountBrain(internal)
	server := httptest.NewServer(internal)
	defer server.Close()
	brain, err := newBrainClient(server.URL, "", authorities[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	defer brain.HTTP().CloseIdleConnections()
	idp, registerCode := mockGatewayOIDC(t)
	cfg.OIDC.Providers = []OIDCProviderConfig{{
		ID: "corp", Issuer: idp, ClientID: "lamp", ClientSecretEnv: "TEST_OIDC_SECRET",
		RedirectURL: "https://gateway.example.test/v1/auth/oidc/corp/callback", DefaultOrgID: org, DefaultRole: "viewer",
	}}
	edges := [2]*http.ServeMux{http.NewServeMux(), http.NewServeMux()}
	for _, mux := range edges {
		oidc, err := newOIDCService(cfg.OIDC, func(string) string { return "test-oidc-secret" })
		if err != nil {
			t.Fatal(err)
		}
		edge := &service{config: cfg, roles: Roles{Gateway: true}, brain: brain, cache: cache, oidc: oidc, access: &access{userAuthority: authorities[identity.Gateway]}}
		edge.mountOIDC(mux)
		edge.mountPhase4Auth(mux)
	}
	const loginPath = "/v1/auth/oidc/corp/login"
	const callbackPath = "/v1/auth/oidc/corp/callback"
	initiate := func(code, nonceOverride string) (string, *http.Cookie) {
		t.Helper()
		resp := authRequest(edges[0], http.MethodGet, loginPath, "", "")
		target, err := url.Parse(resp.Header().Get("Location"))
		cookies := resp.Result().Cookies()
		if err != nil || resp.Code != http.StatusFound || len(cookies) != 1 || !cookies[0].Secure || !cookies[0].HttpOnly ||
			cookies[0].MaxAge != 600 || cookies[0].SameSite != http.SameSiteLaxMode || !strings.HasPrefix(cookies[0].Name, "__Host-") {
			t.Fatalf("invalid OIDC browser redirect: HTTP %d", resp.Code)
		}
		q := target.Query()
		if q.Get("code_challenge_method") != "S256" || !connectors.ValidOAuthNonce(q.Get("state")) || !connectors.ValidOAuthNonce(q.Get("nonce")) || !connectors.ValidOAuthNonce(q.Get("code_challenge")) {
			t.Fatal("missing PKCE challenge or flow binding")
		}
		proof := cookies[0].Value
		state := q.Get("state")
		key := "lamp:oauth-state:v1:oidc:" + connectors.OAuthStateKey(state, proof)
		if ttl, err := cache.PTTL(t.Context(), key).Result(); err != nil || ttl <= 0 || ttl > connectors.OAuthStateTTL {
			t.Fatalf("OIDC state has unexpected TTL %s: %v", ttl, err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = cache.Del(ctx, key).Err()
		})
		nonce := q.Get("nonce")
		if nonceOverride != "" {
			nonce = nonceOverride
		}
		registerCode(code, q.Get("code_challenge"), nonce)
		return callbackPath + "?" + url.Values{"state": {state}, "code": {code}, "iss": {idp}}.Encode(), cookies[0]
	}
	callback := func(path string, cookie *http.Cookie) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, path, nil)
		if cookie != nil {
			r.AddCookie(cookie)
		}
		edges[1].ServeHTTP(w, r)
		return w
	}
	bad, cookie := initiate("wrong-nonce", "other-nonce")
	if w := callback(bad, cookie); w.Code != http.StatusUnauthorized {
		t.Fatalf("nonce mismatch: HTTP %d", w.Code)
	}
	path, cookie := initiate("first-login", "")
	wrongState, err := identity.OAuthNonce()
	if err != nil {
		t.Fatal(err)
	}
	if w := callback(callbackPath+"?code=first-login&state="+wrongState, cookie); w.Code != http.StatusUnauthorized {
		t.Fatalf("state mismatch: HTTP %d", w.Code)
	}
	if w := callback(path, nil); w.Code != http.StatusUnauthorized {
		t.Fatalf("unbound browser: HTTP %d", w.Code)
	}
	var pair tokenPair
	w := callback(path, cookie)
	if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(w.Body.Bytes(), &pair) != nil || pair.Access == "" || pair.Refresh == "" {
		t.Fatalf("OIDC JIT failed: HTTP %d", w.Code)
	}
	if w := callback(path, cookie); w.Code != http.StatusUnauthorized {
		t.Fatalf("consumed state replay: HTTP %d", w.Code)
	}
	var userID, role, primary string
	if err := db.QueryRowContext(t.Context(), `SELECT i.user_id,m.role,s.id FROM oidc_identities i JOIN org_memberships m ON m.user_id=i.user_id
		JOIN dots d ON d.user_id=i.user_id JOIN sessions s ON s.dot_id=d.id AND s.kind='PRIMARY_DOT'
		WHERE i.provider_id='corp' AND i.subject='oidc-subject' AND i.issuer=$1 AND m.org_id=$2`, idp, org).Scan(&userID, &role, &primary); err != nil || role != "viewer" || primary == "" {
		t.Fatalf("incorrect JIT identity, membership or primary: %v", err)
	}
	if w := authRequest(edges[0], http.MethodGet, "/v1/me", "", pair.Access); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), primary) {
		t.Fatalf("access token could not read JIT primary: HTTP %d", w.Code)
	}
	if _, err := db.ExecContext(t.Context(), `UPDATE org_memberships SET role='member' WHERE org_id=$1 AND user_id=$2`, org, userID); err != nil {
		t.Fatal(err)
	}
	path, cookie = initiate("repeat-login", "")
	if w := callback(path, cookie); w.Code != http.StatusOK {
		t.Fatalf("repeat login: HTTP %d", w.Code)
	}
	if err := db.QueryRowContext(t.Context(), `SELECT role FROM org_memberships WHERE org_id=$1 AND user_id=$2`, org, userID).Scan(&role); err != nil || role != "member" {
		t.Fatalf("repeat login reset governed role: %v", err)
	}
	refreshBody := `{"refresh_token":"` + pair.Refresh + `"}`
	w = authRequest(edges[0], http.MethodPost, "/v1/auth/refresh", refreshBody, "")
	var rotated tokenPair
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &rotated) != nil || rotated.Access == "" || rotated.Refresh == "" || rotated.Refresh == pair.Refresh {
		t.Fatalf("OIDC standard refresh failed: HTTP %d", w.Code)
	}
	if w := authRequest(edges[1], http.MethodPost, "/v1/auth/refresh", refreshBody, ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("rotated refresh replay: HTTP %d", w.Code)
	}
	if _, err := db.ExecContext(t.Context(), `DELETE FROM org_memberships WHERE org_id=$1 AND user_id=$2`, org, userID); err != nil {
		t.Fatal(err)
	}
	path, cookie = initiate("removed-member", "")
	if w := callback(path, cookie); w.Code != http.StatusUnauthorized {
		t.Fatalf("removed member received credentials: HTTP %d", w.Code)
	}
	refreshBody = `{"refresh_token":"` + rotated.Refresh + `"}`
	if w := authRequest(edges[0], http.MethodPost, "/v1/auth/refresh", refreshBody, ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("removed member refreshed credentials: HTTP %d", w.Code)
	}
}

func mockGatewayOIDC(t *testing.T) (string, func(string, string, string)) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.EdDSA, Key: priv}, new(jose.SignerOptions).WithHeader(jose.HeaderKey("kid"), "test-key"))
	if err != nil {
		t.Fatal(err)
	}
	type mockCode struct{ challenge, nonce string }
	var issuer string
	var mu sync.Mutex
	codes := make(map[string]mockCode)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]string{"issuer": issuer, "authorization_endpoint": issuer + "/authorize", "token_endpoint": issuer + "/token", "jwks_uri": issuer + "/keys"})
		case "/keys":
			_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: pub, KeyID: "test-key", Algorithm: "EdDSA", Use: "sig"}}})
		case "/token":
			if err := r.ParseForm(); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			code := r.Form.Get("code")
			mu.Lock()
			grant, ok := codes[code]
			delete(codes, code)
			mu.Unlock()
			digest := sha256.Sum256([]byte(r.Form.Get("code_verifier")))
			if !ok || grant.challenge != base64.RawURLEncoding.EncodeToString(digest[:]) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			claims, err := json.Marshal(map[string]any{"iss": issuer, "aud": "lamp", "sub": "oidc-subject", "nonce": grant.nonce, "iat": time.Now().Unix(), "exp": time.Now().Add(time.Minute).Unix()})
			if err != nil {
				t.Error(err)
				return
			}
			jws, err := signer.Sign(claims)
			if err != nil {
				t.Error(err)
				return
			}
			token, err := jws.CompactSerialize()
			if err != nil {
				t.Error(err)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"id_token": token})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	issuer = server.URL
	return issuer, func(code, challenge, nonce string) {
		mu.Lock()
		defer mu.Unlock()
		codes[code] = mockCode{challenge, nonce}
	}
}
