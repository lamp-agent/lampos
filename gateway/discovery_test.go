package gateway

import (
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/channels"
)

func TestOIDCDiscoveryPublishesOnlyLoginMetadata(t *testing.T) {
	config := OIDCConfig{Providers: []OIDCProviderConfig{
		{ID: "zeta", Issuer: "https://issuer-z.example", ClientID: "private-client-z", ClientSecretEnv: "PRIVATE_OIDC_Z",
			RedirectURL: "https://internal.example/v1/auth/oidc/zeta/callback", DefaultOrgID: "internal-org"},
		{ID: "alpha", Label: "Company sign-in", Issuer: "https://issuer-a.example", ClientID: "private-client-a", ClientSecretEnv: "PRIVATE_OIDC_A",
			RedirectURL: "https://internal.example/v1/auth/oidc/alpha/callback", DefaultOrgID: "internal-org"},
	}}
	oidc, err := newOIDCService(config, func(string) string { return "private-oidc-secret" })
	if err != nil {
		t.Fatal(err)
	}
	s := &service{roles: Roles{Gateway: true}, oidc: oidc}
	w := authRequest(s.handler(func() bool { return true }), http.MethodGet, "/v1/auth/oidc/providers", "", "")
	if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("unexpected discovery response status %d and cache policy %q", w.Code, w.Header().Get("Cache-Control"))
	}
	var got map[string][]map[string]string
	want := map[string][]map[string]string{"providers": {
		{"id": "alpha", "label": "Company sign-in", "login_url": "/bff/v1/auth/oidc/alpha/login"},
		{"id": "zeta", "label": "zeta", "login_url": "/bff/v1/auth/oidc/zeta/login"},
	}}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("OIDC discovery returned unexpected fields, values or ordering (decode error: %v)", err)
	}
}

func TestChannelDiscoveryScopesBindingsToAuthenticatedApp(t *testing.T) {
	const user, personalToken = "member", "personal-discovery-token"
	alphaKey, betaKey := strings.Repeat("a", 32), strings.Repeat("b", 32)
	s := &service{
		roles:  Roles{Gateway: true},
		access: &access{keys: []credentials{{owner: api.Scope{TenantID: "alpha", UserID: user}, digest: sha256.Sum256([]byte(personalToken))}}},
		tenantApps: &tenantAppRegistry{apps: map[string]tenantApp{
			"alpha": {appPolicy: appPolicy{ID: "alpha", Allowed: []string{api.DefaultAgentID}}, settings: TenantAppConfig{Status: "ACTIVE"}, key: sha256.Sum256([]byte(alphaKey))},
			"beta":  {appPolicy: appPolicy{ID: "beta", Allowed: []string{api.DefaultAgentID}}, settings: TenantAppConfig{Status: "ACTIVE"}, key: sha256.Sum256([]byte(betaKey))},
		}},
		channels: &channelService{bindings: map[string]channelBinding{
			"alpha-bot": {config: channels.Config{ID: "alpha-bot", Provider: "telegram", AppID: "alpha", AgentID: api.DefaultAgentID,
				BotName: "alpha_bot", BotTokenEnv: "PRIVATE_BOT_TOKEN", SecretEnv: "PRIVATE_HOOK_SECRET", BaseURL: "https://private-channel.example"}},
			"beta-bot": {config: channels.Config{ID: "beta-bot", Provider: "slack", AppID: "beta", AgentID: api.DefaultAgentID,
				BotName: "beta_bot", SecretEnv: "PRIVATE_SLACK_SECRET"}},
			"restricted-bot": {config: channels.Config{ID: "restricted-bot", Provider: "discord", AppID: "alpha", AgentID: "restricted"}},
		}},
	}
	mux := s.handler(func() bool { return true })
	for _, tc := range []struct {
		name, key, bearer, id, provider, bot, path string
	}{
		{name: "alpha", key: alphaKey, id: "alpha-bot", provider: "telegram", bot: "alpha_bot", path: "/v1/channels/telegram/alpha-bot/webhook"},
		{name: "beta", key: betaKey, id: "beta-bot", provider: "slack", bot: "beta_bot", path: "/v1/channels/slack/beta-bot/events"},
		{name: "personal", bearer: personalToken},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, agentAPIPrefix+"/channels", nil)
			if tc.key != "" {
				r.Header.Set("X-Lamp-App-Key", tc.key)
				r.Header.Set("X-Lamp-User-ID", user)
			} else {
				r.Header.Set("Authorization", "Bearer "+tc.bearer)
			}
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("unexpected discovery response status %d and cache policy %q", w.Code, w.Header().Get("Cache-Control"))
			}
			var got struct {
				Channels []map[string]string `json:"channels"`
				Catalog  []struct {
					Provider   string `json:"provider"`
					Configured bool   `json:"configured"`
				} `json:"catalog"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || len(got.Catalog) != 6 {
				t.Fatalf("invalid channel discovery response (decode error: %v)", err)
			}
			want := []map[string]string{}
			if tc.id != "" {
				want = append(want, map[string]string{
					"id": tc.id, "provider": tc.provider, "agent_id": api.DefaultAgentID, "bot_name": tc.bot, "webhook_path": tc.path,
				})
			}
			if !reflect.DeepEqual(got.Channels, want) {
				t.Fatal("channel discovery returned unexpected binding metadata")
			}
			for _, provider := range got.Catalog {
				if provider.Configured != (provider.Provider == tc.provider) {
					t.Fatalf("unexpected configured flag for %s", provider.Provider)
				}
			}
		})
	}
}
