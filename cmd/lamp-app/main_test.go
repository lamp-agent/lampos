package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/plugin"
)

func TestAppInventoryVerifiesGatewayWithPublicKeysOnly(t *testing.T) {
	t.Setenv("LAMP_IDENTITY_JWKS_FILE", "")
	t.Setenv("LAMP_IDENTITY_JWKS", "")
	t.Setenv("LAMP_APP_PLUGIN_INVENTORY", "")
	if v, err := pluginCallerVerifier(); err != nil || v != nil {
		t.Fatal("inventory must be off by default")
	}
	t.Setenv("LAMP_APP_PLUGIN_INVENTORY", "true")
	if _, err := pluginCallerVerifier(); err == nil {
		t.Fatal("inventory enabled without verification keys")
	}
	keys := map[string]ed25519.PrivateKey{}
	var jwks []map[string]string
	for _, role := range []string{identity.Gateway, identity.Runtime} {
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		keys[role] = key
		jwks = append(jwks, map[string]string{"kid": role, "iss": "spiffe://lamp/svc/" + role, "kty": "OKP", "crv": "Ed25519", "x": base64.RawURLEncoding.EncodeToString(pub)})
	}
	raw, _ := json.Marshal(map[string]any{"keys": jwks})
	t.Setenv("LAMP_IDENTITY_JWKS", string(raw))
	verify, err := pluginCallerVerifier()
	if err != nil {
		t.Fatal(err)
	}
	issue := func(role, audience string) string {
		a, err := identity.NewAuthority(role, role, keys[role], raw)
		if err != nil {
			t.Fatal(err)
		}
		token, err := a.MintWorkload(audience)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	if _, err := identity.LoadAuthority(identity.App); err == nil || !strings.Contains(err.Error(), "unknown workload role") {
		t.Fatal("app became a signing role")
	}
	const path = "/internal/v1/plugins"
	valid := issue(identity.Gateway, identity.App)
	for _, enabled := range []bool{false, true} {
		c := app.Config{GatewayURL: "http://127.0.0.1", ViewDir: t.TempDir(), Plugins: plugin.NewRegistry()}
		if err := c.Plugins.Register(plugin.Base{Name: "other.slot", Slot: plugin.SlotProvider}, nil); err != nil {
			t.Fatal(err)
		}
		if enabled {
			c.VerifyPluginCaller = verify
		}
		bff, err := app.Open(t.Context(), c)
		if err != nil {
			t.Fatal(err)
		}
		defer bff.Close()
		fetch := func(raw string, extra http.Header, want int) {
			t.Helper()
			req := httptest.NewRequest(http.MethodGet, path, nil)
			if raw != "" {
				req.Header.Set("Authorization", "Bearer "+raw)
			}
			for name, values := range extra {
				for _, v := range values {
					req.Header.Add(name, v)
				}
			}
			rec := httptest.NewRecorder()
			bff.ServeHTTP(rec, req)
			if rec.Code != want {
				t.Fatalf("status %d, want %d", rec.Code, want)
			}
			if want != 200 {
				if strings.Contains(rec.Body.String(), "bff.") {
					t.Fatal("leaked plugin inventory")
				}
				return
			}
			var result struct {
				Plugins []plugin.Descriptor `json:"plugins"`
			}
			if rec.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(rec.Body.Bytes(), &result) != nil || len(result.Plugins) < 3 {
				t.Fatal("invalid BFF inventory")
			}
			for _, d := range result.Plugins {
				if d.Kind != plugin.SlotBFFEnricher || d.Health != "healthy" {
					t.Fatalf("unexpected plugin %+v", d)
				}
			}
		}
		if !enabled {
			fetch(valid, nil, 404)
			continue
		}
		fetch("", nil, 401)
		fetch(issue(identity.Runtime, identity.App), nil, 401)
		fetch(issue(identity.Gateway, identity.Runtime), nil, 401)
		fetch(valid, http.Header{"Authorization": {"Bearer other"}}, 401)
		fetch(valid, http.Header{"X-Lamp-App-Key": {"mixed"}}, 401)
		fetch(valid, nil, 200)
	}
}
