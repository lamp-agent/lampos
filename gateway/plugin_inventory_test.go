package gateway

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/plugin"
)

func TestPluginGatewayReadsSignedBFFInventory(t *testing.T) {
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := json.Marshal(map[string]any{"keys": []map[string]string{{"kty": "OKP", "crv": "Ed25519", "kid": "front", "x": base64.RawURLEncoding.EncodeToString(pub), "iss": "spiffe://lamp/svc/gateway"}}})
	if err != nil {
		t.Fatal(err)
	}
	authority, err := identity.NewAuthority(identity.Gateway, "front", private, keys)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := identity.NewWorkloadVerifier(identity.App, keys)
	if err != nil {
		t.Fatal(err)
	}
	s := &service{roles: Roles{Gateway: true}, access: &access{userAuthority: authority}}
	s.config.authorities = map[string]*identity.Authority{identity.Gateway: authority}
	front := httptest.NewUnstartedServer(nil)
	defer front.Close()
	bff, err := app.Open(t.Context(), app.Config{ViewDir: t.TempDir(), GatewayURL: "http://" + front.Listener.Addr().String(), VerifyPluginCaller: func(raw string) error {
		_, e := verifier.VerifyWorkload(raw, identity.Gateway)
		return e
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer bff.Close()
	cardHost := httptest.NewServer(bff)
	defer cardHost.Close()
	s.config.AppPluginURL = cardHost.URL
	got, err := s.remoteAppInventory(t.Context())
	if err != nil || !slices.ContainsFunc(got, func(d plugin.Descriptor) bool { return d.ID == "bff.tool" && d.Health == "healthy" }) {
		t.Fatal("missing live application plugins", err)
	}
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Cookie") != "" || r.Header.Get("X-Lamp-App-Key") != "" {
			t.Error("forwarded unrelated credentials")
		}
		http.Redirect(w, r, cardHost.URL+"/internal/v1/plugins", http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	s.config.AppPluginURL = redirect.URL
	if _, err = s.remoteAppInventory(t.Context()); err == nil {
		t.Fatal("workload client accepted redirect")
	}
}

func TestPluginRuntimeRejectsUnusableRegistrations(t *testing.T) {
	for _, slot := range []plugin.Kind{plugin.SlotBFFEnricher, plugin.SlotSandboxDriver, plugin.SlotTriggerAdapter, plugin.SlotProvider, plugin.SlotToolAndPack, plugin.SlotHarnessMiddleware} {
		r := plugin.NewRegistry()
		if err := r.Register(plugin.Base{Name: "metadata.only", Slot: slot}, nil); err != nil {
			t.Fatal(err)
		}
		if err := validateRuntimeSlots(r); err == nil {
			t.Errorf("accepted unusable registration %s", slot)
		}
	}
}
