package hands

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/plugin"
)

func TestDriverInventoryRequiresCurrentStatusAuthority(t *testing.T) {
	keys := testAuthorities(t)
	status, _ := wire.DesktopPermission("status")
	s := fixture(t, NewMock(), Config{})
	handler, err := s.SignedHandler(keys[identity.Computerd], func(ctx context.Context, o api.Scope, a identity.Actor) error {
		if o != alice || a.SessionID != "session" || a.AgentID != api.DefaultAgentID || a.AgentVersion != 2 || identity.ManualControlScope(ctx) != status {
			return api.ErrForbidden
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(handler)
	defer srv.Close()
	client, err := wire.NewSignedClient(srv.URL, func(_ context.Context, o api.Scope, sid string, h http.Header) error {
		passport, err := keys[identity.Gateway].MintUserControl(o, sid, api.DefaultAgentID, 2, []string{status})
		if err != nil {
			return err
		}
		token, err := keys[identity.Gateway].MintWorkload(identity.Computerd)
		if err != nil {
			return err
		}
		h.Set("Authorization", "Bearer "+token)
		h.Set(wire.SessionHeader, base64.RawURLEncoding.EncodeToString([]byte(sid)))
		h.Set(identity.PassportHeader, passport)
		return nil
	}, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	b, err := client.PluginDescriptors(t.Context(), alice, "session", api.DefaultAgentID, 2)
	var list []plugin.Descriptor
	if err != nil || json.Unmarshal(b, &list) != nil || len(list) != 1 || list[0].ID != "sandbox.mock" || list[0].Health != "healthy" {
		t.Fatal(string(b), err)
	}
	if _, err = client.PluginDescriptors(t.Context(), bob, "session", api.DefaultAgentID, 2); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("wrong owner", err)
	}
	if _, err = client.PluginDescriptors(t.Context(), alice, "session", api.DefaultAgentID, 1); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("wrong revision", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.desks) != 0 {
		t.Fatal("inventory woke the desktop")
	}
}

type brokenStatusDriver struct {
	*Mock
	plugin.Base
}

func (*brokenStatusDriver) State(context.Context, Resource) (string, error) { panic("boom") }

func TestLocalDriverPanicsAreContained(t *testing.T) {
	d := &brokenStatusDriver{NewMock(), plugin.Base{Name: "sandbox.example", Slot: plugin.SlotSandboxDriver}}
	s := fixture(t, d, Config{})
	if _, err := s.Desktop(t.Context(), alice, wire.DesktopRequest{Action: "status"}); !errors.Is(err, plugin.ErrPanic) {
		t.Fatal(err)
	}
	if ds := s.PluginDescriptors(t.Context()); len(ds) != 1 || ds[0].ID != "sandbox.example" {
		t.Fatal(ds)
	}
}
