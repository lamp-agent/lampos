package hands

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestSpeculativeWakeUsesDedicatedOnlineProbe(t *testing.T) {
	keys := testAuthorities(t)
	q := wire.SpeculativeWakeRequest{SessionID: "session", AgentID: "studio", AgentVersion: 3, HoldMS: 1000}
	runtime := keys[identity.Runtime]
	s := fixture(t, NewMock(), Config{MemoryPressure: func() bool { return false }})
	var checks atomic.Int32
	check := func(ctx context.Context, owner api.Scope, actor identity.Actor) error {
		if identity.ManualControlScope(ctx) != wire.SpeculativeWakeScope || identity.IsLeaseRelease(ctx) ||
			identity.IsCancellationProbe(ctx) || owner != alice || actor.RunID != "" || actor.LeaseEpoch != 0 ||
			actor.SessionID != q.SessionID || actor.AgentID != q.AgentID || actor.AgentVersion != q.AgentVersion {
			t.Error("incorrect speculative wake authority")
			return api.ErrForbidden
		}
		if checks.Add(1) != 1 {
			return api.ErrForbidden
		}
		return nil
	}
	handler, err := s.SignedHandler(keys[identity.Computerd], check)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	client, err := wire.NewSignedClient(server.URL, func(_ context.Context, owner api.Scope, session string, h http.Header) error {
		token, err := runtime.MintWorkload(identity.Computerd)
		if err != nil {
			return err
		}
		grant, err := runtime.MintSpeculativeWake(owner, q)
		if err != nil {
			return err
		}
		h.Set("Authorization", "Bearer "+token)
		h.Set(wire.SessionHeader, base64.RawURLEncoding.EncodeToString([]byte(session)))
		h.Set(identity.PassportHeader, grant)
		return nil
	}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if accepted, err := client.WakeSpeculatively(t.Context(), alice, q); err != nil || !accepted {
		t.Fatal("wake not admitted", err)
	}
	if accepted, err := client.WakeSpeculatively(t.Context(), alice, q); accepted || !errors.Is(err, api.ErrForbidden) || checks.Load() != 2 {
		t.Fatal("hot computer bypassed a revoked grant", err)
	}
}
