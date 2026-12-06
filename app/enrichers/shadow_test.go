package enrichers

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/app/stream"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
)

func TestShadowCardsNeverStartBusinessOrArtifactRequests(t *testing.T) {
	var hits atomic.Int32
	downstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer downstream.Close()
	business, err := NewHTTPBusinessRPC(downstream.URL+"/lookup", downstream.Client())
	if err != nil {
		t.Fatal(err)
	}
	reg, err := New(downstream.URL, downstream.Client(), business, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	s := testSession
	s.TenantID, s.UserID = "drill_cards", "drill_user"
	scope, err := traffic.ForOwner(s.TenantID, s.UserID)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(time.Now)
	if err != nil {
		t.Fatal(err)
	}
	auth := keys[identity.Gateway]
	g, err := chaos.NewGate(true, auth)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := auth.MintChaosToken(identity.ChaosGrant{Compartment: scope, FaultRules: []string{string(chaos.EnricherStall)}}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := g.Admit(t.Context(), scope, raw)
	if err != nil {
		t.Fatal(err)
	}
	tag := stream.ParsedTag{Kind: "file", Format: "pdf", ID: "fixture"}
	if _, err = reg.Enrich(ctx, tag, s); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timed shadow request: %v", err)
	}
	if _, err = reg.Enrich(ctx, tag, testSession); !errors.Is(err, traffic.ErrChaosOnRealUserForbidden) {
		t.Fatalf("mixed owner: %v", err)
	}
	for _, c := range []context.Context{ctx, t.Context()} {
		for _, ref := range []stream.ParsedTag{tag, {Kind: "card", Type: "entity-detail", Ref: "sku_1"}} {
			card, err := reg.Enrich(c, ref, s)
			if err != nil || card == nil || card.ComponentType != "fallback" {
				t.Fatalf("shadow card=%v err=%v", card, err)
			}
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("downstream reads=%d", hits.Load())
	}
}
