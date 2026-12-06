package enrichers

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/app/stream"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

type deadlineBusinessRPC struct{ remaining chan time.Duration }

func (b deadlineBusinessRPC) Lookup(ctx context.Context, _ BusinessQuery) (BusinessCard, error) {
	deadline, _ := ctx.Deadline()
	b.remaining <- time.Until(deadline)
	<-ctx.Done()
	return BusinessCard{}, ctx.Err()
}
func TestDefconBoundsCardRPCAndReturnsFallback(t *testing.T) {
	c, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restore)
	if err = c.Override(t.Context(), defcon.CoreSurvival); err != nil {
		t.Fatal(err)
	}
	b := deadlineBusinessRPC{make(chan time.Duration, 1)}
	r, err := New("http://127.0.0.1", http.DefaultClient, b, Limits{Timeout: time.Second * 4})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	done := make(chan *UICardPayload, 1)
	if !r.TrySubmit(t.Context(), stream.ParsedTag{Kind: "card", Type: "entity-detail", Ref: "sku_1"}, testSession, func(p *UICardPayload) { done <- p }) {
		t.Fatal("slot rejected")
	}
	select {
	case card := <-done:
		if card.ComponentType != "fallback" {
			t.Fatal(card)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("card blocked")
	}
	select {
	case remaining := <-b.remaining:
		if remaining > 100*time.Millisecond {
			t.Fatalf("business deadline %s", remaining)
		}
	default:
		t.Fatal("RPC was never invoked")
	}
}
