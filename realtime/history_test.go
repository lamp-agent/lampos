package realtime

import (
	"context"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

type captureProvider struct {
	opened  bool
	options providers.RealtimeOptions
}

func (p *captureProvider) Open(ctx context.Context, opts providers.RealtimeOptions) (providers.RealtimeSession, error) {
	p.opened = true
	p.options = opts
	return providers.Loopback{}.Open(ctx, opts)
}

type primaryHistory struct {
	owner        api.Scope
	dot, session string
	reads        int
}

func (h *primaryHistory) PrimaryHistory(_ context.Context, owner api.Scope, dot, session string) ([]providers.Message, error) {
	h.reads++
	if owner != h.owner || dot != h.dot || session != h.session {
		return nil, api.ErrForbidden
	}
	return []providers.Message{{Role: api.User, Parts: []providers.Part{{Text: "previous turn"}}}}, nil
}

func TestOpenCallSeedsOnlyAuthorizedPrimaryContext(t *testing.T) {
	owner := api.Scope{TenantID: "t", UserID: "u"}
	room := Room{ID: "call", DotID: "dot", PrimarySessionID: "primary", Owner: owner, Mode: providers.Voice}
	history := &primaryHistory{owner: owner, dot: "dot", session: "primary"}
	opts := providers.RealtimeOptions{Context: []providers.Message{{Parts: []providers.Part{{Text: "outside context"}}}}}
	provider := &captureProvider{}
	ctx := context.Background()

	s, err := OpenCall(ctx, room, false, history, provider, opts)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	if !provider.opened || history.reads != 0 || len(provider.options.Context) != 0 {
		t.Fatal("disabled call sync included context")
	}

	s, err = OpenCall(ctx, room, true, history, provider, opts)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	if history.reads != 1 || len(provider.options.Context) != 1 || provider.options.Context[0].Parts[0].Text != "previous turn" {
		t.Fatal("primary history not forwarded")
	}

	room.Owner.TenantID = "other"
	provider.opened = false
	if _, err := OpenCall(ctx, room, true, history, provider, opts); !errors.Is(err, api.ErrForbidden) || provider.opened {
		t.Fatalf("unauthorized call reached provider: %v", err)
	}
}
