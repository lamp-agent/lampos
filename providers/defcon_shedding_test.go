package providers

import (
	"context"
	"testing"

	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

func TestDefconEconomyRouteOnlyForUnpinnedDialog(t *testing.T) {
	cfg := config()
	cfg.DegradedModelRole = Economy
	cfg.Routes[Economy] = []string{"b"}
	r, err := NewRegistry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	clients := map[string]ChatProvider{}
	for _, name := range []string{"a", "b"} {
		clients[name] = scriptedStream{stream: func(_ context.Context, emit func(ChatDelta) error) error { return emit(ChatDelta{Text: name}) }}
	}
	c, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restore)
	for _, tc := range []struct {
		level       defcon.Level
		role        Role
		model, want string
	}{
		{defcon.ShedLuxury, DotChat, "", "a"}, {defcon.CoreSurvival, DotChat, "", "b"}, {defcon.CoreSurvival, DotChat, "pinned", "a"}, {defcon.CoreSurvival, Judge, "", "a"}, {defcon.Normal, DotChat, "", "a"},
	} {
		if err := c.Override(t.Context(), tc.level); err != nil {
			t.Fatal(err)
		}
		p, err := r.ChatFor(tc.role, clients)
		if err != nil {
			t.Fatal(err)
		}
		var got string
		err = p.Stream(t.Context(), ChatRequest{Model: tc.model}, func(d ChatDelta) error { got += d.Text; return nil })
		if err != nil || got != tc.want {
			t.Fatal(tc, got, err)
		}
	}
}
