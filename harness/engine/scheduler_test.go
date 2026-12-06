package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/providers"
)

func TestQueuesRunParentsIndependentlyWithGlobalLimits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5 * time.Second)
	defer cancel()
	started := make(chan string, 8)
	release := map[string]chan struct{}{"a1": make(chan struct{}), "a2": make(chan struct{}), "b1": make(chan struct{}), "b2": make(chan struct{})}
	model := scriptModel{next: func(c context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
			task := r.Messages[len(r.Messages) - 1].Parts[0].Text
			started<-task
			select {
			case <-release[task]:
				return finish(emit)
			case <-c.Done():
				return c.Err()
			}
		}}
	h, a := setup(t, Config{MaxWorkers: 2, QueueCapacity: 2, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return model, nil
		}})
	_, b, err := h.cfg.Store.EnsureDot(ctx, api.Scope{TenantID: "another", UserID: a.Owner.UserID})
	if err != nil {
		t.Fatal(err)
	}
	origin := func(s *harness.Session) harness.SessionEvent {
		t.Helper()
		e, err := h.append(ctx, s, harness.SessionEvent{Role: api.User, Modality: api.Text, Text: "delegate"})
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	ae, be := origin(&a), origin(&b)
	submit := func(s harness.Session, e harness.SessionEvent, task string) {
		t.Helper()
		if _, err := h.Spawn(ctx, s, e, SpawnRequest{Task: task, Mode: harness.Queued}); err != nil {
			t.Fatal(err)
		}
	}
	wait := func(want string) {
		t.Helper()
		select {
		case got:=<-started:
			if got != want {
				t.Fatalf("got %q, want %q", got, want)
			}
		case <-ctx.Done():
			t.Fatalf("worker %s blocked", want)
		}
	}
	submit(a, ae, "a1")
	wait("a1")
	submit(a, ae, "a2")
	submit(b, be, "b1")
	wait("b1")
	submit(b, be, "b2")
	for _, mode := range []harness.DispatchMode{harness.Immediate, harness.Queued} {
		if _, err := h.Spawn(ctx, a, ae, SpawnRequest{Task: "overflow", Mode: mode}); !errors.Is(err, api.ErrConflict) {
			t.Fatal(mode, err)
		}
	}
	close(release["b1"])
	wait("b2")
	close(release["a1"])
	wait("a2")
	close(release["a2"])
	close(release["b2"])
}
