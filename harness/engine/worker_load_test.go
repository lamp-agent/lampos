package engine

import (
	"context"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestWorkerLoadFollowsClaimAndDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	repo := store.NewMemory()
	started, release := make(chan struct{}), make(chan struct{})
	model := scriptModel{next: func(work context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		close(started)
		select {
		case <-release:
			return finish(emit)
		case <-work.Done():
			return work.Err()
		}
	}}
	h, err := NewProfileFixture(Config{Store: repo, Durable: repo, MaxWorkers: 1, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return model, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	owner := api.Scope{TenantID: "worker-load", UserID: "owner"}
	_, session, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	check := func(active, capacity int) {
		t.Helper()
		if a, c := h.WorkerLoad(); a != active || c != capacity {
			t.Fatalf("worker load = %d/%d, want %d/%d", a, c, active, capacity)
		}
	}
	check(0, 1)
	if _, err := h.SubmitRun(ctx, owner, session.ID, "load", TurnInput{Text: "review"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	check(1, 1)
	close(release)
	for {
		if n, _ := h.WorkerLoad(); n == 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	check(0, 1)
	if err := h.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	check(0, 0)
}
