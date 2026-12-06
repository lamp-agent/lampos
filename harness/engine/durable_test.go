package engine

import (
	"context"
	"errors"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
	"sync/atomic"
	"testing"
	"time"
)

func TestDurableWorkerUsesStableInputAndSpawnIdentity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	repo := store.NewMemory()
	var steps atomic.Int32
	model := scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		steps.Add(1)
		return finish(emit)
	}}
	h, err := NewProfileFixture(Config{Store: repo, Durable: repo, RunPollInterval: 10 * time.Millisecond, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return model, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	o := api.Scope{TenantID: "durable", UserID: "owner"}
	_, parent, err := repo.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	origin, err := h.append(ctx, &parent, harness.SessionEvent{Role: api.User, Modality: api.Text, Text: "delegate"})
	if err != nil {
		t.Fatal(err)
	}
	req := SpawnRequest{Task: "work", Mode: harness.Queued, OperationID: "tool-call-1", Overrides: RunOverrides{ToolNames: []string{}}}
	child, err := h.Spawn(ctx, parent, origin, req)
	if err != nil {
		t.Fatal(err)
	}
	retry, err := h.Spawn(ctx, parent, origin, req)
	if err != nil || retry.ID != child.ID {
		t.Fatal("spawn retry", retry, err)
	}
	runID := dispatchID("delegated-run", child.ID)
	for {
		r, err := repo.GetRun(ctx, o, runID)
		if err != nil {
			t.Fatal(err)
		}
		if r.Status == store.RunCompleted {
			if r.DelegationKind != "spawn_subagent" {
				t.Fatalf("incorrect worker delegation kind %q", r.DelegationKind)
			}
			break
		}
		if r.Status != store.RunRunning && r.Status != store.RunQueued {
			t.Fatalf("unexpected child run: %+v", r)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	w, err := repo.Recall(ctx, o, child.ID)
	if err != nil || steps.Load() != 1 || len(w.Events) != 2 || w.Events[0].ID != dispatchID("run-event", runID, "1", "0") ||
		w.Events[0].Role != api.User || w.Events[0].Text != req.Task {
		t.Fatal(w, steps.Load(), err)
	}
	if _, err := h.SubmitRun(ctx, o, child.ID, "follow", TurnInput{Text: "follow", Overrides: RunOverrides{ToolNames: []string{"read_artifact"}}}); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("follow-up widened the original worker grant: %v", err)
	}
}
