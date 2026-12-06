package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// Simulate a reply lost after the scheduler transaction committed.
type reminderFixture struct {
	pulse.Control
	attempts int
	key      string
	caller   pulse.Caller
}

func (f *reminderFixture) Create(_ context.Context, c pulse.Caller, s pulse.Spec) (pulse.Trigger, error) {
	f.attempts++
	if f.key == "" {
		f.key = s.OperationID
		f.caller = c
		return pulse.Trigger{}, errors.New("lost response")
	}
	if s.OperationID != f.key || s.Kind != pulse.OneShot || c.Fence == nil || c.Fence.RunID != f.caller.Fence.RunID || c.Fence.Epoch != f.caller.Fence.Epoch+1 || c.Owner != f.caller.Owner || c.ActorID != c.Owner.UserID || c.ActorType != "HUMAN" {
		return pulse.Trigger{}, api.ErrForbidden
	}
	return pulse.Trigger{Spec: s, ID: "receipt-1", Revision: 1, Status: "ACTIVE"}, nil
}

func TestWakeupToolsResumeFromCommittedCheckpoint(t *testing.T) {
	for _, mode := range []string{"sleep", "reminder"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			at := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
			args := map[string]string{"mode": mode, "wake_at": at}
			if mode == "reminder" {
				args["instruction"] = "send update"
			}
			raw, _ := json.Marshal(args)
			calls := 0
			model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				calls++
				if calls == 1 {
					if !slices.ContainsFunc(r.Tools, func(d providers.ToolDefinition) bool { return d.Name == "schedule_wakeup" }) {
						t.Fatal("missing tool")
					}
					return batch(emit, call("timer", "schedule_wakeup", string(raw)))
				}
				last := r.Messages[len(r.Messages)-1]
				want := "receipt-1"
				if mode == "sleep" {
					want = at
				}
				if last.Role != api.Tool || last.ToolCallID != "timer" || !strings.Contains(last.Parts[0].Text, want) {
					t.Fatalf("lost tool result: %+v", last)
				}
				return finish(emit)
			}}
			control := &reminderFixture{}
			h, session := setup(t, Config{Wakeups: control, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
			repo := h.cfg.Store.(*store.Memory)
			h.cfg.Durable = readyJobRuns{RunStore: repo}
			created, err := repo.CreateRun(ctx, store.Run{ID: uuid(), Owner: session.Owner, SessionID: session.ID, Input: json.RawMessage(`{"Text":"schedule a timer"}`)})
			if err != nil {
				t.Fatal(err)
			}
			first, err := repo.ClaimRun(ctx, "before", time.Minute)
			if err != nil || first == nil {
				t.Fatal(err)
			}
			r := *first
			for i := 0; r.Status == store.RunRunning && i < 12; i++ {
				r, err = h.ExecuteRunStep(ctx, r)
				if err != nil {
					t.Fatal(err)
				}
			}
			if r.Status != store.RunWaitingTimer || r.LeaseOwner != "" || calls != 1 {
				t.Fatalf("expected parked run, got %s, calls=%d", r.Status, calls)
			}
			next, err := repo.ClaimRun(ctx, "after", time.Minute)
			if err != nil || next == nil || next.ID != created.ID || next.LeaseEpoch != 2 {
				t.Fatal(next, err)
			}
			cfg := h.cfg
			cfg.Durable = nil
			other, err := NewProfileFixture(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer other.Close()
			other.cfg.Durable = repo
			r = *next
			for i := 0; r.Status == store.RunRunning && i < 12; i++ {
				r, err = other.ExecuteRunStep(ctx, r)
				if err != nil {
					t.Fatal(err)
				}
			}
			if r.Status != store.RunCompleted || calls != 2 || mode == "reminder" && (control.attempts != 2 || control.key == "") || mode == "sleep" && control.attempts != 0 {
				t.Fatalf("run=%s last=%q model=%d RPC=%d", r.Status, r.LastError, calls, control.attempts)
			}
		})
	}
}
