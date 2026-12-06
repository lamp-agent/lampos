package engine

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/providers"
)

func TestMemoryConsolidationUsesFencedMaintenanceRun(t *testing.T) {
	controller, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(controller)
	if err != nil {
		t.Fatal(err)
	}
	defer restore()
	for _, tc := range []struct {
		name       string
		level      defcon.Level
		callback   error
		wantCalls  int
		wantStatus store.RunStatus
	}{
		{"completes", defcon.ShedLuxury, nil, 1, store.RunCompleted},
		{"parks at start", defcon.CoreSurvival, nil, 0, store.RunWaitingTimer},
		{"parks on concurrent escalation", defcon.ShedLuxury, memory.ErrConsolidationPaused, 1, store.RunWaitingTimer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			if err := controller.Override(ctx, defcon.Normal); err != nil {
				t.Fatal(err)
			}
			var calls int
			var active store.Run
			h, s := setup(t, Config{
				Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
					t.Fatal("memory consolidation invoked a model")
					return nil, nil
				},
				ConsolidateMemory: func(_ context.Context, run store.Run, session harness.Session, profile HarnessProfile) error {
					calls++
					if run.ID != active.ID || run.LeaseEpoch != active.LeaseEpoch || run.LeaseOwner != active.LeaseOwner ||
						session.Owner != active.Owner || session.ID != active.SessionID || session.AgentID != profile.AgentID {
						t.Fatal("missing scope or lease fence")
					}
					return tc.callback
				},
			})
			db := h.cfg.Store.(*store.Memory)
			h.cfg.Durable = db
			input := store.Run{Owner: s.Owner, DotID: s.DotID, SessionID: s.ID, Origin: store.OriginMemoryWeave,
				Kind: store.KindMemoryWeave, Input: json.RawMessage(`{"consolidate_memory":true}`)}
			job, err := db.CreateRun(ctx, input)
			if err != nil {
				t.Fatal(err)
			}
			claimed, err := db.ClaimRun(ctx, "worker", 2*time.Minute)
			if err != nil || claimed == nil || claimed.ID != job.ID {
				t.Fatal(claimed, err)
			}
			active = *claimed
			if err := controller.Override(ctx, tc.level); err != nil {
				t.Fatal(err)
			}
			done, err := h.ExecuteRunStep(ctx, active)
			if err != nil || done.Status != tc.wantStatus || calls != tc.wantCalls {
				t.Fatalf("status %s, calls %d, error %v", done.Status, calls, err)
			}
			history, err := db.History(ctx, s.Owner, s.ID, 0, 10)
			if err != nil || len(history) != 0 {
				t.Fatalf("maintenance changed chat history, events %d, error %v", len(history), err)
			}
		})
	}
}
