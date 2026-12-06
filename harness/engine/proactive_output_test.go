package engine

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestScheduledWatchPublishesOnlyActionableOutput(t *testing.T) {
	for _, silent := range []bool{true, false} {
		name := "actionable"
		if silent {
			name = "silent"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			db := store.NewMemory()
			model := scriptModel{next: func(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				if !silent {
					return finish(emit)
				}
				// Even an eager provider may stream a draft before deciding to suppress.
				if err := emit(providers.ChatDelta{Text: "private draft"}); err != nil {
					return err
				}
				return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "silence", Name: suppressProactive, Arguments: `{"reason":"no change"}`}}, FinishReason: "tool_calls"})
			}}
			h, _, _ := durableReplicas(t, db, &controlledRuns{RunStore: db}, &fixtures{}, model)
			owner := api.Scope{TenantID: "app.im", UserID: "room"}
			r, err := h.SubmitExternalMessage(ctx, store.ExternalMessage{AppID: "im", AgentID: "dot-default", Owner: owner, ExternalSessionKey: "feed", ExternalMessageID: "watch", UpsertSession: true, DeliveryMode: store.IngestOnly, Participant: api.Participant{ActorID: "reader", DisplayName: "Reader", ActorType: "HUMAN"}}, TurnInput{Text: "watch for changes"})
			if err != nil {
				t.Fatal(err)
			}
			var hooks []wire.Event
			db.SetWebhookCapture(func(e wire.Event) { hooks = append(hooks, e) })
			_, err = db.CreateRun(ctx, store.Run{ID: uuid(), Owner: owner, SessionID: r.SessionID, Origin: store.OriginProactiveCron, Input: json.RawMessage(`{"Text":"check feed"}`), Overrides: json.RawMessage(`{}`), Mode: "immediate"})
			if err != nil {
				t.Fatal(err)
			}
			run := claimStepTest(t, db, "worker")
			for range 6 {
				run, err = h.ExecuteRunStep(ctx, run)
				if err != nil {
					t.Fatal(err)
				}
				if run.Status != store.RunRunning {
					break
				}
			}
			history, err := db.History(ctx, owner, r.SessionID, 0, 100)
			if err != nil {
				t.Fatal(err)
			}
			if silent {
				if run.Status != store.RunCompletedSuppressed || len(history) != 1 || len(hooks) != 0 {
					t.Fatalf("suppression status=%s error=%q history=%d hooks=%d", run.Status, run.LastError, len(history), len(hooks))
				}
			} else if run.Status != store.RunCompleted || len(history) != 2 || history[1].Text != "done" || len(hooks) != 1 || hooks[0].Type != "proactive.message" {
				t.Fatalf("publication status=%s error=%q history=%d hooks=%v", run.Status, run.LastError, len(history), hooks)
			}
		})
	}
}
