package engine

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type pulseOnlyStore struct {
	Store
	t *testing.T
}

func (db pulseOnlyStore) Recall(context.Context, api.Scope, string) (harness.Window, error) {
	db.t.Error("a personal subscription cannot read conversation history")
	return harness.Window{}, api.ErrForbidden
}

func TestPersonalPulseHasNoAmbientAuthority(t *testing.T) {
	for _, tc := range []struct {
		name   string
		origin string
		offer  string
		want   store.RunStatus
	}{
		{"event", store.OriginProactiveEventBatch, "", store.RunCompleted},
		{"timer", store.OriginProactiveCron, "", store.RunCompleted},
		{"unoffered", store.OriginProactiveEventBatch, "inspect", store.RunFailed},
		{"script", store.OriginProactiveCron, "run_tool_script", store.RunFailed},
		{"silent", store.OriginProactiveEventBatch, suppressProactive, store.RunCompletedSuppressed},
		{"blank", store.OriginProactiveCron, "", store.RunFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := store.NewMemory()
			f := &fixtures{}
			const private = "previous conversation outside the subscription"
			invoked := 0
			model := scriptModel{next: func(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				invoked++
				if len(req.Tools) != 1 || req.Tools[0].Name != suppressProactive {
					t.Fatalf("unexpected tool set: %d", len(req.Tools))
				}
				raw, _ := json.Marshal(req.Messages)
				if strings.Contains(string(raw), private) || !strings.Contains(string(raw), "daily briefing") {
					t.Fatal("analysis context is not limited to subscription")
				}
				if tc.origin == store.OriginProactiveEventBatch && (!ifc.Snapshot(ctx).IsTainted || !strings.Contains(string(raw), "incoming issue")) {
					t.Fatal("unmarked or missing event payload")
				}
				if tc.name == "blank" {
					return emit(providers.ChatDelta{Text: "  \n", FinishReason: "stop"})
				}
				if tc.offer == "" {
					return finish(emit)
				}
				return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "call-1", Name: tc.offer, Arguments: `{"reason":"nothing new"}`}}, FinishReason: "tool_calls"})
			}}
			first, second, session := durableReplicas(t, db, &controlledRuns{RunStore: db}, f, model)
			for _, replica := range []*DynamicHarness{first, second} {
				replica.cfg.Store = pulseOnlyStore{db, t}
				replica.cfg.Compact = func(context.Context, harness.Session, HarnessProfile) error {
					t.Error("an analysis cannot send private history to a compactor")
					return api.ErrForbidden
				}
			}
			ctx := t.Context()
			err := db.Append(ctx, harness.SessionEvent{ID: uuid(), DotID: session.DotID, Owner: session.Owner, SessionID: session.ID, Role: api.User, Modality: api.Text, Text: private}, 0)
			if err != nil {
				t.Fatal(err)
			}
			input := RunInput{Text: "daily briefing"}
			if tc.origin == store.OriginProactiveEventBatch {
				input.Events = json.RawMessage(`[{"body":"incoming issue"}]`)
			}
			body, _ := json.Marshal(input)
			_, err = db.CreateRun(ctx, store.Run{ID: uuid(), Owner: session.Owner, SessionID: session.ID, Origin: tc.origin, Input: body, Overrides: json.RawMessage(`{}`), Mode: "immediate"})
			if err != nil {
				t.Fatal(err)
			}
			run := claimStepTest(t, db, "A")
			run, err = first.ExecuteRunStep(ctx, run)
			if err != nil || run.Status != store.RunRunning {
				t.Fatalf("initial checkpoint status=%s err=%v", run.Status, err)
			}
			if err = db.ReleaseRunLease(ctx, run); err != nil {
				t.Fatal(err)
			}
			run = claimStepTest(t, db, "B")
			for range 4 {
				run, err = second.ExecuteRunStep(ctx, run)
				if err != nil {
					t.Fatal(err)
				}
				if run.Status != store.RunRunning {
					break
				}
			}
			if run.Status != tc.want || f.ops.Load() != 0 || invoked != 1 {
				t.Fatalf("terminal=%s error=%q calls=%d dispatched=%d", run.Status, run.LastError, invoked, f.ops.Load())
			}
			events, err := db.History(ctx, session.Owner, session.ID, 1, 10)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == store.RunCompleted {
				if len(events) != 1 || events[0].Text != "done" {
					t.Fatal("missing final result")
				}
				if tc.origin == store.OriginProactiveEventBatch && events[0].DataSource(session) != "derived_answer" {
					t.Fatal("published analysis lost provenance")
				}
			} else if len(events) != 0 {
				t.Fatal("private analysis published to history")
			}
		})
	}
}
