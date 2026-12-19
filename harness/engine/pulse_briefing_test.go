package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestBusinessBriefingTakeover(t *testing.T) {
	for _, tc := range []struct {
		name  string
		want  store.RunStatus
		calls int
	}{
		{"publish", store.RunCompleted, 1}, {"silent", store.RunCompletedSuppressed, 1},
		{"forged-tool", store.RunFailed, 1}, {"mixed", store.RunFailed, 1}, {"proposal", store.RunFailed, 1},
		{"no-version", store.RunFailed, 0}, {"agent-actor", store.RunFailed, 0}, {"snapshot", store.RunFailed, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db := store.NewMemory()
			f := &fixtures{}
			calls := 0
			model := scriptModel{next: func(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				calls++
				raw, _ := json.Marshal(q.Messages)
				if !ifc.Snapshot(ctx).IsTainted || len(q.Tools) != 1 || q.Tools[0].Name != suppressProactive ||
					bytes.Contains(raw, []byte("not-for-the-briefing")) || !bytes.Contains(raw, []byte("order-event")) {
					t.Fatal("briefing saw unexpected capabilities or context")
				}
				if tc.name == "publish" {
					return finish(emit)
				}
				suppress := providers.ToolCall{ID: "s", Name: suppressProactive, Arguments: `{"reason":"no change"}`}
				forbidden := providers.ToolCall{ID: "x", Name: "inspect", Arguments: "{}"}
				batch := []providers.ToolCall{suppress}
				if tc.name == "forged-tool" {
					batch = []providers.ToolCall{forbidden}
				}
				if tc.name == "mixed" {
					batch = append(batch, forbidden)
				}
				if tc.name == "proposal" {
					batch = []providers.ToolCall{{ID: "p", Name: proposeOwnerAction, Arguments: `{"title":"Update","summary":"Check issue","action_kind":"foreground_task","foreground_prompt":"Review issue"}`}}
				}
				return emit(providers.ChatDelta{ToolCalls: batch, FinishReason: "tool_calls"})
			}}
			a, b, _ := durableReplicas(t, db, &controlledRuns{RunStore: db}, f, model)
			owner := api.Scope{TenantID: "app.inbox", UserID: "customer"}
			actor := api.Participant{ActorID: "reader", ActorType: "HUMAN", DisplayName: "Reader"}
			r, err := a.SubmitExternalMessage(ctx, store.ExternalMessage{AppID: "inbox", Owner: owner, AgentID: api.DefaultAgentID, ExternalSessionKey: "order-feed", ExternalMessageID: "m1", Participant: actor, DeliveryMode: store.IngestOnly, UpsertSession: true, Topology: "DIRECT"}, TurnInput{Text: "not-for-the-briefing"})
			if err != nil {
				t.Fatal(err)
			}
			in := RunInput{Text: "Summarize any changes.", AnalysisOnly: true, Participant: &actor, Events: json.RawMessage(`[{"payload":{"id":"order-event"}}]`)}
			if tc.name == "agent-actor" {
				actor.ActorType = "AGENT"
			}
			if tc.name == "snapshot" {
				in.SnapshotRevision = 1
			}
			raw, _ := json.Marshal(in)
			_, err = db.CreateRun(ctx, store.Run{ID: uuid(), Owner: owner, SessionID: r.SessionID, Origin: store.OriginProactiveEventBatch, Input: raw})
			if err != nil {
				t.Fatal(err)
			}
			for _, h := range []*DynamicHarness{a, b} {
				h.cfg.Store = pulseOnlyStore{db, t}
			}
			run := claimStepTest(t, db, "admission")
			if tc.name != "no-version" {
				run, err = db.CommitRunStep(ctx, run, store.RunStep{Status: store.RunRunning, Checkpoint: json.RawMessage(`{"checkpoint_version":2,"phase":"STEP_COMMITTED","optional":"preserve"}`)})
				if err != nil {
					t.Fatal(err)
				}
			}
			a.cfg.LegacyCheckpointWrites = true
			run, err = a.ExecuteRunStep(ctx, run)
			if err != nil {
				t.Fatal(err)
			}
			if tc.calls > 0 {
				if run.Status != store.RunRunning || !bytes.Contains(run.Checkpoint, []byte(`"checkpoint_version":2`)) || !bytes.Contains(run.Checkpoint, []byte("preserve")) {
					t.Fatalf("briefing fence lost before takeover: %s %q", run.Status, run.LastError)
				}
				if err = db.ReleaseRunLease(ctx, run); err != nil {
					t.Fatal(err)
				}
				run = claimStepTest(t, db, "takeover")
				run, err = b.ExecuteRunStep(ctx, run)
				if err != nil {
					t.Fatal(err)
				}
			}
			if run.Status != tc.want || calls != tc.calls || f.ops.Load() != 0 {
				t.Fatalf("status=%s calls=%d ops=%d", run.Status, calls, f.ops.Load())
			}
			events, err := db.History(ctx, owner, r.SessionID, r.Seq, 5)
			if err != nil {
				t.Fatal(err)
			}
			if items, err := db.ListInbox(ctx, owner, "", 10); err != nil || len(items) != 0 {
				t.Fatal("a business briefing must stay in the originating room")
			}
			if tc.want == store.RunCompleted {
				if len(events) != 1 || events[0].Text != "done" || !bytes.Contains(events[0].Tool, []byte("derived_answer")) || bytes.Contains(events[0].Tool, []byte("lamp_personal_pulse")) {
					t.Fatal("expected exactly one attributed business briefing")
				}
			} else if len(events) != 0 {
				t.Fatal("unexpected public output")
			}
		})
	}
}

func TestContextModeSessionMemoryProactiveEvent(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	f := &fixtures{}
	owner := api.Scope{TenantID: "personal", UserID: "alice"}
	_, session, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put(ctx, harness.Memory{
		ID:      uuid(),
		Owner:   owner,
		DotID:   session.DotID,
		Scope:   harness.UserGlobal,
		Fact:    "Prefers aisle seats on flight bookings.",
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Put(ctx, harness.Memory{
		ID:      uuid(),
		Owner:   owner,
		DotID:   session.DotID,
		Scope:   harness.UserGlobal,
		Fact:    "Emergency hotel budget is $300 per night.",
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Append(ctx, harness.SessionEvent{
		ID:        "u1",
		Owner:     owner,
		DotID:     session.DotID,
		SessionID: session.ID,
		Seq:       1,
		Role:      api.User,
		Modality:  api.Text,
		Text:      "I am watching my Tokyo flight.",
	}, 0); err != nil {
		t.Fatal(err)
	}

	step := 0
	var sawHistory, sawMemoryContext, sawSearchTool, sawHotelResult bool
	model := scriptModel{next: func(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		step++
		raw, _ := json.Marshal(q.Messages)
		switch step {
		case 1:
			sawHistory = bytes.Contains(raw, []byte("watching my Tokyo flight"))
			sawMemoryContext = bytes.Contains(raw, []byte("memory_context")) && bytes.Contains(raw, []byte("aisle seats"))
			for _, d := range q.Tools {
				if d.Name == "search_memory" {
					sawSearchTool = true
				}
			}
			return emit(providers.ChatDelta{
				ToolCalls:    []providers.ToolCall{{ID: "m1", Name: "search_memory", Arguments: `{"query":"hotel budget"}`}},
				FinishReason: "tool_calls",
			})
		case 2:
			sawHotelResult = bytes.Contains(raw, []byte("$300 per night"))
			return emit(providers.ChatDelta{Text: "Flight gate changed; hotel budget is $300/night.", FinishReason: "stop"})
		default:
			t.Fatalf("unexpected model step %d", step)
			return nil
		}
	}}
	h, _, _ := durableReplicas(t, db, &controlledRuns{RunStore: db}, f, model)
	h.cfg.Memory = db
	in := RunInput{
		Text:        "Notify me about flight updates.",
		ContextMode: pulse.ContextSessionMemory,
		Events:      json.RawMessage(`[{"external_event_id":"ev-1","payload":{"status":"delayed"}}]`),
	}
	rawIn, _ := json.Marshal(in)
	if _, err := db.CreateRun(ctx, store.Run{ID: uuid(), Owner: owner, DotID: session.DotID, SessionID: session.ID, Origin: store.OriginProactiveEventBatch, Input: rawIn}); err != nil {
		t.Fatal(err)
	}
	cur := claimStepTest(t, db, "worker")
	for range 6 {
		cur, err = h.ExecuteRunStep(ctx, cur)
		if err != nil {
			t.Fatal(err)
		}
		if cur.Status == store.RunCompleted || cur.Status == store.RunFailed || cur.Status == store.RunCompletedSuppressed {
			break
		}
	}
	if cur.Status != store.RunCompleted {
		t.Fatalf("expected RunCompleted, got %s (%q)", cur.Status, cur.LastError)
	}
	if !sawHistory || !sawMemoryContext || !sawSearchTool || !sawHotelResult {
		t.Fatalf("missing session memory recall: history=%v memCtx=%v tool=%v hotel=%v", sawHistory, sawMemoryContext, sawSearchTool, sawHotelResult)
	}
	// Ensure private search_memory tool calls did NOT leak into public session history.
	events, err := db.History(ctx, owner, session.ID, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].Role != api.Assistant || !strings.Contains(events[0].Text, "$300/night") {
		t.Fatalf("unexpected public events after SESSION_MEMORY run: %+v", events)
	}
}
