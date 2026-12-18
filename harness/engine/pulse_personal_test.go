package engine

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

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

type pulseOnlyTools struct {
	*fixtures
	t *testing.T
}

func (r pulseOnlyTools) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	r.t.Error("a personal subscription cannot discover tools")
	return nil, api.ErrForbidden
}

func (r pulseOnlyTools) ListForServers(context.Context, api.Scope, []string) ([]providers.ToolDefinition, error) {
	r.t.Error("a personal subscription cannot contact MCP servers")
	return nil, api.ErrForbidden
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
		{"proposal", store.OriginProactiveEventBatch, proposeOwnerAction, store.RunCompleted},
		{"task", store.OriginProactiveCron, proposeOwnerAction, store.RunCompleted},
		{"mixed", store.OriginProactiveEventBatch, proposeOwnerAction, store.RunFailed},
		{"no-account", store.OriginProactiveCron, proposeOwnerAction, store.RunFailed},
		{"forged-owner", store.OriginProactiveCron, proposeOwnerAction, store.RunFailed},
		{"unoffered", store.OriginProactiveEventBatch, "inspect", store.RunFailed},
		{"remote", store.OriginProactiveEventBatch, "mcp_mail__send", store.RunFailed},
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
				if len(req.Tools) != 2 || req.Tools[0].Name != suppressProactive || req.Tools[1].Name != proposeOwnerAction {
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
				if tc.offer == proposeOwnerAction {
					proposal := providers.ToolCall{ID: "p", Name: proposeOwnerAction, Arguments: `{"title":"Review reply","summary":"New ticket","urgency":"HIGH","action_kind":"connector_action","target_connector":"gmail","target_account_label":"Work","foreground_prompt":"Reply to the customer","draft_preview":{"body":"We are investigating."}}`}
					switch tc.name {
					case "mixed":
						return batch(emit, proposal, call("forged", "inspect", "{}"))
					case "no-account":
						proposal.Arguments = strings.Replace(proposal.Arguments, `"target_account_label":"Work",`, "", 1)
					case "forged-owner":
						proposal.Arguments = strings.Replace(proposal.Arguments, "{", `{"user_id":"other",`, 1)
					case "task":
						proposal.Arguments = `{"title":"Daily report","summary":"Prepare notes","action_kind":"foreground_task","foreground_prompt":"Summarize recent notes","draft_preview":"Meeting outline"}`
					}
					if err := emit(providers.ChatDelta{Text: "private draft", Usage: &providers.Usage{InputTokens: 15, CachedPromptTokens: 2}}); err != nil {
						return err
					}
					return batch(emit, proposal)
				}
				return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "call-1", Name: tc.offer, Arguments: `{"reason":"nothing new"}`}}, FinishReason: "tool_calls"})
			}}
			first, second, session := durableReplicas(t, db, &controlledRuns{RunStore: db}, f, model)
			for _, replica := range []*DynamicHarness{first, second} {
				replica.cfg.Store = pulseOnlyStore{db, t}
				replica.cfg.Tools = pulseOnlyTools{f, t}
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
				input.Events = json.RawMessage(`[{"external_event_id":"issue-1","payload":{"body":"incoming issue","external_event_id":"forged"}}]`)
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
			items, err := db.ListInbox(ctx, session.Owner, "", 10)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want != store.RunCompleted {
				if len(items) != 0 || len(events) != 0 {
					t.Fatal("failed or suppressed run published to history or inbox")
				}
				return
			}
			if len(items) != 1 || items[0].SourceRunID != run.ID || items[0].SessionID != session.ID ||
				items[0].AgentID != session.AgentID || items[0].AgentVersion != session.AgentVersion {
				t.Fatal("missing or misattributed inbox item")
			}
			item := items[0]
			if tc.origin == store.OriginProactiveEventBatch && (!run.TaintState.IsTainted || !slices.Equal(item.SourceEvents, []string{"issue-1"})) {
				t.Fatal("event provenance was lost or included private data")
			}
			if tc.offer == proposeOwnerAction {
				journal, err := db.ListRunEvents(ctx, session.Owner, session.ID, 0, 100)
				if err != nil {
					t.Fatal(err)
				}
				for _, e := range journal {
					if strings.Contains(string(e.Data), "private draft") || strings.Contains(string(e.Data), item.ForegroundPrompt) {
						t.Fatal("private proposal leaked to the session journal")
					}
				}
				hash, err := api.InboxActionHash(session.Owner, item)
				if err != nil || item.Status != api.InboxPendingApproval || item.ActionHash != hash || item.ApprovalRunID != "" ||
					item.ExpiresAt.Sub(item.CreatedAt) != 72*time.Hour || len(events) != 0 || run.CachedPromptTokens != 2 {
					t.Fatal("proposal was not privately committed with its approval scope and usage")
				}
				if tc.name == "proposal" && (item.ActionKind != "connector_action" || item.TargetConnector != "gmail" ||
					item.TargetAccountLabel != "Work" || item.ForegroundPrompt != "Reply to the customer" || item.Urgency != "HIGH" ||
					string(item.DraftPayload) != `{"body":"We are investigating."}`) {
					t.Fatal("connector scope or draft changed")
				}
				if tc.name == "task" && (item.Urgency != "NORMAL" || string(item.DraftPayload) != `{"text":"Meeting outline"}`) {
					t.Fatal("missing draft text or default urgency")
				}
			} else {
				if item.Status != api.InboxInfoOnly || item.Summary != "done" || item.ActionHash != "" {
					t.Fatal("missing or actionable report")
				}
				if len(events) != 1 || events[0].Text != "done" {
					t.Fatal("missing final result")
				}
				if tc.origin == store.OriginProactiveEventBatch && events[0].DataSource(session) != "derived_answer" {
					t.Fatal("published analysis lost provenance")
				}
			}
		})
	}
}
