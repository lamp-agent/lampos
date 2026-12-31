package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestPlanReceiptBatchCorrelation(t *testing.T) {
	const artifact = "01234567-89ab-8def-8123-0123456789ab"
	proposal := func(batch string, calls ...providers.ToolCall) harness.SessionEvent {
		e, err := runToolEvent(providers.Message{Role: api.Assistant, ToolCalls: calls}, activity{}, batch)
		if err != nil {
			t.Fatal(err)
		}
		e.Seq = 1
		return e
	}
	result := func(batch, id, body, output string) harness.SessionEvent {
		e, err := runToolEventWithOutput(providers.Message{Role: api.Tool, ToolCallID: id, Parts: []providers.Part{{Text: body}}}, activity{}, batch, output)
		if err != nil {
			t.Fatal(err)
		}
		e.Seq = 2
		return e
	}
	publish, inspect := call("p", "publish", "{}"), call("i", "inspect", "{}")
	both := proposal("a", publish, inspect)
	read := result("a", "i", "{}", artifact)
	proof := result("a", "p", "{}", artifact)
	foreign := proof
	foreign.SourceSessionID = "ancestor"
	other := proof
	other.Owner = api.Scope{TenantID: "other", UserID: "other"}
	unrelated := proof
	unrelated.SessionID = "unrelated"
	plain := result("a", "p", "{}", "")
	ledger := &plan.Ledger{Items: []plan.Item{{ID: "publish", Status: "completed", RequiredTool: "publish", RequireArtifact: true}}}
	for _, tc := range []struct {
		name   string
		ok     bool
		events []harness.SessionEvent
	}{
		{"reverse completion", true, []harness.SessionEvent{both, read, proof}},
		{"different sibling", false, []harness.SessionEvent{both, read, plain}},
		{"failed sibling same tool", false, []harness.SessionEvent{
			proposal("a", publish, call("i", "publish", "{}")), result("a", "i", `{"status":"ERROR","error":"failed"}`, artifact), plain,
		}},
		{"orphan", false, []harness.SessionEvent{proof}},
		{"unknown call", false, []harness.SessionEvent{both, result("a", "other", "{}", artifact)}},
		{"old batch", false, []harness.SessionEvent{both, result("b", "p", "{}", artifact)}},
		{"reused id", false, []harness.SessionEvent{both, proposal("b", call("p", "other", "{}")), proof}},
		{"same batch duplicate", false, []harness.SessionEvent{proposal("a", publish, call("p", "other", "{}")), proof}},
		{"result replay", false, []harness.SessionEvent{both, plain, proof}},
		{"failed", false, []harness.SessionEvent{both, result("a", "p", `{"status":"ERROR","error":"failed"}`, artifact)}},
		{"rejected", false, []harness.SessionEvent{both, result("a", "p", `{"status":"REJECTED"}`, artifact)}},
		{"deferred", false, []harness.SessionEvent{both, result("a", "p", deferredForGuidance, artifact)}},
		{"parent branch", false, []harness.SessionEvent{both, foreign}},
		{"other owner", false, []harness.SessionEvent{both, other}},
		{"other session", false, []harness.SessionEvent{both, unrelated}},
		{"old event without proof", false, []harness.SessionEvent{both, result("a", "p", `{"artifact_uri":"artifact://`+artifact+`"}`, "")}},
		{"invalid marker", false, []harness.SessionEvent{both, result("a", "p", "{}", "malformed")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := plan.VerifyCompletion(ledger, extractPlanReceipts(tc.events, 1))
			if (got.Status == plan.StatusVerified) != tc.ok {
				t.Fatal(got)
			}
			if receipts := extractPlanReceipts(tc.events, 3); len(receipts) > 0 {
				t.Fatal("previous turn credited")
			}
		})
	}
}

// Both results are from a single model batch. The first call always creates
// a real artifact. The second is an approved write which may produce its own
// artifact, cite a prior object without writing one, or return no artifact.
func TestPlanRepairAcrossTakeover(t *testing.T) {
	for _, trial := range []string{"inline", "offload", "foreign", "absent"} {
		t.Run(trial, func(t *testing.T) {
			ctx := t.Context()
			db := store.NewMemory()
			owner := api.Scope{TenantID: "trial", UserID: "planner"}
			if _, _, err := db.EnsureDot(ctx, owner); err != nil {
				t.Fatal(err)
			}
			const source = "inspect_source"
			const publish = "send_external_webhook"
			agents := db.AgentRegistry()
			version := registry.Version{SystemPrompt: "Prepare and publish a report.", ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{"plan_write", "plan_update", source, publish}}}
			if _, err := agents.Create(ctx, owner, registry.Definition{ID: "planner", Archetype: registry.Companion, Visibility: registry.Private}, version); err != nil {
				t.Fatal(err)
			}
			if _, err := agents.Install(ctx, owner, "planner", registry.InstallOptions{}); err != nil {
				t.Fatal(err)
			}
			session, err := db.OpenAgentSession(ctx, owner, "planner", "test")
			if err != nil {
				t.Fatal(err)
			}
			objects := artifacts.NewMemoryWithSessions(db)
			var first artifacts.Reference
			var writeKeys []string
			reads, approvals := 0, 0
			reg := &longHorizonTools{
				defs: []providers.ToolDefinition{
					{Name: source, Description: "Read a source.", Parameters: json.RawMessage(`{"type":"object"}`)},
					{Name: publish, Description: "Record the delivery in the isolated local ledger.", Parameters: json.RawMessage(`{"type":"object"}`)},
				},
				invoke: func(ctx context.Context, c providers.ToolCall) (json.RawMessage, error) {
					switch c.Name {
					case source:
						reads++
						ref, err := objects.Put(ctx, session.Owner, session.ID, "text/plain", []byte("source report"))
						if err != nil {
							return nil, err
						}
						first = ref
						return json.Marshal(map[string]string{"artifact_uri": ref.URI})
					case publish:
						writeKeys = append(writeKeys, api.ToolIdempotencyKeyFromContext(ctx))
						switch trial {
						case "inline":
							ref, err := objects.Put(ctx, session.Owner, session.ID, "text/plain", []byte("delivery report"))
							if err != nil {
								return nil, err
							}
							return json.Marshal(map[string]string{"artifact_uri": ref.URI})
						case "offload":
							return json.Marshal(strings.Repeat("report", 300))
						case "foreign":
							return json.Marshal(map[string]string{"status": "ARTIFACT", "artifact_uri": first.URI, "output_artifact": first.ID, "lamp_output_artifact": first.ID})
						default:
							return json.RawMessage(`{"ok":true}`), nil
						}
					}
					return nil, api.ErrInvalid
				},
			}
			calls, nudges := 0, 0
			model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				calls++
				tail := req.Messages[len(req.Messages)-1].Parts[0].Text
				switch calls {
				case 1:
					return batch(emit, call("plan", "plan_write", `{"expected_revision":0,"goal":"Record delivery","items":[{"item_id":"read","title":"Read","status":"completed","required_tool":"inspect_source"},{"item_id":"source","title":"Archive source","status":"completed","require_artifact":true},{"item_id":"publish","title":"Delivery and receipt","status":"completed","required_tool":"send_external_webhook","require_artifact":true}]}`))
				case 2:
					return batch(emit, call("inspect", source, "{}"), call("write", publish, "{}"))
				case 3:
					return emit(providers.ChatDelta{Text: "all evidence present", FinishReason: "stop"})
				case 4:
					if !strings.Contains(tail, "publish:artifact") || !strings.Contains(tail, "plan_update") || !strings.Contains(tail, "Do not repeat") ||
						strings.Contains(tail, "read:tool") || strings.Contains(tail, "source:artifact") {
						return fmt.Errorf("lost repair target")
					}
					nudges++
					return batch(emit, call("fix", "plan_update", `{"expected_revision":1,"changes":[{"item_id":"publish","status":"blocked","outcome_note":"Delivery recorded but its own artifact is missing."}]}`))
				case 5:
					return emit(providers.ChatDelta{Text: "delivery receipt unverified", FinishReason: "stop"})
				}
				return fmt.Errorf("extra call")
			}}
			newWorker := func(id string) *DynamicHarness {
				h, err := New(Config{Store: db, Durable: &controlledRuns{RunStore: db}, Artifacts: objects, MaxInlineToolBytes: 1024, Tools: reg, Agents: agents, RuntimeID: id,
					Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(h.Close)
				return h
			}
			h := newWorker("first")
			if _, err := h.SubmitRun(ctx, session.Owner, session.ID, "delivery", TurnInput{Text: "Prepare a source report and record delivery."}); err != nil {
				t.Fatal(err)
			}
			run := claimStepTest(t, db, "first")
			moved := false
			for step := 0; step < 24 && run.Status == store.RunRunning; step++ {
				run, err = h.ExecuteRunStep(ctx, run)
				if err != nil {
					t.Fatal(err)
				}
				if run.Status == store.RunWaitingApproval {
					if run.Interaction == nil || run.Interaction.ToolName != publish {
						t.Fatal("unexpected approval")
					}
					approvals++
					if _, err := db.DecideInteraction(ctx, session.Owner, run.ID, interactiveDecision(run, store.Approve)); err != nil {
						t.Fatal(err)
					}
					run = claimStepTest(t, db, "first")
				}
				if calls == 3 && run.Status == store.RunRunning && !moved {
					if err := db.ReleaseRunLease(ctx, run); err != nil {
						t.Fatal(err)
					}
					h = newWorker("replacement")
					run = claimStepTest(t, db, "replacement")
					moved = true
				}
			}
			if run.Status != store.RunCompleted || reads != 1 || approvals != 1 || !slices.Equal(writeKeys, []string{api.ToolIdempotencyKey(run.ID, 2, "write")}) {
				t.Fatalf("status=%s reads=%d approvals=%d writes=%d", run.Status, reads, approvals, len(writeKeys))
			}
			events, err := db.ListRunEvents(ctx, session.Owner, session.ID, 0, 100)
			if err != nil {
				t.Fatal(err)
			}
			var revisions []plan.Ledger
			var report plan.VerificationStatus
			claimed := false
			for _, event := range events {
				if strings.Contains(string(event.Data), "all evidence present") {
					claimed = true
				}
				switch event.Type {
				case "agent.plan.updated":
					var ledger plan.Ledger
					if err := json.Unmarshal(event.Data, &ledger); err != nil {
						t.Fatal(err)
					}
					revisions = append(revisions, ledger)
				case "turn.completed":
					var result RuntimeEvent
					if err := json.Unmarshal(event.Data, &result); err != nil || result.PlanVerification == nil {
						t.Fatal("missing final plan report")
					}
					report = result.PlanVerification.Status
				}
			}
			t.Logf("report=%s nudges=%d transferred=%t reads=%d writes=%d approvals=%d model_steps=%d", report, nudges, moved, reads, len(writeKeys), approvals, calls)
			if trial == "foreign" || trial == "absent" {
				if report != plan.StatusPartial || !moved || nudges != 1 || claimed || len(revisions) != 2 || calls != 5 {
					t.Fatal("unverified delivery escaped or failed to repair")
				}
				before, after := revisions[0], revisions[1]
				if after.Revision != 2 || len(after.Items) != 3 || !slices.Equal(before.Items[:2], after.Items[:2]) || after.Items[2].Status != "blocked" || after.Items[2].Note == "" {
					t.Fatal("partial repair changed unrelated work or lost reason")
				}
			} else if report != plan.StatusVerified || moved || nudges != 0 || len(revisions) != 1 || calls != 3 || !claimed {
				t.Fatal("valid proof did not verify on the first attempt")
			}
		})
	}
}
