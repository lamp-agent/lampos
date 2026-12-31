package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evaltrace"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestMemoryUsesNestedScript(t *testing.T) {
	for _, mode := range []string{"next-turn", "mid-turn"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			db := store.NewMemory()
			_, s, err := db.EnsureDot(ctx, api.Scope{TenantID: "memory-tests", UserID: "owner"})
			if err != nil {
				t.Fatal(err)
			}
			fact := harness.Memory{ID: uuid(), Owner: s.Owner, DotID: s.DotID, Fact: "orion embargo date is Thursday.", Scope: harness.UserGlobal}
			if err = db.Put(ctx, fact); err != nil {
				t.Fatal(err)
			}
			vm, err := codemode.New(codemode.Limits{Timeout: 5 * time.Second})
			if err != nil {
				t.Fatal(err)
			}
			p := DefaultPrimaryProfile()
			p.ToolNames = []string{"run_tool_script", "search_memory"}
			p.CodeModeEnabled = true
			p.MemoryPolicy = registry.GlobalAndAgent
			requests := 0
			model := scriptModel{next: func(_ context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				requests++
				if requests == 1 {
					return batch(emit, codeCall("nested-read", `return tools.search_memory({query:"orion"})[0].fact`))
				}
				raw, _ := json.Marshal(q.Messages)
				visible := requests == 2 && mode == "next-turn"
				if bytes.Contains(raw, []byte(fact.Fact)) != visible || bytes.Contains(raw, []byte("orion")) != visible {
					t.Errorf("request %d retained the wrong script evidence (want visible %v)", requests, visible)
				}
				return finish(emit)
			}}
			worker, err := NewProfileFixture(Config{Store: db, Memory: db, Durable: &crashCodeStore{RunStore: db}, Primary: p, CodeMode: vm,
				Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(worker.Close)
			if _, err = worker.SubmitRun(ctx, s.Owner, s.ID, "check", TurnInput{Text: "Lookup"}); err != nil {
				t.Fatal(err)
			}
			run := claimStepTest(t, db, "script-worker")
			var marked bool
			for step := 0; step < 12 && run.Status == store.RunRunning; step++ {
				run, err = worker.ExecuteRunStep(ctx, run)
				if err != nil {
					t.Fatal(err)
				}
				if marked {
					continue
				}
				events, err := db.History(ctx, s.Owner, s.ID, 0, 20)
				if err != nil {
					t.Fatal(err)
				}
				for _, ev := range events {
					if ev.Role != api.Tool {
						continue
					}
					var payload eventPayload
					if json.Unmarshal(ev.Tool, &payload) != nil || payload.Activity.ScriptMemory == nil || payload.Activity.ScriptMemory.Revision == nil || !bytes.Contains(ev.Tool, []byte(fact.Fact)) {
						t.Fatal("missing canonical memory dependency")
					}
					if bytes.Contains((memory.ToolHistory{}).Project(ev), []byte(fact.Fact)) {
						t.Fatal("transformed fact leaked to public history")
					}
					marked = true
					if mode == "mid-turn" {
						if err = db.DeleteFact(ctx, s.Owner, fact.ID); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			if !marked || run.Status != store.RunCompleted || requests != 2 {
				t.Fatalf("script completion %s, requests %d", run.Status, requests)
			}
			if mode == "next-turn" {
				got, err := db.ListMemoryUses(ctx, s.Owner, fact.ID, false)
				if err != nil || len(got.Items) != 0 {
					t.Fatal("transformed script data was attributed as a direct source")
				}
				if err = db.DeleteFact(ctx, s.Owner, fact.ID); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = worker.SubmitRun(ctx, s.Owner, s.ID, "follow", TurnInput{Text: "Followup"}); err != nil {
				t.Fatal(err)
			}
			run, err = untilCodeStops(t, worker, claimStepTest(t, db, "script-worker"))
			if err != nil || run.Status != store.RunCompleted || requests != 3 {
				t.Fatalf("subsequent turn: %s %v", run.Status, err)
			}
		})
	}
}

func TestMemorySearchCountsStayInEvaluation(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	_, session, err := db.EnsureDot(ctx, api.Scope{TenantID: "eval", UserID: "owner"})
	if err != nil {
		t.Fatal(err)
	}
	fact := harness.Memory{ID: uuid(), Owner: session.Owner, DotID: session.DotID, Fact: "orion embargo date is Thursday.", Scope: harness.UserGlobal}
	if err := db.Put(ctx, fact); err != nil {
		t.Fatal(err)
	}
	p := DefaultPrimaryProfile()
	p.MemoryPolicy, p.ToolNames = registry.GlobalAndAgent, []string{"search_memory"}
	steps := 0
	model := scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		steps++
		if steps == 1 {
			return batch(emit, call("hit", "search_memory", `{"query":"orion"}`), call("miss", "search_memory", `{"query":"zxcvbn"}`))
		}
		return finish(emit)
	}}
	h, err := NewProfileFixture(Config{Store: db, Memory: db, Primary: p, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	var counts []int
	public := 0
	trial := WithEvaluationSearchCounts(ctx, func(n int) { counts = append(counts, n) })
	err = h.RunTurn(trial, session.Owner, session.ID, TurnInput{Text: "orion"}, func(e Event) error {
		if e.Type == "tool.result" {
			public++
			if string(e.Result) != memory.PrivateResult || len(counts) != public {
				t.Error("public result must be masked after its committed count is measured")
			}
		}
		return nil
	})
	if err != nil || steps != 2 || public != 2 || len(counts) != 2 || counts[0] != 1 || counts[1] != 0 {
		t.Fatalf("steps %d, public results %d, counts %v, error %v", steps, public, counts, err)
	}
}

func TestMemoryUsesPublicToolHistory(t *testing.T) {
	ctx := context.WithValue(t.Context(), generationKey{}, new(generation))
	h := new(DynamicHarness)
	const secret = "private detail"
	result := json.RawMessage(`[{"fact":"private detail"}]`)
	for _, tc := range []struct {
		name    string
		used    []string
		private bool
	}{
		{"save_memory", nil, true},
		{"memory_search", nil, true},
		{"search_memory", nil, true},
		{"run_tool_script", []string{"other", "search_memory"}, true},
		{"run_tool_script", []string{"memory_search"}, true},
		{"run_tool_script", []string{"other"}, false},
		{"ordinary", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			call := providers.ToolCall{Name: tc.name, ID: t.Name(), Arguments: `{"query":"private detail"}`}
			h.recordActivity(ctx, HarnessProfile{}, call, result, tc.used, tc.name != "run_tool_script")
			a := receipt(ctx, call.ID)
			if a.PrivateMemoryResult != tc.private {
				t.Fatal("incorrect host privacy label")
			}
			// Loss of verification in an external or tainted turn must not undo privacy.
			a.VerifiedTool = ""
			ev, err := runToolEvent(providers.Message{Role: api.Tool, ToolCallID: call.ID, Parts: []providers.Part{{Text: string(result)}}}, a, "batch")
			if err != nil {
				t.Fatal(err)
			}
			projected := (memory.ToolHistory{}).Project(ev)
			if !bytes.Contains(ev.Tool, []byte(secret)) || !bytes.Contains(projected, []byte(call.ID)) ||
				bytes.Contains(projected, []byte(secret)) == tc.private || !tc.private && !bytes.Equal(ev.Tool, projected) {
				t.Fatalf("incorrect public result: %s", projected)
			}
		})
	}
	// Keep unrelated calls in a mixed batch byte-for-byte equivalent when decoded.
	history := make(memory.ToolHistory)
	proposal := harness.SessionEvent{Modality: api.ToolUse, Role: api.Assistant, Tool: json.RawMessage(
		`{"ToolCalls":[{"ID":"first","Name":"memory_search","Arguments":"private detail"},{"ID":"second","Name":"ordinary","Arguments":"public detail"}]}`)}
	out := history.Project(proposal)
	if bytes.Contains(out, []byte(secret)) || !bytes.Contains(out, []byte("public detail")) || !bytes.Contains(out, []byte("memory_search")) {
		t.Fatalf("proposal %s", out)
	}
	legacy := harness.SessionEvent{Modality: api.ToolUse, Role: api.Tool, Tool: json.RawMessage(`{"ToolCallID":"first","Parts":[{"Text":"private detail"}]}`)}
	if bytes.Contains(history.Project(legacy), []byte(secret)) {
		t.Fatal("legacy result was not paired")
	}
	for _, name := range []string{"search_memory", "save_memory", "memory_search", "other"} {
		event, _ := json.Marshal(map[string]any{"tool_name": name, "call_id": "one", "result": result, "output_artifact": "private detail"})
		wire := memory.PublicJournal(event)
		if !bytes.Contains(wire, []byte("one")) || bytes.Contains(wire, []byte(secret)) != (name == "other") {
			t.Fatalf("journal: %s", wire)
		}
	}
}

func TestMemoryUsesOnlyBoundFinalParts(t *testing.T) {
	ledger := &memoryLedger{origin: 6}
	ctx := context.WithValue(t.Context(), memoryProjectionKey{}, ledger)
	const fact = "Avoid Friday launches"
	reference := memoryRef("fact-1", harness.MemorySemantic, fact, api.MemoryViaAutomatic)
	system := providers.Message{Role: api.System, Parts: []providers.Part{{Text: "Saved facts: " + fact}}}
	trackMemory(ctx, &system, []memory.AnswerReference{reference})
	generation := uint64(42)
	raw, _ := json.Marshal([]memoryMatch{
		{ID: "fact-1", Fact: fact, Revision: &generation},
		{ID: "fact-2", Fact: fact, Truncated: true},
		{ID: "fact-3", Fact: fact, Kind: harness.MemoryGraph},
	})
	search := providers.Message{Role: api.Tool, ToolCallID: "tool", Parts: []providers.Part{{Text: string(raw)}}}
	receipt := eventPayload{BatchID: "batch", Activity: activity{VerifiedTool: "search_memory"}}
	e := harness.SessionEvent{Role: api.Tool, Seq: 9}
	for _, test := range []struct {
		name    string
		ev      harness.SessionEvent
		receipt eventPayload
	}{
		{"no_verified_tool", e, eventPayload{BatchID: "batch"}},
		{"unrelated_adapter", e, eventPayload{BatchID: "batch", Activity: activity{VerifiedTool: "other"}}},
		{"earlier_turn", harness.SessionEvent{Role: api.Tool, Seq: 5}, receipt},
		{"assistant", harness.SessionEvent{Role: api.Assistant, Seq: 9}, receipt},
		{"inherited", harness.SessionEvent{Role: api.Tool, Seq: 9, SourceSessionID: "foreign"}, receipt},
	} {
		t.Run(test.name, func(t *testing.T) {
			copied := search
			trackMemoryTool(ctx, test.ev, test.receipt, &copied)
			if copied.ProjectionTag != 0 {
				t.Fatal("identical text from an unrelated source gained a tag")
			}
		})
	}
	trackMemoryTool(ctx, e, receipt, &search)
	if system.ProjectionTag == 0 || search.ProjectionTag == 0 {
		t.Fatal("missing trusted projection")
	}
	// A byte-for-byte copy through a public/provider protocol cannot acquire a tag.
	raw, err := json.Marshal([]providers.Message{system, search})
	if err != nil || strings.Contains(string(raw), "ProjectionTag") {
		t.Fatal("projection tag escaped")
	}
	var copies []providers.Message
	if err = json.Unmarshal(raw, &copies); err != nil {
		t.Fatal(err)
	}
	if len(ledger.release(copies)) != 0 {
		t.Fatal("untagged duplicate generated receipt")
	}
	clipped, expired, moved, tainted := system, search, search, search
	clipped.Parts = []providers.Part{{Text: "Saved facts: Avoid"}}
	expired.Parts = []providers.Part{{Text: expiredMemory}}
	moved.ToolCallID = "other"
	tainted.UntrustedSource = "external"
	if got := ledger.release([]providers.Message{clipped, expired, moved, tainted}); len(got) != 0 {
		t.Fatalf("discarded parts credited: %+v", got)
	}
	if got := ledger.release([]providers.Message{search}); len(got) != 1 || got[0].Via != api.MemoryViaSearch {
		t.Fatal("absent automatic note received credit")
	}
	delivered := []providers.Message{system, search, system}
	refs := ledger.release(delivered)
	if len(refs) != 1 || refs[0].ID != "fact-1" || refs[0].Via != api.MemoryViaBoth {
		t.Fatalf("references: %+v", refs)
	}
	for _, m := range delivered {
		if m.ProjectionTag != 0 {
			t.Fatal("tag left for provider")
		}
	}
	stored := answerReceipt(ctx, evaltrace.AgentConfig{}, 6, false, false, "", "run", nil, refs...)
	if strings.Contains(string(stored), fact) || memory.AnswerSource(stored, "run", 10, "fact-1", reference.Revision) != api.MemoryViaBoth {
		t.Fatal("private receipt invalid")
	}
	if memory.AnswerSource(stored, "other", 10, "fact-1", reference.Revision) != "" ||
		memory.AnswerSource(stored, "run", 6, "fact-1", reference.Revision) != "" ||
		memory.AnswerSource(stored, "run", 10, "fact-1", memory.FactRevision("fact-1", "different")) != "" {
		t.Fatal("receipt not bound to run, sequence or exact content")
	}
}
