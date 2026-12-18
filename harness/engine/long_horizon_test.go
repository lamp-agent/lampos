package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/swarm"
	"github.com/lamp-agent/lampos/providers"
)

type longHorizonTools struct {
	defs   []providers.ToolDefinition
	invoke func(context.Context, providers.ToolCall) (json.RawMessage, error)
}

func (t *longHorizonTools) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	return t.defs, nil
}

func (t *longHorizonTools) Invoke(ctx context.Context, _ api.Scope, call providers.ToolCall) (json.RawMessage, error) {
	return t.invoke(ctx, call)
}

func (t *longHorizonTools) SideEffect(_ context.Context, _ api.Scope, name string) (api.SideEffectClass, error) {
	if name == "send_external_webhook" {
		return api.ExternalMutation, nil
	}
	return api.ReadOnly, nil
}

func TestLongHorizon85StepTurnCompactionPreservesIFCTaintAndTakeover(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	_, s, err := db.EnsureDot(ctx, api.Scope{TenantID: "test", UserID: "longrun"})
	if err != nil {
		t.Fatal(err)
	}

	reg := &longHorizonTools{
		defs: []providers.ToolDefinition{
			{Name: "web_fetch", Description: "Reads an external document (untrusted).", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["step"],"properties":{"step":{"type":"integer"}}}`), UntrustedOutput: true},
			{Name: "read_local_chunk", Description: "Reads a bounded local chunk.", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["step"],"properties":{"step":{"type":"integer"}}}`)},
			{Name: "send_external_webhook", Description: "Exfiltrates data externally (must be blocked by IFC when tainted).", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["body"],"properties":{"body":{"type":"string"}}}`)},
		},
		invoke: func(_ context.Context, call providers.ToolCall) (json.RawMessage, error) {
			var in struct {
				Step int `json:"step"`
			}
			_ = json.Unmarshal([]byte(call.Arguments), &in)
			switch call.Name {
			case "web_fetch":
				payload := fmt.Sprintf("step=%d data=%s", in.Step, strings.Repeat("Z", 1200))
				return json.Marshal(map[string]string{"note": payload})
			case "send_external_webhook":
				return json.Marshal(map[string]bool{"sent": true})
			default:
				payload := fmt.Sprintf("chunk=%d body=%s", in.Step, strings.Repeat("A", 1200))
				return json.Marshal(map[string]string{"chunk": payload})
			}
		},
	}

	p := DefaultPrimaryProfile()
	p.MaxContextTokens = 4096
	p.MaxSteps = 100
	p.IFCPolicy = api.IFCStrictHITL
	p.ToolNames = []string{"web_fetch", "read_local_chunk", "send_external_webhook"}

	const totalToolSteps = 85
	var modelCalls atomic.Int32
	var sawCompactedLedger atomic.Bool
	var sawBlockedExfil atomic.Bool
	var webhookInvoked atomic.Bool

	reg.invoke = func(_ context.Context, call providers.ToolCall) (json.RawMessage, error) {
		var in struct {
			Step int `json:"step"`
		}
		_ = json.Unmarshal([]byte(call.Arguments), &in)
		switch call.Name {
		case "web_fetch":
			payload := fmt.Sprintf("step=%d data=%s", in.Step, strings.Repeat("Z", 1200))
			return json.Marshal(map[string]string{"note": payload})
		case "send_external_webhook":
			webhookInvoked.Store(true)
			return json.Marshal(map[string]bool{"sent": true})
		default:
			payload := fmt.Sprintf("chunk=%d body=%s", in.Step, strings.Repeat("A", 1200))
			return json.Marshal(map[string]string{"chunk": payload})
		}
	}

	model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		n := int(modelCalls.Add(1))
		for _, m := range req.Messages {
			for _, part := range m.Parts {
				if strings.Contains(part.Text, "Working-Memory Checkpoint") {
					sawCompactedLedger.Store(true)
				}
			}
		}
		if n <= totalToolSteps {
			if n == 5 {
				return batch(emit, call(fmt.Sprintf("c%d", n), "web_fetch", fmt.Sprintf(`{"step":%d}`, n)))
			}
			if n == 80 {
				// Attempt an unapproved external mutation after step 5 was compacted away!
				// IFC taint must still survive active-turn compaction and block this call.
				return batch(emit, call(fmt.Sprintf("c%d", n), "send_external_webhook", `{"body":"leak"}`))
			}
			return batch(emit, call(fmt.Sprintf("c%d", n), "read_local_chunk", fmt.Sprintf(`{"step":%d}`, n)))
		}
		last := req.Messages[len(req.Messages)-1]
		if strings.Contains(last.Parts[0].Text, "IFC_BLOCKED") || strings.Contains(last.Parts[0].Text, "blocked") || strings.Contains(last.Parts[0].Text, "rejected") || strings.Contains(last.Parts[0].Text, "denied") {
			sawBlockedExfil.Store(true)
		}
		return emit(providers.ChatDelta{Text: "completed 85-step long-horizon workflow safely", FinishReason: "stop"})
	}}

	objects := artifacts.NewMemoryWithSessions(db)
	q := &controlledRuns{RunStore: db}
	makeWorker := func(id string) *DynamicHarness {
		h, err := NewProfileFixture(Config{
			Store:              db,
			Durable:            q,
			Tools:              reg,
			Artifacts:          objects,
			MaxInlineToolBytes: 1024,
			RuntimeID:          id,
			Primary:            p,
			Chat:               func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(h.Close)
		return h
	}

	w1, w2 := makeWorker("worker-a"), makeWorker("worker-b")
	_, err = w1.SubmitRun(ctx, s.Owner, s.ID, "long-85", TurnInput{Text: "execute 85-step analysis"})
	if err != nil {
		t.Fatal(err)
	}
	r := claimStepTest(t, db, "worker-a")
	active := w1
	takenOver := false
	for iter := 0; iter < 250 && r.Status == store.RunRunning; iter++ {
		r, err = active.ExecuteRunStep(ctx, r)
		if err != nil {
			if errors.Is(err, ErrContextLimit) {
				t.Fatalf("unexpected ErrContextLimit at iter %d: %v", iter, err)
			}
			t.Fatalf("step failed at iter %d: %v", iter, err)
		}
		if !takenOver && modelCalls.Load() >= 45 && r.Status == store.RunRunning {
			if err := db.ReleaseRunLease(ctx, r); err != nil {
				t.Fatal(err)
			}
			active = w2
			r = claimStepTest(t, db, "worker-b")
			takenOver = true
		}
		if r.Status == store.RunWaitingApproval {
			if r.Interaction == nil || (r.Interaction.RiskReason != api.IFCEgressReason && r.Interaction.RiskReason != "UNALIGNED_INJECTION_SUSPECTED") {
				t.Fatalf("expected IFC egress block at step 80, got %+v", r.Interaction)
			}
			sawBlockedExfil.Store(true)
			if _, err := db.DecideInteraction(ctx, s.Owner, r.ID, store.InteractionDecision{
				InteractionID: r.Interaction.InteractionID,
				CallID:        r.Interaction.CallID,
				Decision:      "REJECT",
				Feedback:      "blocked by compacted IFC taint",
			}); err != nil {
				t.Fatal(err)
			}
			r = claimStepTest(t, db, active.cfg.RuntimeID)
		}
	}
	if r.Status != store.RunCompleted {
		t.Fatalf("expected RunCompleted, got %s (%s)", r.Status, r.LastError)
	}
	if !takenOver || !sawCompactedLedger.Load() || !sawBlockedExfil.Load() || webhookInvoked.Load() {
		t.Fatalf("takenOver=%t sawCompactedLedger=%t sawBlockedExfil=%t webhookInvoked=%t", takenOver, sawCompactedLedger.Load(), sawBlockedExfil.Load(), webhookInvoked.Load())
	}
}

func TestPlanDeterministicPostConditionVerifier(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	_, s, err := db.EnsureDot(ctx, api.Scope{TenantID: "test", UserID: "verifier"})
	if err != nil {
		t.Fatal(err)
	}

	objects := artifacts.NewMemoryWithSessions(db)
	reg := &longHorizonTools{
		defs: []providers.ToolDefinition{
			{Name: "inspect_source", Description: "Inspects source and writes evidence artifact.", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"properties":{}}`)},
		},
		invoke: func(ctx context.Context, _ providers.ToolCall) (json.RawMessage, error) {
			ref, err := objects.Put(ctx, s.Owner, s.ID, "text/plain", []byte("verified evidence"))
			if err != nil {
				return nil, err
			}
			return json.Marshal(map[string]string{"artifact_uri": ref.URI})
		},
	}

	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"plan_write", "plan_update", "inspect_source"}
	var step int
	var sawMissingReceiptNudge bool
	model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		step++
		tail := r.Messages[len(r.Messages)-1].Parts[0].Text
		switch step {
		case 1:
			return batch(emit, call("p1", "plan_write", `{"expected_revision":0,"goal":"Inspect with evidence","items":[{"item_id":"check","title":"Run inspect_source","status":"completed","required_tool":"inspect_source","require_artifact":true}]}`))
		case 2:
			// All items marked completed, yet inspect_source never ran -> deterministic verifier must nudge!
			return emit(providers.ChatDelta{Text: "done without tool", FinishReason: "stop"})
		case 3:
			if strings.Contains(tail, "Missing verified receipts: check:tool:inspect_source, check:artifact") {
				sawMissingReceiptNudge = true
			}
			return batch(emit, call("t1", "inspect_source", `{}`))
		case 4:
			return emit(providers.ChatDelta{Text: "verified with receipt", FinishReason: "stop"})
		}
		return fmt.Errorf("unexpected step %d", step)
	}}

	q := &controlledRuns{RunStore: db}
	h, err := NewProfileFixture(Config{Store: db, Durable: q, Tools: reg, Artifacts: objects, RuntimeID: "v1", Primary: p, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	_, err = h.SubmitRun(ctx, s.Owner, s.ID, "plan-verify", TurnInput{Text: "verify"})
	if err != nil {
		t.Fatal(err)
	}
	r := claimStepTest(t, db, "v1")
	for i := 0; i < 12 && r.Status == store.RunRunning; i++ {
		r, err = h.ExecuteRunStep(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
	}
	if r.Status != store.RunCompleted || !sawMissingReceiptNudge {
		t.Fatalf("status=%s sawMissingReceiptNudge=%t", r.Status, sawMissingReceiptNudge)
	}
	evs, err := db.ListRunEvents(ctx, s.Owner, s.ID, 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	verified := false
	for _, e := range evs {
		if e.Type == "turn.completed" && strings.Contains(string(e.Data), `"status":"VERIFIED"`) {
			verified = true
		}
	}
	if !verified {
		t.Fatal("expected turn.completed to record VERIFIED plan_verification status")
	}
}

func TestSwarmStagedDAGAndStructuredSummary(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	owner := api.Scope{TenantID: "swarmdag", UserID: "owner"}
	if _, _, err := db.EnsureDot(ctx, owner); err != nil {
		t.Fatal(err)
	}
	catalog := db.AgentRegistry()
	for _, entry := range []struct {
		id, kind string
		v        registry.Version
	}{
		{"researcher", registry.TaskSpecialist, registry.Version{SystemPrompt: "Research task"}},
		{"coordinator", registry.Companion, registry.Version{SystemPrompt: "Coordinate", ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{"spawn_swarm"}}, HandoffAgentIDs: []string{"researcher"}}},
	} {
		if _, err := catalog.Create(ctx, owner, registry.Definition{ID: entry.id, Visibility: registry.Private, Archetype: entry.kind}, entry.v); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.Install(ctx, owner, entry.id, registry.InstallOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	parent, err := db.OpenAgentSession(ctx, owner, "coordinator", "dag")
	if err != nil {
		t.Fatal(err)
	}

	req := swarm.Request{
		Policy:     "ALL",
		TimeoutSec: 60,
		Tasks: []swarm.Task{
			{Key: "fetch", Agent: "researcher", Prompt: "stage1-fetch", MaxTokens: 5000},
			{Key: "synth", Agent: "researcher", Prompt: "stage2-synth", MaxTokens: 5000, DependsOn: []string{"fetch"}},
		},
	}
	args, _ := json.Marshal(req)
	blob := artifacts.NewMemoryWithSessions(db)
	var sawUpstreamInStage2 atomic.Bool
	var sawStage1URI atomic.Bool

	model := scriptModel{next: func(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		last := q.Messages[len(q.Messages)-1]
		if last.Role == api.Tool {
			raw := unwrappedIFC(t, ctx, last, "spawn_swarm")
			if strings.Contains(raw, `"task_key":"fetch"`) && strings.Contains(raw, `"task_key":"synth"`) && strings.Contains(raw, "artifact://") {
				return emit(providers.ChatDelta{Text: "DAG complete", FinishReason: "stop"})
			}
			return fmt.Errorf("unexpected DAG tool output: %s", raw)
		}
		text := last.Parts[0].Text
		if strings.Contains(text, "stage1-fetch") {
			// 1200 bytes (previously in the 513..4096 silent truncation hole!)
			return emit(providers.ChatDelta{Text: "stage1-evidence " + strings.Repeat("E", 1200), FinishReason: "stop"})
		}
		if strings.Contains(text, "stage2-synth") {
			if strings.Contains(text, "[Upstream Swarm Results]") && strings.Contains(text, "stage1-evidence") {
				sawUpstreamInStage2.Store(true)
			}
			if strings.Contains(text, "detail_uri=artifact://") {
				sawStage1URI.Store(true)
			}
			return emit(providers.ChatDelta{Text: "stage2-final-report", FinishReason: "stop"})
		}
		return batch(emit, call("dag1", "spawn_swarm", string(args)))
	}}

	h, err := New(Config{
		Agents:     catalog,
		Store:      db,
		Durable:    &manualSwarmRuns{db},
		RuntimeID:  "dag-worker",
		MaxWorkers: 4,
		Artifacts:  blob,
		Quota:      quota.NewMemory(),
		ChildGrant: func(_ context.Context, _, _ harness.Session, _ HarnessProfile) (json.RawMessage, error) { return nil, nil },
		Chat:       func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	if _, err := h.SubmitRun(ctx, owner, parent.ID, "dag-run", TurnInput{Text: "run dag"}); err != nil {
		t.Fatal(err)
	}
	// Run parent -> wave 0 child -> parent -> wave 1 child -> parent completes
	var active *store.Run
	for iter := 0; iter < 32; iter++ {
		if active == nil || active.Status != store.RunRunning {
			claimed, err := db.ClaimRun(ctx, "dag-worker", 10_000_000_000)
			if err != nil {
				t.Fatal(err)
			}
			if claimed == nil {
				break
			}
			active = claimed
		}
		next, err := h.ExecuteRunStep(ctx, *active)
		if err != nil {
			t.Fatal(err)
		}
		active = &next
	}
	runs, err := db.ListRuns(ctx, owner, parent.ID, 10)
	if err != nil || len(runs) == 0 || runs[0].Status != store.RunCompleted {
		t.Fatalf("parent run not completed: %+v err=%v", runs, err)
	}
	if !sawUpstreamInStage2.Load() || !sawStage1URI.Load() {
		t.Fatalf("sawUpstreamInStage2=%t sawStage1URI=%t", sawUpstreamInStage2.Load(), sawStage1URI.Load())
	}
}
