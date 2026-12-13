package engine

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/providers"
)

type continuationTestCipher struct{ cipher.AEAD }

func (c continuationTestCipher) Seal(_ context.Context, aad, plain []byte) ([]byte, error) {
	return c.AEAD.Seal(nil, nil, plain, aad), nil
}

func (c continuationTestCipher) Open(_ context.Context, aad, body []byte) ([]byte, error) {
	return c.AEAD.Open(nil, nil, body, aad)
}

func testReplayKey(t *testing.T, b byte) ContinuationCipher {
	t.Helper()
	block, err := aes.NewCipher(bytes.Repeat([]byte{b}, 32))
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		t.Fatal(err)
	}
	return continuationTestCipher{aead}
}

// Use one native Responses endpoint with independent model clients on each
// replica. The second tool round deliberately reuses the assistant call ID.
func continuationModelFixture(t *testing.T, scenario string, calls *atomic.Int32) func() providers.ChatProvider {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		round := int(calls.Add(1))
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		wantStates := 0
		switch scenario {
		case "resume":
			wantStates = round - 1
		case "revoked key", "memory changed":
			wantStates = max(0, round-2)
		}
		if bytes.Count(raw, []byte("private-receipt-")) != wantStates ||
			bytes.Count(raw, []byte("function_call_output")) != round-1 {
			t.Errorf("round %d did not restore the expected %d private items and public results", round, wantStates)
		}
		for i := round - wantStates; i < round; i++ {
			if bytes.Count(raw, []byte(fmt.Sprintf("private-receipt-%d", i))) != 1 {
				t.Errorf("round %d did not restore exactly one private item from step %d", round, i)
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		output := `[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}]`
		if round < 3 {
			output = fmt.Sprintf(`[{"type":"reasoning","id":"rs_%d","encrypted_content":"private-receipt-%d","summary":[]},{"type":"function_call","id":"fc_%d","call_id":"call_123","name":"inspect","arguments":"{}","status":"completed"}]`, round, round, round)
		}
		fmt.Fprintf(w, "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":%s}}\n\n", output)
	}))
	t.Cleanup(server.Close)
	cfg := providers.Config{
		Endpoints: map[string]providers.Endpoint{
			"fixture": {Protocol: "loopback", Model: "fixture", Timeout: time.Second, MaxConcurrency: 1},
			"native":  {Protocol: "openai-responses", Model: "native", BaseURL: server.URL, Timeout: 5 * time.Second, MaxConcurrency: 1},
		},
		Routes: map[providers.Role][]string{
			providers.DotChat: {"native"}, providers.Worker: {"fixture"}, providers.Compactor: {"fixture"},
			providers.DotRealtime: {"fixture"}, providers.Judge: {"fixture"},
		},
	}
	return func() providers.ChatProvider {
		t.Helper()
		reg := plugin.NewRegistry()
		models, err := providers.RegisterModels(reg, cfg, server.Client(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if err = reg.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { reg.Close(context.Background()) })
		return models.Chat["native"]
	}
}

func TestPrivateContinuationAcrossWorkerTakeover(t *testing.T) {
	for _, scenario := range []string{"resume", "revoked key", "memory changed", "canceled", "no key", "legacy writer"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			var calls atomic.Int32
			model := continuationModelFixture(t, scenario, &calls)
			db, operations := store.NewMemory(), &fixtures{}
			a, b, s := durableReplicas(t, db, &controlledRuns{RunStore: db}, operations, model())
			for _, node := range []*DynamicHarness{a, b} {
				node.cfg.Memory = db
				node.cfg.LegacyCheckpointWrites = scenario == "legacy writer"
				if scenario != "no key" {
					node.cfg.Continuations = testReplayKey(t, 1)
				}
			}
			if scenario == "revoked key" {
				b.cfg.Continuations = testReplayKey(t, 2)
			}
			_, err := a.SubmitRun(ctx, s.Owner, s.ID, "native", TurnInput{Text: "inspect"})
			if err != nil {
				t.Fatal(err)
			}
			run := claimStepTest(t, db, "first")
			for range 2 {
				run, err = a.ExecuteRunStep(ctx, run)
				if err != nil {
					t.Fatal(err)
				}
			}
			sealed := scenario != "no key" && scenario != "legacy writer"
			if run.Status != store.RunRunning || bytes.Contains(run.Checkpoint, []byte("private-receipt-")) ||
				bytes.Contains(run.Checkpoint, []byte("opaque_reasoning")) != sealed {
				t.Fatalf("unexpected proposal checkpoint status %s (%s)", run.Status, run.LastError)
			}
			if scenario == "resume" {
				checkContinuationScope(t, a, s, run)
			}
			if scenario == "canceled" {
				run, err = db.CancelTurn(ctx, s.Owner, run.ID, false)
				if err != nil || run.Status != store.RunCanceled || bytes.Contains(run.Checkpoint, []byte("opaque_reasoning")) {
					t.Fatal("canceled turn retained private state", err)
				}
				return
			}
			if err := db.ReleaseRunLease(ctx, run); err != nil {
				t.Fatal(err)
			}
			if scenario == "memory changed" {
				if err := db.Put(ctx, harness.Memory{ID: uuid(), DotID: s.DotID, Owner: s.Owner, Scope: harness.UserGlobal, Fact: "new preference"}); err != nil {
					t.Fatal(err)
				}
			}
			run = claimStepTest(t, db, "next")
			for i := 0; i < 12 && run.Status == store.RunRunning; i++ {
				run, err = b.ExecuteRunStep(ctx, run)
				if err != nil {
					t.Fatal(err)
				}
			}
			if run.Status != store.RunCompleted || calls.Load() != 3 || operations.ops.Load() != 2 || bytes.Contains(run.Checkpoint, []byte("opaque_reasoning")) {
				t.Fatalf("terminal status %s (%s), model calls %d, tool calls %d", run.Status, run.LastError, calls.Load(), operations.ops.Load())
			}
			events, err := db.History(ctx, s.Owner, s.ID, 0, 100)
			if err != nil {
				t.Fatal(err)
			}
			stream, err := db.ListRunEvents(ctx, s.Owner, s.ID, 0, 100)
			if err != nil {
				t.Fatal(err)
			}
			public, err := json.Marshal([]any{events, stream, run})
			if err != nil || bytes.Contains(public, []byte("private-receipt-")) || bytes.Contains(public, []byte("opaque_reasoning")) {
				t.Fatal("provider-private state exposed in history or journal", err)
			}
		})
	}
}

func checkContinuationScope(t *testing.T, h *DynamicHarness, s harness.Session, run store.Run) {
	t.Helper()
	ctx := t.Context()
	step := runStep{h: h, run: run, session: s}
	if err := step.c.decode(run.Checkpoint, run.ID); err != nil {
		t.Fatal(err)
	}
	step.replayGeneration, step.replayAllowed = h.replayMemoryGeneration(ctx, s)
	batchID := step.batchID()
	step.c.ModelStep++
	value := step.openContinuations(ctx)[batchID]
	if value == nil {
		t.Fatal("authorized tool round lost its continuation")
	}
	q := providers.ChatRequest{Messages: []providers.Message{{ToolCalls: step.c.Calls}}}
	base, err := promptReservation(ctx, providers.Loopback{}, q, 0)
	if err != nil {
		t.Fatal(err)
	}
	q.Messages[0].Continuation = value
	bounded, err := promptReservation(ctx, providers.Loopback{}, q, 0)
	if err != nil || bounded != base+int64(value.Size()) {
		t.Fatal("private state was not included in the quota bound", err)
	}
	for name, alter := range map[string]func(*runStep){
		"tenant":    func(s *runStep) { s.run.Owner.TenantID += "-other" },
		"owner":     func(s *runStep) { s.run.Owner.UserID += "-other" },
		"session":   func(s *runStep) { s.session.ID = uuid() },
		"agent":     func(s *runStep) { s.c.AgentVersion++ },
		"lineage":   func(s *runStep) { s.session.LineageRevision++ },
		"memory":    func(s *runStep) { s.replayGeneration++ },
		"run":       func(s *runStep) { s.run.ID = uuid() },
		"old lease": func(s *runStep) { s.run.LeaseEpoch-- },
		"corrupt":   func(s *runStep) { s.c.OpaqueReasoning = json.RawMessage(`"malformed"`) },
	} {
		modified := step
		alter(&modified)
		if len(modified.openContinuations(ctx)) != 0 {
			t.Fatalf("restored private state across %s", name)
		}
	}
	if len(step.replayChain(time.Now().Add(2*continuationLifetime).Unix())) != 0 {
		t.Fatal("expired state was eligible for replay")
	}
}
