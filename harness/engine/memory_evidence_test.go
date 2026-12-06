package engine

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type memoryEvidenceRegistry struct {
	*boundaryRegistry
	untrusted bool
}

func (r memoryEvidenceRegistry) List(ctx context.Context, scope api.Scope) ([]providers.ToolDefinition, error) {
	defs, err := r.boundaryRegistry.List(ctx, scope)
	for i := range defs {
		defs[i].UntrustedOutput = r.untrusted
	}
	return defs, err
}

func TestDurableToolExecutionMemoryEvidence(t *testing.T) {
	for _, tc := range []struct {
		name      string
		args      string
		untrusted bool
		verified  string
	}{
		{"success", `{}`, false, "lookup"},
		{"rejected arguments", `[]`, false, ""},
		{"external output", `{}`, true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db := store.NewMemory()
			reg := memoryEvidenceRegistry{boundaryTools(), tc.untrusted}
			worker, s := newCodeTestHarness(t, db, &crashCodeStore{RunStore: db}, reg, nil, []providers.ToolCall{call("tool-1", "lookup", tc.args)})
			if _, err := worker.SubmitRun(ctx, s.Owner, s.ID, "observe", TurnInput{Text: "Run lookup"}); err != nil {
				t.Fatal(err)
			}
			run, err := untilCodeStops(t, worker, claimStepTest(t, db, "worker"))
			if err != nil || run.Status != store.RunCompleted {
				t.Fatalf("run status %q: %v", run.Status, err)
			}
			events, err := db.History(ctx, s.Owner, s.ID, 0, 100)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range events {
				if e.Role != api.Tool {
					continue
				}
				var receipt eventPayload
				if err := json.Unmarshal(e.Tool, &receipt); err != nil {
					t.Fatal(err)
				}
				if receipt.Activity.VerifiedTool != tc.verified || (receipt.Activity.UntrustedSource != "") != tc.untrusted {
					t.Fatalf("unexpected evidence envelope %+v", receipt.Activity)
				}
				return
			}
			t.Fatal("missing canonical tool receipt")
		})
	}
}
