package store

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type interactiveRepository interface {
	RunStore
	InteractionStore
	EnsureDot(context.Context, api.Scope) (harness.Dot, harness.Session, error)
}

func TestMemoryConcurrentInteractionDecision(t *testing.T) {
	db := NewMemory()
	exerciseConcurrentDecision(t, db, db)
}

func TestPostgresConcurrentInteractionDecision(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	exerciseConcurrentDecision(t, a, b)
}

func exerciseConcurrentDecision(t *testing.T, a, b interactiveRepository) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "review", UserID: newID()}
	_, s, err := a.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	run, err := a.CreateRun(ctx, Run{Owner: owner, SessionID: s.ID, Input: json.RawMessage("{}")})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := b.ClaimRun(ctx, "worker", time.Minute)
	if err != nil || claim == nil {
		t.Fatal("expected claim", err)
	}
	p := Interaction{AllowedDecisions: []string{Approve, ModifyAndApprove, Reject}, InteractionID: newID(), Kind: InteractionHITL, CallID: "call", ToolName: "transfer", ProposedArgs: json.RawMessage(`{"amount":5}`), RiskReason: "external_mutation"}
	raw, _ := json.Marshal(map[string]any{"phase": "MODEL_TURN_SAVED", "interaction": p, "interaction_schema": json.RawMessage(`{"type":"object","properties":{"amount":{"type":"number"}},"required":["amount"],"additionalProperties":false}`)})
	held, err := a.CommitRunStep(ctx, *claim, RunStep{Status: RunWaitingApproval, Checkpoint: raw})
	if err != nil || held.Interaction == nil {
		t.Fatal("missing pending interaction", err)
	}
	d := InteractionDecision{InteractionID: p.InteractionID, CallID: p.CallID, Decision: ModifyAndApprove, ModifiedArgs: json.RawMessage(`{"amount":1e3}`)}
	var wg sync.WaitGroup
	for _, repo := range []interactiveRepository{a, b, a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := repo.DecideInteraction(ctx, owner, run.ID, d)
			if err != nil || r.CheckpointStep != held.CheckpointStep+1 || r.Status != RunQueued || r.Interaction != nil {
				t.Errorf("concurrent response step %d status %s error %v", r.CheckpointStep, r.Status, err)
			}
		}()
	}
	wg.Wait()
	d.ModifiedArgs = json.RawMessage(`{"amount":2}`)
	if _, err := b.DecideInteraction(ctx, owner, run.ID, d); !errors.Is(err, api.ErrConflict) {
		t.Fatal("replaced prior decision", err)
	}
	events, err := a.ListRunEvents(ctx, owner, s.ID, 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, event := range events {
		if event.Type == contracts.DecisionEvent {
			n++
			var audit contracts.DecisionReceipt
			if err := json.Unmarshal(event.Data, &audit); err != nil || audit.Actor != owner || audit.Time.IsZero() || audit.RequestHash == "" || audit.InteractionID != p.InteractionID {
				t.Fatal("missing actor or proof", err)
			}
		}
	}
	if n != 1 {
		t.Fatal("duplicate audit", n)
	}
}
