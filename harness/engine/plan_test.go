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
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestPlanTailAndOneNudgeAcrossTakeover(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	_, s, err := db.EnsureDot(ctx, api.Scope{TenantID: "test", UserID: "planner"})
	if err != nil {
		t.Fatal(err)
	}
	// More than one primary window of original source events.
	for i := 0; i < 14; i++ {
		_, err = db.AppendEvent(ctx, harness.SessionEvent{ID: uuid(), Owner: s.Owner, DotID: s.DotID, SessionID: s.ID, Role: api.User, Modality: api.Text, Text: fmt.Sprintf("prior turn %d", i)}, uint64(i))
		if err != nil {
			t.Fatal(err)
		}
	}
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"plan_write", "plan_update"}
	inputs := 0
	var prefix, tools string
	model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		inputs++
		sys, _ := json.Marshal(r.Messages[0])
		defs, _ := json.Marshal(r.Tools)
		if inputs == 1 {
			prefix, tools = string(sys), string(defs)
		} else if prefix != string(sys) || tools != string(defs) {
			return fmt.Errorf("changing plan invalidated prefix")
		}
		tail := r.Messages[len(r.Messages)-1].Parts[0].Text
		if inputs > 1 && r.Messages[len(r.Messages)-1].TrustLevel != api.TrustedSystem {
			return fmt.Errorf("plan reminder attributed to the owner")
		}
		switch inputs {
		case 1:
			return batch(emit, call("write", "plan_write", `{"expected_revision":0,"goal":"Ship","items":[{"item_id":"one","title":"First"},{"item_id":"two","title":"Second"},{"item_id":"three","title":"Third"}]}`))
		case 2:
			if !strings.HasPrefix(tail, `<active_plan revision="1">`) {
				return fmt.Errorf("first revision missing from tail: %s", tail)
			}
			return batch(emit, call("update", "plan_update", `{"expected_revision":1,"changes":[{"item_id":"one","status":"completed","outcome_note":"checked"}]}`))
		case 3:
			if !strings.Contains(tail, `<active_plan revision="2">`) || !strings.Contains(tail, `"status":"completed"`) {
				return fmt.Errorf("updated plan missing: %s", tail)
			}
			if err := emit(providers.ChatDelta{Usage: &providers.Usage{InputTokens: 10, CachedPromptTokens: 3}}); err != nil {
				return err
			}
			return emit(providers.ChatDelta{Text: "premature draft", FinishReason: "stop"})
		case 4:
			if !strings.Contains(tail, "Verify the unfinished items") {
				return fmt.Errorf("verification nudge lost in takeover")
			}
			return emit(providers.ChatDelta{Text: "final bounded answer", FinishReason: "stop"})
		}
		return fmt.Errorf("nudged more than once")
	}}
	q := &controlledRuns{RunStore: db}
	newReplica := func(id string) *DynamicHarness {
		h, e := NewProfileFixture(Config{Store: db, Durable: q, RuntimeID: id, Primary: p, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(h.Close)
		return h
	}
	worker, replacement := newReplica("first"), newReplica("second")
	_, err = worker.SubmitRun(ctx, s.Owner, s.ID, "plan-run", TurnInput{Text: "make a plan"})
	if err != nil {
		t.Fatal(err)
	}
	r := claimStepTest(t, db, "first")
	compacted := false
	for i := 0; i < 20 && r.Status == store.RunRunning; i++ {
		r, err = worker.ExecuteRunStep(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		if !compacted && strings.Contains(string(r.Checkpoint), `"revision":1`) {
			session, e := db.Get(ctx, s.Owner, s.ID)
			if e != nil {
				t.Fatal(e)
			}
			if e = store.Compact(ctx, db, session, p.WindowPolicy(), providers.Loopback{}); e != nil {
				t.Fatal(e)
			}
			window, e := db.Recall(ctx, s.Owner, s.ID)
			if e != nil || window.Summary == nil {
				t.Fatalf("rolling summary missing: %v", e)
			}
			compacted = true
		}
		if inputs == 3 && worker != replacement {
			if err = db.ReleaseRunLease(ctx, r); err != nil {
				t.Fatal(err)
			}
			worker = replacement
			r = claimStepTest(t, db, "second")
		}
	}
	if !compacted || inputs != 4 || r.Status != store.RunCompleted || r.CachedPromptTokens != 3 {
		t.Fatalf("inputs=%d status=%s compacted=%t cached=%d", inputs, r.Status, compacted, r.CachedPromptTokens)
	}
	evs, err := db.ListRunEvents(ctx, s.Owner, s.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var revisions []int
	for _, e := range evs {
		if strings.Contains(string(e.Data), "premature draft") {
			t.Fatal("unverified stop leaked to public journal")
		}
		if e.Type == "agent.plan.updated" {
			var l plan.Ledger
			if json.Unmarshal(e.Data, &l) != nil || l.SessionID != s.ID || l.RunID != r.ID {
				t.Fatal("incorrect plan event")
			}
			revisions = append(revisions, l.Revision)
		}
	}
	if !slices.Equal(revisions, []int{1, 2}) {
		t.Fatal(revisions)
	}
}
