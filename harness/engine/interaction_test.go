package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func interactiveDecision(r store.Run, decision string) store.InteractionDecision {
	return store.InteractionDecision{InteractionID: r.Interaction.InteractionID, CallID: r.Interaction.CallID, Decision: decision}
}

func TestDurableInteractionAskModifyRejectAndUncertainReplay(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	q := &controlledRuns{RunStore: db}
	f := &fixtures{}
	models := 0
	model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		models++
		if models == 1 {
			if !slices.ContainsFunc(req.Tools, func(d providers.ToolDefinition) bool { return d.Name == "ask_user" }) {
				t.Fatal("missing clarification tool")
			}
			return batch(emit, call("ask", "ask_user", `{"question":"When?","options":[{"id":"now","label":"Now"}],"allow_multiple":false,"allow_freeform":false}`), call("edit", "inspect", `{"n":1}`), call("deny", "inspect", `{"n":2}`), call("approve", "inspect", `{"n":3}`))
		}
		got := map[string]string{}
		for _, m := range req.Messages {
			if m.Role == api.Tool {
				got[m.ToolCallID] = m.Parts[0].Text
			}
		}
		if !strings.Contains(got["ask"], "now") || !strings.Contains(got["deny"], "skip this") || !strings.Contains(got["approve"], "verified externally") {
			t.Fatalf("wrong tools in next prompt %v", got)
		}
		return finish(emit)
	}}
	a, b, s := durableReplicas(t, db, q, f, model)
	a.interactive, b.interactive = true, true
	var executed []string
	f.invoke = func(_ context.Context, c providers.ToolCall) (json.RawMessage, error) {
		executed = append(executed, c.Arguments)
		return json.RawMessage(`{"done":true}`), nil
	}
	if _, err := a.SubmitRun(ctx, s.Owner, s.ID, "interactive", TurnInput{Text: "test controls"}); err != nil {
		t.Fatal(err)
	}
	resume := func(h *DynamicHarness, kind, callID string) store.Run {
		r, err := untilCodeStops(t, h, claimStepTest(t, db, "worker"))
		if err != nil || r.Interaction == nil || r.Interaction.Kind != kind || r.Interaction.CallID != callID || r.LeaseOwner != "" {
			t.Fatalf("expected waiting %s/%s; got %s/%+v/%v", kind, callID, r.Status, r.Interaction, err)
		}
		return r
	}
	decide := func(r store.Run, d store.InteractionDecision) {
		t.Helper()
		for i := 0; i < 2; i++ {
			next, err := db.DecideInteraction(ctx, s.Owner, r.ID, d)
			if err != nil || next.Status != store.RunQueued {
				t.Fatalf("decision %v retry %d: %s %v", d, i, next.Status, err)
			}
		}
	}
	r := resume(a, store.InteractionAsk, "ask")
	d := interactiveDecision(r, store.Respond)
	d.Selected = []string{"bad"}
	if _, err := db.DecideInteraction(ctx, s.Owner, r.ID, d); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("unknown answer accepted: %v", err)
	}
	if _, err := db.DecideInteraction(ctx, api.Scope{TenantID: s.Owner.TenantID, UserID: "other"}, r.ID, d); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("cross-owner answer: %v", err)
	}
	d.Selected = []string{"now"}
	decide(r, d)
	r = resume(b, store.InteractionHITL, "edit")
	d = interactiveDecision(r, store.ModifyAndApprove)
	d.ModifiedArgs = json.RawMessage(`["wrong"]`)
	if _, err := db.DecideInteraction(ctx, s.Owner, r.ID, d); !errors.Is(err, api.ErrInvalid) {
		t.Fatal(err)
	}
	d.ModifiedArgs = json.RawMessage(`{"n":99}`)
	decide(r, d)
	r = resume(a, store.InteractionHITL, "deny")
	d = interactiveDecision(r, store.Reject)
	d.Feedback = "skip this"
	decide(r, d)
	r = resume(b, store.InteractionHITL, "approve")
	d = interactiveDecision(r, store.Approve)
	decide(r, d)
	q.dropToolCommit = true
	failed, err := untilCodeStops(t, b, claimStepTest(t, db, "lost"))
	if !errors.Is(err, errCheckpointIO) {
		t.Fatalf("expected crash gap: %s %v", failed.Status, err)
	}
	if err := db.ReleaseRunLease(ctx, failed); err != nil {
		t.Fatal(err)
	}
	r = resume(a, store.InteractionHITL, "approve")
	if r.Interaction.RiskReason != store.UncertainSideEffect || r.Interaction.InteractionID == d.InteractionID {
		t.Fatal("missing distinct uncertainty prompt", r.Interaction)
	}
	// A timed-out approval POST from the preceding prompt may be safely acknowledged without resuming this one.
	if replay, err := db.DecideInteraction(ctx, s.Owner, r.ID, d); err != nil || replay.Status != store.RunWaitingApproval {
		t.Fatal("stale retry resumed a different prompt", replay.Status, err)
	}
	d = interactiveDecision(r, store.Reject)
	d.Feedback = "verified externally"
	decide(r, d)
	done, err := untilCodeStops(t, b, claimStepTest(t, db, "finish"))
	if err != nil || done.Status != store.RunCompleted || models != 2 || !slices.Equal(executed, []string{`{"n":99}`, `{"n":3}`}) {
		t.Fatal(done.Status, err, models, executed)
	}
	log, err := db.ListRunEvents(ctx, s.Owner, s.ID, 0, 200)
	if err != nil {
		t.Fatal(err)
	}
	var started []string
	audits := 0
	for _, e := range log {
		switch e.Type {
		case "agent.interaction.resolved":
			audits++
		case "agent.tool.started":
			var v RuntimeEvent
			if err := json.Unmarshal(e.Data, &v); err != nil {
				t.Fatal(err)
			}
			started = append(started, v.CallID)
		}
	}
	if audits != 5 || !slices.Equal(started, []string{"edit", "approve"}) {
		t.Fatalf("audit=%d started=%v", audits, started)
	}
}

func TestCodeModeExternalAndFlaggedInnerInteractions(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	queue := &crashCodeStore{RunStore: db}
	reg := &codeSequenceRegistry{classes: map[string]api.SideEffectClass{"lookup": api.ReadOnly, "write": api.ExternalMutation}}
	calls := []providers.ToolCall{codeCall("script", `const a=tools.lookup({n:1});const b=tools.write({n:2});const c=tools.write({n:3});return [a,b,c]`)}
	h, s := newCodeTestHarness(t, db, queue, reg, nil, calls)
	h.interactive = true
	h.cfg.ApprovalTools = []string{"lookup"}
	if _, err := h.SubmitRun(ctx, s.Owner, s.ID, "controls", TurnInput{Text: "run script"}); err != nil {
		t.Fatal(err)
	}
	for i, act := range []string{store.Approve, store.ModifyAndApprove, store.Reject} {
		r, err := untilCodeStops(t, h, claimStepTest(t, db, "worker"))
		if err != nil || r.Interaction == nil || len(reg.executed) != i {
			t.Fatalf("missing inner interaction %d status=%s err=%v", i, r.Status, err)
		}
		expected := codeKey(r.ID, 1, "script", i+1)
		if r.Interaction.CallID != expected || i == 0 && r.Interaction.RiskReason != "tool_policy" {
			t.Fatal(r.Interaction)
		}
		d := interactiveDecision(r, act)
		if i == 1 {
			d.ModifiedArgs = json.RawMessage(`{"n":42}`)
		}
		if i == 2 {
			d.Feedback = "reject last"
		}
		if _, err := db.DecideInteraction(ctx, s.Owner, r.ID, d); err != nil {
			t.Fatal(err)
		}
	}
	done, err := untilCodeStops(t, h, claimStepTest(t, db, "finish"))
	if err != nil || done.Status != store.RunCompleted || !slices.Equal(reg.executed, []int{1, 42}) {
		t.Fatal(done.Status, err, reg.executed)
	}
	w, err := db.Recall(ctx, s.Owner, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(w.Events, func(e harness.SessionEvent) bool {
		return e.Role == api.Tool && strings.Contains(string(e.Tool), "reject last")
	}) {
		t.Fatal("code rejection missing from script result")
	}
}

// Submit while the tool is physically running; consuming it at the boundary
// must keep the first receipt and attach the instruction to the next request.
func TestDurableSteerDuringToolAppearsAtNextModelBoundary(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	q := &controlledRuns{RunStore: db}
	f := &fixtures{}
	entered := make(chan struct{})
	release := make(chan struct{})
	f.invoke = func(ctx context.Context, c providers.ToolCall) (json.RawMessage, error) {
		close(entered)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
			return json.RawMessage("{}"), nil
		}
	}
	models := 0
	model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		models++
		if models == 1 {
			return batch(emit, call("active", "inspect", "{}"))
		}
		if models == 2 {
			n := len(req.Messages)
			if n < 2 || req.Messages[n-1].Role != api.User || req.Messages[n-1].Parts[0].Text != "prioritize new scope" || req.Messages[n-2].ToolCallID != "active" {
				return errors.New("steer or completed tool missing from next model input")
			}
		}
		return finish(emit)
	}}
	h, _, session := durableReplicas(t, db, q, f, model)
	if _, err := h.SubmitRun(ctx, session.Owner, session.ID, "steer", TurnInput{Text: "initial"}); err != nil {
		t.Fatal(err)
	}
	r := claimStepTest(t, db, "steer-worker")
	for i := 0; i < 2; i++ {
		next, err := h.ExecuteRunStep(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		r = next
	}
	type completion struct {
		run store.Run
		err error
	}
	completed := make(chan completion, 1)
	go func() { res, err := h.ExecuteRunStep(ctx, r); completed <- completion{res, err} }()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-entered:
	}
	item, err := db.AddSteer(ctx, session.Owner, session.ID, "new-priority", "prioritize new scope")
	close(release)
	result := <-completed
	if err != nil || result.err != nil || result.run.Status != store.RunRunning || item.Status != "PENDING" {
		t.Fatal(item, result.run.Status, err, result.err)
	}
	final, err := h.ExecuteRunStep(ctx, result.run)
	if err != nil || final.Status != store.RunCompleted || models != 2 || f.ops.Load() != 1 {
		t.Fatal(final.Status, err, models, f.ops.Load())
	}
	events, err := db.History(ctx, session.Owner, session.ID, 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 5 || events[3].ID != item.ID || events[3].Subtype != "STEER" || events[3].Role != api.User {
		t.Fatal(events)
	}
}

func TestCodeModeReclassificationAfterApprovalOnlyAllowsReconciliation(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	repo := &crashCodeStore{RunStore: db}
	reg := &codeSequenceRegistry{classes: map[string]api.SideEffectClass{"write": api.ExternalMutation}}
	h, session := newCodeTestHarness(t, db, repo, reg, nil, []providers.ToolCall{codeCall("script", "return tools.write({n:1})")})
	h.interactive = true
	if _, err := h.SubmitRun(ctx, session.Owner, session.ID, "class-change", TurnInput{Text: "run script"}); err != nil {
		t.Fatal(err)
	}
	advance := func() store.Run {
		r, err := untilCodeStops(t, h, claimStepTest(t, db, "worker"))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	first := advance()
	if first.Interaction == nil {
		t.Fatal(first.Status)
	}
	if _, err := db.DecideInteraction(ctx, session.Owner, first.ID, interactiveDecision(first, store.Approve)); err != nil {
		t.Fatal(err)
	}
	reg.classes["write"] = api.ReadOnly
	review := advance()
	if review.Interaction == nil || review.Interaction.RiskReason != reconciliationRequired || !slices.Equal(review.Interaction.AllowedDecisions, []string{store.Reject}) {
		t.Fatal(review.Status, review.Interaction)
	}
	if _, err := db.DecideInteraction(ctx, session.Owner, review.ID, interactiveDecision(review, store.Approve)); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	if _, err := db.DecideInteraction(ctx, session.Owner, review.ID, interactiveDecision(review, store.Reject)); err != nil {
		t.Fatal(err)
	}
	if done := advance(); done.Status != store.RunCompleted || len(reg.executed) != 0 {
		t.Fatal(done.Status, reg.executed)
	}
}
