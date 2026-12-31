package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// Tests advance actual fenced database claims explicitly so a replica can stop
// at a precise checkpoint, including the gap between a tool effect and commit.
type controlledRuns struct {
	store.RunStore
	dropToolCommit bool
}

func (*controlledRuns) ClaimRun(context.Context, string, time.Duration) (*store.Run, error) {
	return nil, nil
}

func (c *controlledRuns) CommitRunStep(ctx context.Context, r store.Run, step store.RunStep) (store.Run, error) {
	if c.dropToolCommit && slices.ContainsFunc(step.Events, func(e harness.SessionEvent) bool { return e.Role == api.Tool }) {
		c.dropToolCommit = false
		return store.Run{}, errors.New("tool receipt could not be committed")
	}
	return c.RunStore.CommitRunStep(ctx, r, step)
}

func durableReplicas(t *testing.T, db *store.Memory, queue *controlledRuns, f *fixtures, model providers.ChatProvider) (*DynamicHarness, *DynamicHarness, harness.Session) {
	t.Helper()
	owner := api.Scope{TenantID: "durable", UserID: "owner"}
	_, s, err := db.EnsureDot(context.Background(), owner)
	if err != nil {
		t.Fatal(err)
	}
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"inspect", "load_skills"}
	p.SkillNames = []string{"guide"}
	makeReplica := func(id string) *DynamicHarness {
		h, err := NewProfileFixture(Config{Store: db, Durable: queue, RuntimeID: id, Primary: p, Tools: f, Skills: skillFixture{f},
			Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(h.Close)
		return h
	}
	return makeReplica("A"), makeReplica("B"), s
}

func claimStepTest(t *testing.T, db store.RunStore, id string) store.Run {
	t.Helper()
	r, err := db.ClaimRun(context.Background(), id, time.Minute)
	if r == nil || err != nil {
		t.Fatalf("claim %s: %+v, %v", id, r, err)
	}
	return *r
}

func TestComputerUnavailableOnHandoffWaitsBeforeInference(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	model := scriptModel{next: func(context.Context, providers.ChatRequest, func(providers.ChatDelta) error) error {
		t.Fatal("inference started before the replacement worker reacquired the sandbox")
		return nil
	}}
	last, next, session := durableReplicas(t, db, &controlledRuns{RunStore: db}, &fixtures{}, model)
	for _, h := range []*DynamicHarness{next, last} {
		h.cfg.MaxRemoteFailures = 2
		h.cfg.Durable = readyJobRuns{RunStore: h.cfg.Durable}
		h.cfg.ResumeComputer = func(context.Context, api.Scope) error { return errors.New("computer offline") }
	}
	if _, err := db.CreateRun(ctx, store.Run{Owner: session.Owner, SessionID: session.ID, Input: json.RawMessage(`{"Text":"continue"}`)}); err != nil {
		t.Fatal(err)
	}
	old := claimStepTest(t, db, "original")
	if err := db.MarkPersonalComputerUsed(ctx, old); err != nil {
		t.Fatal(err)
	}
	if err := db.ReleaseRunLease(ctx, old); err != nil {
		t.Fatal(err)
	}
	got, err := next.ExecuteRunStep(ctx, claimStepTest(t, db, "replacement"))
	if err != nil || got.Status != store.RunWaitingTimer || got.WakeAt.IsZero() || got.CrashTakeoverCount != 0 || !got.PersonalComputerUsed {
		t.Fatalf("expected a scheduled computer retry: status %s, error %v", got.Status, err)
	}
	got, err = last.ExecuteRunStep(ctx, claimStepTest(t, db, "last"))
	if err != nil || got.Status != store.RunFailed || got.LastError != "remote_retry_limit" || got.Interaction != nil || got.CrashTakeoverCount != 0 {
		t.Fatalf("expected finite computer recovery: %s %q %v", got.Status, got.LastError, err)
	}
}

func TestDurableTurnKeepsBarrierUsageAndReceiptsAcrossReplicas(t *testing.T) {
	ctx := context.Background()
	db := store.NewMemory()
	queue := &controlledRuns{RunStore: db}
	f := &fixtures{}
	requests := 0
	model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		requests++
		if err := emit(providers.ChatDelta{Usage: &providers.Usage{InputTokens: int64(requests * 10), OutputTokens: 2, CachedPromptTokens: int64(requests * 3)}}); err != nil {
			return err
		}
		switch requests {
		case 1:
			return batch(emit, call("defer", "inspect", "{}"), call("guide", "load_skills", `{"skills":[{"skill_name":"guide"}]}`))
		case 2:
			var results []providers.Message
			for _, m := range r.Messages {
				if m.Role == api.Tool {
					results = append(results, m)
				}
			}
			if len(results) != 2 || results[0].ToolCallID != "defer" || results[0].Parts[0].Text != deferredForGuidance || results[1].ToolCallID != "guide" || f.loads.Load() != 1 || f.ops.Load() != 0 {
				return errors.New("guidance batch was not completed before retry")
			}
			return batch(emit, call("inspect", "inspect", "{}"))
		case 3:
			if r.Messages[len(r.Messages)-1].ToolCallID != "inspect" {
				return errors.New("lost checkpointed receipt")
			}
			return finish(emit)
		default:
			return fmt.Errorf("unexpected model replay %d", requests)
		}
	}}
	a, b, s := durableReplicas(t, db, queue, f, model)
	input := TurnInput{Text: "use the guide"}
	r, err := a.SubmitRun(ctx, s.Owner, s.ID, "same-message", input)
	if err != nil {
		t.Fatal(err)
	}
	duplicate, err := b.SubmitRun(ctx, s.Owner, s.ID, "same-message", input)
	if err != nil || r.ID != duplicate.ID {
		t.Fatal(duplicate, err)
	}
	r = claimStepTest(t, db, "A")
	worker := a
	swaps := 0
	for i := 0; i < 12 && r.Status == store.RunRunning; i++ {
		r, err = worker.ExecuteRunStep(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		// Lose one replica after the model calls commit, and another after
		// the external tool's effect and receipt both commit.
		if r.Status == store.RunRunning && ((swaps == 0 && requests == 1) || (swaps == 1 && f.ops.Load() == 1)) {
			if err := db.ReleaseRunLease(ctx, r); err != nil {
				t.Fatal(err)
			}
			if worker == a {
				worker = b
			} else {
				worker = a
			}
			swaps++
			r = claimStepTest(t, db, fmt.Sprintf("generation-%d", swaps+1))
		}
	}
	if r.Status != store.RunCompleted || swaps != 2 || requests != 3 || r.CachedPromptTokens != 18 || f.ops.Load() != 1 || f.loads.Load() != 1 {
		t.Fatalf("result %+v, swaps %d models %d operations %d loads %d", r, swaps, requests, f.ops.Load(), f.loads.Load())
	}
	events, err := db.History(ctx, s.Owner, s.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var roles []api.Role
	steps := 0
	for i, e := range events {
		if e.Seq != uint64(i+1) {
			t.Fatalf("history gap %+v", e)
		}
		roles = append(roles, e.Role)
		if e.Role == api.Assistant {
			steps++
			if e.InputTokens != uint64(steps*10) || e.OutputTokens != 2 || e.CachedPromptTokens != uint64(steps*3) {
				t.Fatalf("assistant usage %+v", e)
			}
		} else if e.InputTokens != 0 || e.OutputTokens != 0 {
			t.Fatalf("usage counted twice %+v", e)
		}
	}
	if !slices.Equal(roles, []api.Role{api.User, api.Assistant, api.Tool, api.Tool, api.Assistant, api.Tool, api.Assistant}) {
		t.Fatal(roles)
	}
	log, err := db.ListRunEvents(ctx, s.Owner, s.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var trace []string
	for i, e := range log {
		if e.RunID != r.ID || e.Seq != uint64(i+1) {
			t.Fatal(e)
		}
		if e.Type != "run.status" {
			trace = append(trace, e.Type)
		}
	}
	if !slices.Equal(trace, []string{"turn.started", "model.started", "model.usage", "tool.call", "tool.call", "tool.result", "agent.tool.started", "tool.result", "model.started", "model.usage", "tool.call", "agent.tool.started", "tool.result", "model.started", "model.usage", "text.delta", "turn.completed"}) {
		t.Fatalf("journal trace %v", trace)
	}
}

func TestDurableUncertainToolEffectAwaitsReconciliation(t *testing.T) {
	ctx := context.Background()
	db := store.NewMemory()
	queue := &controlledRuns{RunStore: db, dropToolCommit: true}
	f := &fixtures{}
	modelCalls := 0
	model := scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		modelCalls++
		return batch(emit, call("once", "inspect", "{}"))
	}}
	a, b, s := durableReplicas(t, db, queue, f, model)
	r, err := a.SubmitRun(ctx, s.Owner, s.ID, "effect", TurnInput{Text: "do once"})
	if err != nil {
		t.Fatal(err)
	}
	intentRecorded := false
	f.invoke = func(context.Context, providers.ToolCall) (json.RawMessage, error) {
		current, err := db.GetRun(ctx, s.Owner, r.ID)
		var checkpoint runCheckpoint
		intentRecorded = err == nil && json.Unmarshal(current.Checkpoint, &checkpoint) == nil && checkpoint.IntentEpoch == 1 && len(checkpoint.Calls) == 1 && checkpoint.NextCall == 0 && checkpoint.Calls[0].ID == "once"
		return json.RawMessage(`{"done":true}`), nil
	}
	r = claimStepTest(t, db, "A")
	for i := 0; i < 3; i++ {
		r, err = a.ExecuteRunStep(ctx, r)
		if err != nil {
			break
		}
	}
	if !errors.Is(err, errCheckpointIO) || r.CheckpointStep != 3 || f.ops.Load() != 1 || !intentRecorded {
		t.Fatal(r, err, f.ops.Load(), intentRecorded)
	}
	if err = db.ReleaseRunLease(ctx, r); err != nil {
		t.Fatal(err)
	}
	r = claimStepTest(t, db, "B")
	r, err = b.ExecuteRunStep(ctx, r)
	if err != nil || r.Status != store.RunWaitingApproval || r.LeaseOwner != "" || r.LeaseEpoch != 2 || f.ops.Load() != 1 || modelCalls != 1 {
		t.Fatal(r, err, f.ops.Load(), modelCalls)
	}
	if again, err := db.ClaimRun(ctx, "C", time.Minute); err != nil || again != nil {
		t.Fatal("unconfirmed operation automatically resumed", again, err)
	}
	history, err := db.History(ctx, s.Owner, s.ID, 0, 10)
	if err != nil || len(history) != 2 || history[1].Role != api.Assistant || history[1].Modality != api.ToolUse {
		t.Fatal(history, err)
	}
}
