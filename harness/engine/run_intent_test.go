package engine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type classifiedFixture struct {
	*fixtures
	class api.SideEffectClass
}

func (f *classifiedFixture) SideEffect(context.Context, api.Scope, string) (api.SideEffectClass, error) {
	return f.class, nil
}

func TestSavedIntentRecoveryUsesOriginalEffectClassAndKey(t *testing.T) {
	for _, tc := range []struct {
		name           string
		initial, after api.SideEffectClass
		pause          bool
	}{
		{"read", api.ReadOnly, api.ReadOnly, false},
		{"idempotent registry", api.Idempotent, api.Idempotent, false},
		{"external", api.ExternalMutation, api.ExternalMutation, true},
		{"declaration changed", api.ReadOnly, api.ExternalMutation, true},
		{"external declaration replaced", api.ExternalMutation, api.ReadOnly, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db := store.NewMemory()
			queue := &controlledRuns{RunStore: db, dropToolCommit: true}
			reg := &classifiedFixture{fixtures: &fixtures{}, class: tc.initial}
			var keys []string
			reg.invoke = func(ctx context.Context, _ providers.ToolCall) (json.RawMessage, error) {
				keys = append(keys, api.ToolIdempotencyKeyFromContext(ctx))
				return json.RawMessage(`{"result":"ok"}`), nil
			}
			modelCalls := 0
			var model scriptModel
			model.next = func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				modelCalls++
				if modelCalls == 1 {
					return batch(emit, call("operation", "inspect", "{}"))
				}
				return finish(emit)
			}
			a, b, s := durableReplicas(t, db, queue, reg.fixtures, model)
			a.cfg.Tools, b.cfg.Tools = reg, reg
			r, err := a.SubmitRun(ctx, s.Owner, s.ID, "run", TurnInput{Text: "inspect"})
			if err != nil {
				t.Fatal(err)
			}
			key := api.ToolIdempotencyKey(r.ID, 1, "operation")
			r = claimStepTest(t, db, "A")
			for _, expected := range []string{phaseCommitted, phaseModelSaved} {
				r, err = a.ExecuteRunStep(ctx, r)
				if err != nil {
					t.Fatal(err)
				}
				var cp runCheckpoint
				if err := json.Unmarshal(r.Checkpoint, &cp); err != nil || cp.Phase != expected {
					t.Fatal(cp, err)
				}
			}
			r, err = a.ExecuteRunStep(ctx, r)
			if !errors.Is(err, errCheckpointIO) || len(keys) != 1 || keys[0] != key {
				t.Fatal(r, keys, err)
			}
			var intent runCheckpoint
			if err := json.Unmarshal(r.Checkpoint, &intent); err != nil || intent.Phase != phaseDispatching || intent.ToolIntent == nil || intent.ToolIntent.Key != key || intent.ToolIntent.Class != tc.initial || intent.ToolIntent.RequestHash != toolFingerprint(intent.Calls[0]) {
				t.Fatal(intent, err)
			}
			reg.class = tc.after
			if err = db.ReleaseRunLease(ctx, r); err != nil {
				t.Fatal(err)
			}
			r = claimStepTest(t, db, "B")
			r, err = b.ExecuteRunStep(ctx, r)
			if err != nil {
				t.Fatal(err)
			}
			if modelCalls != 1 {
				t.Fatal("repeated saved model turn", modelCalls)
			}
			if tc.pause {
				if r.Status != store.RunWaitingApproval || r.Interaction == nil || len(keys) != 1 {
					t.Fatal(r, keys)
				}
				if tc.initial == api.ExternalMutation && tc.after == tc.initial {
					if r.LastError != store.UncertainSideEffect {
						t.Fatal("missing precise external retry confirmation")
					}
					before := interactiveDecision(r, store.Approve)
					if _, err = db.DecideInteraction(ctx, s.Owner, r.ID, before); err != nil {
						t.Fatal(err)
					}
					queue.dropToolCommit = true
					r = claimStepTest(t, db, "C")
					r, err = b.ExecuteRunStep(ctx, r)
					if !errors.Is(err, errCheckpointIO) || len(keys) != 2 || keys[1] != key {
						t.Fatal(r, keys, err)
					}
					var dispatched runCheckpoint
					if err = json.Unmarshal(r.Checkpoint, &dispatched); err != nil || dispatched.Decision != nil || dispatched.IntentEpoch != r.LeaseEpoch {
						t.Fatal(dispatched, err)
					}
					if err = db.ReleaseRunLease(ctx, r); err != nil {
						t.Fatal(err)
					}
					r = claimStepTest(t, db, "D")
					r, err = a.ExecuteRunStep(ctx, r)
					if err != nil || r.Status != store.RunWaitingApproval || r.Interaction == nil || r.Interaction.InteractionID == before.InteractionID || len(keys) != 2 || modelCalls != 1 {
						t.Fatal("approved retry was reused", r, keys, modelCalls, err)
					}
					// Metadata may change after the owner has authorized a second retry.
					// The pending effect retains the original arguments in reconciliation.
					edited := interactiveDecision(r, store.ModifyAndApprove)
					edited.ModifiedArgs = json.RawMessage("{\"changed\":true}")
					if _, err := db.DecideInteraction(ctx, s.Owner, r.ID, edited); err != nil {
						t.Fatal(err)
					}
					reg.class = api.ReadOnly
					r, err = b.ExecuteRunStep(ctx, claimStepTest(t, db, "reclassified"))
					if err != nil || r.Interaction == nil || r.Interaction.RiskReason != reconciliationRequired || string(r.Interaction.ProposedArgs) != "{}" || len(keys) != 2 {
						t.Fatal("reclassification reused the old authorization", r.Status, err)
					}
					if _, err := db.DecideInteraction(ctx, s.Owner, r.ID, interactiveDecision(r, store.Approve)); !errors.Is(err, api.ErrConflict) {
						t.Fatal("reconciliation retried changed tool", err)
					}
					d := interactiveDecision(r, store.Reject)
					d.Feedback = "verified externally"
					if _, err := db.DecideInteraction(ctx, s.Owner, r.ID, d); err != nil {
						t.Fatal(err)
					}
					r, err = untilCodeStops(t, b, claimStepTest(t, db, "reconciled"))
					if err != nil || r.Status != store.RunCompleted || len(keys) != 2 {
						t.Fatal(r.Status, err, keys)
					}

				} else if r.LastError != reconciliationRequired || len(r.Interaction.AllowedDecisions) != 1 || r.Interaction.AllowedDecisions[0] != store.Reject {
					t.Fatal("changed registry class should not permit an automatic retry proposal")
				}
			} else if r.Status != store.RunRunning || len(keys) != 2 || keys[1] != key {
				t.Fatal(r, keys)
			}
		})
	}
}

type attachedJobFixture struct {
	jobToolFixture
	executed map[string]bool
}

func TestDispatchCheckpointRequiresPinnedSkillEvidence(t *testing.T) {
	call := call("call-id", "run_skill_script", `{"skill":"report","path":"scripts/run.py"}`)
	const run = "run"
	intent := dispatchIntent{Route: jobRoute, Class: api.Idempotent, Key: api.ToolIdempotencyKey(run, 1, call.ID), RequestHash: toolFingerprint(call),
		BundleDigest: "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}
	cp := runCheckpoint{Phase: phaseDispatching, ModelStep: 1, OriginSeq: 1, WindowSeqs: []uint64{1, 2}, IntentEpoch: 1, Calls: []providers.ToolCall{call}, ToolIntent: &intent}
	if err := cp.validatePhase(run); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*dispatchIntent){
		func(i *dispatchIntent) { i.BundleDigest = "" },
		func(i *dispatchIntent) { i.Key = "unbound-key" },
		func(i *dispatchIntent) { i.Route = directRoute },
		func(i *dispatchIntent) { i.RequestHash = toolFingerprint(providers.ToolCall{Name: "other"}) },
	} {
		changed := intent
		change(&changed)
		cp.ToolIntent = &changed
		if !errors.Is(cp.validatePhase(run), errInvalidCheckpoint) {
			t.Fatal("accepted incomplete dispatch evidence", changed)
		}
	}
}

func (f *attachedJobFixture) StartToolJob(_ context.Context, _ api.Scope, _, key string, _ providers.ToolCall) (hands.JobReceipt, error) {
	f.starts++
	f.op = key
	f.executed[key] = true
	return hands.JobReceipt{ID: "fixed", Status: hands.JobSucceeded, Result: &hands.Result{Stdout: "once"}}, nil
}

func TestHandsLostReceiptReattachesOnlyFromCurrentCheckpoint(t *testing.T) {
	for _, tc := range []struct {
		name    string
		invalid bool
	}{{"current dispatch intent", false}, {"missing journal phase", true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db := store.NewMemory()
			queue := &controlledRuns{RunStore: db, dropToolCommit: !tc.invalid}
			jobs := &attachedJobFixture{executed: make(map[string]bool)}
			calls := 0
			model := scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				calls++
				return batch(emit, call("command", "computer_exec", "{}"))
			}}
			a, b, s := durableReplicas(t, db, queue, &fixtures{}, model)
			for _, h := range []*DynamicHarness{a, b} {
				h.cfg.Primary.ToolNames = []string{"computer_exec"}
				h.cfg.Primary.ComputerAccess = true
				h.cfg.Tools = jobs
				h.cfg.RemoteTools = jobs
			}
			r, err := a.SubmitRun(ctx, s.Owner, s.ID, "job", TurnInput{Text: "do work"})
			if err != nil {
				t.Fatal(err)
			}
			r = claimStepTest(t, db, "A")
			for range 2 {
				r, err = a.ExecuteRunStep(ctx, r)
				if err != nil {
					t.Fatal(err)
				}
			}
			key := api.ToolIdempotencyKey(r.ID, 1, "command")
			var unsupported json.RawMessage
			if tc.invalid {
				var cp map[string]any
				if err = json.Unmarshal(r.Checkpoint, &cp); err != nil {
					t.Fatal(err)
				}
				delete(cp, "phase")
				cp["IntentEpoch"] = r.LeaseEpoch
				raw, _ := json.Marshal(cp)
				unsupported = raw
				r, err = db.CommitRunStep(ctx, r, store.RunStep{Status: store.RunRunning, Checkpoint: raw})
				if err != nil {
					t.Fatal(err)
				}
			} else {
				r, err = a.ExecuteRunStep(ctx, r)
				if !errors.Is(err, errCheckpointIO) {
					t.Fatal(err)
				}
			}
			if err = db.ReleaseRunLease(ctx, r); err != nil {
				t.Fatal(err)
			}
			second, err := db.ClaimRun(ctx, "B", time.Minute)
			if err != nil || second == nil {
				t.Fatal(second, err)
			}
			r, err = b.ExecuteRunStep(ctx, *second)
			if tc.invalid {
				if err != nil || r.Status != store.RunFailed || r.LastError != "invalid run checkpoint" || calls != 1 || jobs.starts != 0 || string(r.Checkpoint) != string(unsupported) {
					t.Fatal("unsupported checkpoint dispatched or lost its evidence", r.Status, r.LastError, jobs.starts, calls, err)
				}
				return
			}
			if err != nil || r.Status != store.RunRunning || calls != 1 || jobs.starts != 2 || jobs.op != key || len(jobs.executed) != 1 {
				t.Fatal(r, err, calls, jobs)
			}
		})
	}
}
