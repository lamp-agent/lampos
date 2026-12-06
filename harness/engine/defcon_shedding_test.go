package engine

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/providers"
)

func TestDefconLexicalRecallDoesNotProbeVectorsOrCallEmbedding(t *testing.T) {
	c, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restore)
	if err = c.Override(t.Context(), defcon.CoreSurvival); err != nil {
		t.Fatal(err)
	}
	db := store.NewMemory()
	_, session, err := db.EnsureDot(t.Context(), api.Scope{TenantID: "t", UserID: "u"})
	if err != nil {
		t.Fatal(err)
	}
	probe := &checkpointMemoryProbe{}
	embed := &draftEmbedding{}
	h, err := New(Config{Store: db, Memory: db, Agents: db.AgentRegistry(), TemporalMemory: probe, MemoryEmbedding: embed,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	rows, err := h.searchPersonalMemories(t.Context(), session, HarnessProfile{MemoryPolicy: registry.GlobalAndAgent}, "notebook", false)
	if err != nil || len(rows) != 1 || probe.query != "notebook" || probe.searches != 1 || probe.probes != 0 || embed.calls.Load() != 0 {
		t.Fatalf("rows %v query %s probes %d embeddings %d err %v", rows, probe.query, probe.probes, embed.calls.Load(), err)
	}
}

// A durable approval is accepted before maintenance begins. The replacement
// worker keeps its lease fence and reuses the approved interaction on resume.
func TestDefconHoldsApprovedCodeMutationAcrossWorkerHandoff(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	queue := &crashCodeStore{RunStore: db, crashAt: 3, before: true}
	reg := &codeSequenceRegistry{classes: map[string]api.SideEffectClass{"lookup": api.ExternalMutation}}
	calls := []providers.ToolCall{codeCall("script", fiveCalls)}
	h, s := newCodeTestHarness(t, db, queue, reg, nil, calls)
	if _, err := h.SubmitRun(ctx, s.Owner, s.ID, "approved", TurnInput{Text: "run"}); err != nil {
		t.Fatal(err)
	}
	run, err := untilCodeStops(t, h, claimStepTest(t, db, "first"))
	if !errors.Is(err, errCheckpointIO) {
		t.Fatal(err, run.Status)
	}
	if err = db.ReleaseRunLease(ctx, run); err != nil {
		t.Fatal(err)
	}
	run, err = untilCodeStops(t, h, claimStepTest(t, db, "recovered"))
	if err != nil || run.Status != store.RunWaitingApproval {
		t.Fatal(err, run.Status)
	}
	if _, err = db.DecideInteraction(ctx, s.Owner, run.ID, interactiveDecision(run, store.Approve)); err != nil {
		t.Fatal(err)
	}
	approved := claimStepTest(t, db, "approved")
	prefix := slices.Clone(reg.executed)
	ctl, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(ctl)
	if err != nil {
		t.Fatal(err)
	}
	defer restore()
	if err = ctl.Override(ctx, defcon.SafeReadonly); err != nil {
		t.Fatal(err)
	}
	paused, err := h.ExecuteRunStep(ctx, approved)
	if !errors.Is(err, fault.ErrMaintenance) || paused.CheckpointStep != approved.CheckpointStep || !slices.Equal(prefix, reg.executed) {
		t.Fatal("dispatched approved call during maintenance", err, reg.executed)
	}
	if err = db.ReleaseRunLease(ctx, approved); err != nil {
		t.Fatal(err)
	}
	if taken, e := db.ClaimRun(ctx, "should-wait", time.Minute); e != nil || taken != nil {
		t.Fatal(taken, e)
	}
	if err = ctl.Override(ctx, defcon.Normal); err != nil {
		t.Fatal(err)
	}
	run, err = untilCodeStops(t, h, claimStepTest(t, db, "after-recovery"))
	if err != nil || run.Status != store.RunCompleted || !slices.Equal(reg.executed, []int{1, 2, 3, 3, 4, 5}) {
		t.Fatal("lost approved retry or replayed earlier calls", err, run.Status, reg.executed)
	}
}
