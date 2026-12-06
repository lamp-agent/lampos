package engine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/resilience"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
	"github.com/lamp-agent/lampos/providers"
)

func TestSignedDrillAbortsOnlyAfterCommittedCheckpoint(t *testing.T) {
	for _, tc := range []struct {
		point chaos.Point
		phase string
	}{
		{chaos.AbortModelSaved, phaseModelSaved},
		{chaos.AbortToolDispatch, phaseDispatching},
	} {
		t.Run(tc.phase, func(t *testing.T) {
			db := store.NewMemory()
			o := api.Scope{TenantID: "drill_checkpoint", UserID: "drill_user"}
			scope, err := traffic.ForOwner(o.TenantID, o.UserID)
			if err != nil {
				t.Fatal(err)
			}
			keys, err := identity.NewDevelopmentAuthoritiesWithClock(time.Now)
			if err != nil {
				t.Fatal(err)
			}
			auth := keys[identity.Gateway]
			gate, err := chaos.NewGate(true, auth)
			if err != nil {
				t.Fatal(err)
			}
			token, err := auth.MintChaosToken(identity.ChaosGrant{Compartment: scope, FaultRules: []string{string(tc.point)}}, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			ctx, err := gate.Admit(t.Context(), scope, token)
			if err != nil {
				t.Fatal(err)
			}
			_, session, err := db.EnsureDot(ctx, o)
			if err != nil {
				t.Fatal(err)
			}
			sink, err := resilience.NewShadowToolSink(resilience.ShadowConfig{Tools: map[string]resilience.DrillTool{
				"inspect": {Parameters: json.RawMessage(`{"type":"object"}`), Effect: api.ReadOnly, Result: json.RawMessage(`{"value":1}`)},
			}})
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			model := scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				calls++
				if calls == 1 {
					return batch(emit, call("drill-read", "inspect", "{}"))
				}
				return finish(emit)
			}}
			p := DefaultPrimaryProfile()
			p.ToolNames = []string{"inspect"}
			makeReplica := func(id string, g *chaos.Gate) *DynamicHarness {
				h, err := NewProfileFixture(Config{Store: db, Durable: &controlledRuns{RunStore: db}, DrillChaos: g, WorkerCompartment: scope, ShadowTools: sink, Primary: p, RuntimeID: id,
					Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
					ResumeComputer: func(context.Context, api.Scope) error {
						t.Error("restored a production workspace for a shadow lease")
						return api.ErrForbidden
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(h.Close)
				return h
			}
			first := makeReplica("first", gate)
			if _, err = first.SubmitRun(ctx, o, session.ID, "scoped-handoff", TurnInput{Text: "inspect fixture"}); err != nil {
				t.Fatal(err)
			}
			worker, err := traffic.WithContext(t.Context(), scope)
			if err != nil {
				t.Fatal(err)
			}
			advance := func(h *DynamicHarness, r store.Run) (store.Run, error) {
				for range 20 {
					next, e := h.ExecuteRunStep(worker, r)
					if e != nil || next.Status != store.RunRunning {
						return next, e
					}
					r = next
				}
				t.Fatal("synthetic worker did not reach a boundary")
				return r, nil
			}
			initial, err := db.ClaimRun(worker, "first", time.Minute)
			if err != nil || initial == nil {
				t.Fatalf("first claim: %v %v", initial, err)
			}
			r, err := advance(first, *initial)
			if !errors.Is(err, chaos.ErrCheckpoint) || calls != 1 {
				t.Fatalf("stop: err=%v status=%s calls=%d", err, r.Status, calls)
			}
			persisted, err := db.GetRun(ctx, o, r.ID)
			if err != nil || persisted.CheckpointPhase != tc.phase || persisted.Status != store.RunRunning {
				t.Fatalf("persisted phase=%s status=%s err=%v", persisted.CheckpointPhase, persisted.Status, err)
			}
			// Expire only this synthetic lease. A replacement process has never
			// seen the old gate's optional fault plan.
			if err = db.MarkPersonalComputerUsed(worker, r); err != nil {
				t.Fatal(err)
			}
			if err = db.RenewRunLease(worker, r, time.Millisecond); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(2 * time.Second)
			var claim *store.Run
			for claim == nil && time.Now().Before(deadline) {
				claim, err = db.ClaimRun(worker, "replacement", time.Minute)
				if err != nil {
					t.Fatal(err)
				}
				if claim == nil {
					time.Sleep(time.Millisecond)
				}
			}
			if claim == nil || claim.LeaseEpoch <= r.LeaseEpoch || claim.CrashTakeoverCount != 1 {
				t.Fatalf("takeover: %+v", claim)
			}
			// The saved proposal is completed and the model is called once
			// more for the final answer, exactly as on an uninterrupted run.
			rescued, err := advance(makeReplica("replacement", nil), *claim)
			if err != nil || rescued.Status != store.RunCompleted || calls != 2 {
				t.Fatalf("rescue: status=%s err=%v calls=%d", rescued.Status, err, calls)
			}
		})
	}
}
