package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/providers"
)

func TestObservedRouteAfterProviderFailures(t *testing.T) {
	for _, durable := range []bool{false, true} {
		name := "direct"
		if durable {
			name = "durable"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			db := store.NewMemory()
			h, _, session := durableReplicas(t, db, &controlledRuns{RunStore: db}, &fixtures{}, providers.Loopback{})
			h.cfg.ModelRouter = providers.NewRouter(providers.RouterConfig{Enabled: true}, nil)
			var calls []providers.Role
			h.cfg.Chat = func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
				return scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
					calls = append(calls, role)
					if role == providers.Frontier {
						return fault.New(fault.TransientUpstream, api.ErrUnavailable)
					}
					return finish(emit)
				}}, nil
			}
			for i, key := range []string{"one", "two", "three", "four", "five"} {
				input := TurnInput{Text: "Design a distributed concurrency architecture and debug deadlocks"}
				if !durable {
					err := h.RunTurn(ctx, session.Owner, session.ID, input, nil)
					if (err != nil) != (i < 4) {
						t.Fatalf("direct call %d roles %v err %v", i, calls, err)
					}
				} else {
					if _, err := h.SubmitRun(ctx, session.Owner, session.ID, key, input); err != nil {
						t.Fatal(err)
					}
					run, err := untilCodeStops(t, h, claimStepTest(t, db, "runtime"))
					want := store.RunFailed
					if i == 4 {
						want = store.RunCompleted
					}
					if err != nil || run.Status != want {
						t.Fatalf("turn %d status %s roles %v err %v", i, run.Status, calls, err)
					}
				}
			}
			if !slices.Equal(calls, []providers.Role{providers.Frontier, providers.Frontier, providers.Frontier, providers.Frontier, providers.DotChat}) {
				t.Fatal(calls)
			}
		})
	}
}

func TestDurableModelRouteCheckpointAndDefcon(t *testing.T) {
	ctx := t.Context()
	controller, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(controller)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restore)

	db := store.NewMemory()
	a, b, session := durableReplicas(t, db, &controlledRuns{RunStore: db}, &fixtures{}, providers.Loopback{})
	var roles []providers.Role
	for _, node := range []*DynamicHarness{a, b} {
		node.cfg.ModelRouter = providers.NewRouter(providers.RouterConfig{Enabled: true}, nil)
		node.cfg.Chat = func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
			return scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				roles = append(roles, role)
				if len(roles) == 1 {
					return batch(emit, call("inspect-1", "inspect", "{}"))
				}
				return finish(emit)
			}}, nil
		}
	}
	if _, err := a.SubmitRun(ctx, session.Owner, session.ID, "router-takeover", TurnInput{
		Text: "read this", Overrides: RunOverrides{ModelTier: providers.TierFrontier},
	}); err != nil {
		t.Fatal(err)
	}
	run := claimStepTest(t, db, "A")
	execute := func(node *DynamicHarness, modelStep int, tier providers.ModelTier, calls, commits int) runCheckpoint {
		t.Helper()
		previous := run.CheckpointStep
		next, err := node.ExecuteRunStep(ctx, run)
		if err != nil {
			t.Fatal(err)
		}
		run = next
		var c runCheckpoint
		if err := json.Unmarshal(run.Checkpoint, &c); err != nil {
			t.Fatal(err)
		}
		if run.CheckpointStep != previous+commits || c.ModelStep != modelStep || c.ModelRoute.Tier != tier || len(roles) != calls {
			t.Fatalf("checkpoint %d (+%d), model step %d, route %#v, model calls %v", run.CheckpointStep, run.CheckpointStep-previous, c.ModelStep, c.ModelRoute, roles)
		}
		return c
	}
	execute(a, 1, "", 0, 1) // User event.
	execute(a, 1, providers.TierFrontier, 0, 1)
	if err := db.ReleaseRunLease(ctx, run); err != nil {
		t.Fatal(err)
	}
	run = claimStepTest(t, db, "B")
	if err := controller.Override(ctx, defcon.CoreSurvival); err != nil {
		t.Fatal(err)
	}
	if c := execute(b, 1, providers.TierEconomy, 0, 1); c.ModelRoute.Reason != "defcon" {
		t.Fatal(c.ModelRoute)
	}
	execute(b, 1, providers.TierEconomy, 1, 1)
	if err := controller.Override(ctx, defcon.Normal); err != nil {
		t.Fatal(err)
	}
	execute(b, 2, providers.TierEconomy, 1, 2) // Tool intent and receipt.
	execute(b, 2, providers.TierEconomy, 2, 1)
	if run.Status != store.RunCompleted || !slices.Equal(roles, []providers.Role{providers.Economy, providers.Economy}) {
		t.Fatalf("run %s used roles %v", run.Status, roles)
	}
}

func TestTurnRoutingEscalatesAfterRecoverableFailures(t *testing.T) {
	recorder := runtimeRecorder(t)
	var roles []providers.Role
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"inspect"}
	tool := &fixtures{invoke: func(context.Context, providers.ToolCall) (json.RawMessage, error) {
		return nil, fault.New(fault.CognitiveRecoverable, nil)
	}}
	h, session := setup(t, Config{
		Primary: p, Tools: tool, ModelRouter: providers.NewRouter(providers.RouterConfig{Enabled: true}, nil),
		Chat: func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
			roles = append(roles, role)
			return scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				switch len(roles) {
				case 1:
					return batch(emit, call("first", "inspect", `{"value":1}`))
				case 2:
					return batch(emit, call("second", "inspect", `{"value":2}`))
				default:
					return finish(emit)
				}
			}}, nil
		},
	})
	err := h.RunTurn(t.Context(), session.Owner, session.ID, TurnInput{Text: "Check this"}, nil)
	if err != nil || !slices.Equal(roles, []providers.Role{providers.Economy, providers.Economy, providers.DotChat}) {
		t.Fatalf("turn error = %v, routes = %v", err, roles)
	}
	var labels [][2]string
	for _, span := range recorder.Ended() {
		if span.Name() == "lamp.agent.step" {
			labels = append(labels, [2]string{spanValue(span, "lamp.router.tier"), spanValue(span, "lamp.router.reason")})
		}
	}
	if !slices.Equal(labels, [][2]string{{"economy", "simple"}, {"economy", "simple"}, {"standard", "tool_failures"}}) {
		t.Fatalf("model span labels = %v", labels)
	}
}

func TestModelRoutingBudgetReadsRunAndDailyAllowance(t *testing.T) {
	scope := quota.Scope{Tenant: "tenant", Agent: "agent", User: "user", Run: "run", CreatedAt: time.Now()}
	for _, tt := range []struct {
		name      string
		limits    quota.Limits
		spent     int64
		otherRun  bool
		constrain bool
	}{
		{name: "run with headroom", limits: quota.Limits{MaxRunTokens: 100}, spent: 79},
		{name: "run at threshold", limits: quota.Limits{MaxRunTokens: 100}, spent: 80, constrain: true},
		{name: "daily from other run", limits: quota.Limits{AgentDailyTokens: 100}, spent: 85, otherRun: true, constrain: true},
		{name: "run isolated", limits: quota.Limits{MaxRunTokens: 100}, spent: 85, otherRun: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ledger := quota.NewMemory()
			owner := scope
			if tt.otherRun {
				owner.Run = "other-run"
			}
			if _, err := ledger.Reserve(t.Context(), owner, tt.limits, quota.Charge{Operation: "previous", Prompt: tt.spent - 1, Output: 1}); err != nil {
				t.Fatal(err)
			}
			m := &runMeter{scope: scope, limits: tt.limits, ledger: ledger}
			ctx := context.WithValue(t.Context(), meterKey{}, m)
			if got := routeBudgetPressure(ctx); got != tt.constrain {
				t.Fatalf("budget pressure = %t, want %t", got, tt.constrain)
			}
			if err := ledger.Check(ctx, scope, tt.limits); err != nil {
				t.Fatalf("threshold probe changed quota: %v", err)
			}
		})
	}
}

func TestModelRoutingAgentOptInAndRequestTierCeiling(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	catalog := db.AgentRegistry()
	owner := api.Scope{TenantID: "router", UserID: "owner"}
	_, defaultSession, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	policy := registry.Version{SystemPrompt: "Answer the user.", HarnessDefaults: registry.HarnessDefaults{ModelTier: providers.TierStandard}}
	const agent = "router-companion"
	if _, err = catalog.Create(ctx, owner, registry.Definition{ID: agent, Visibility: registry.Private, Archetype: registry.Companion}, policy); err != nil {
		t.Fatal(err)
	}
	if _, err = catalog.Install(ctx, owner, agent, registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	session, err := db.OpenAgentSession(ctx, owner, agent, "")
	if err != nil {
		t.Fatal(err)
	}
	var roles []providers.Role
	h, err := New(Config{Store: db, Agents: catalog, ModelRouter: providers.NewRouter(providers.RouterConfig{}, nil),
		Chat: func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
			roles = append(roles, role)
			return scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				return finish(emit)
			}}, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	turn := func(id string, tier providers.ModelTier) error {
		return h.RunTurn(ctx, owner, id, TurnInput{Text: "hi", Overrides: RunOverrides{ModelTier: tier}}, nil)
	}
	if err := turn(defaultSession.ID, providers.TierEconomy); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("a request opted in without authorization: %v", err)
	}
	if err := turn(session.ID, providers.TierFrontier); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("a request widened the Agent tier: %v", err)
	}
	if err := turn(session.ID, "invalid"); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("invalid tier accepted: %v", err)
	}
	if err := turn(session.ID, ""); err != nil {
		t.Fatal(err)
	}
	if err := turn(session.ID, providers.TierEconomy); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(roles, []providers.Role{providers.DotChat, providers.Economy}) {
		t.Fatalf("routes = %v", roles)
	}
}
