package engine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestKernelRequiresAgentRegistry(t *testing.T) {
	db := store.NewMemory()
	_, err := New(Config{Store: db, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	if !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("kernel accepted incomplete configuration: %v", err)
	}
}

func TestDurablePublicationDuringModelPreparationStopsInference(t *testing.T) {
	ctx := t.Context()
	f := newAgentSpecFixture(t, nil)
	var calls int
	h, err := New(Config{
		Store: f.db, Agents: f.agents, Skills: f.h.cfg.Skills, Durable: &controlledRuns{RunStore: f.db},
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			_, err := f.agents.Publish(ctx, f.a.Owner, f.a.AgentID, registry.Version{SystemPrompt: "updated instructions"})
			return scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				calls++
				return finish(emit)
			}}, err
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	if _, err := h.SubmitRun(ctx, f.a.Owner, f.a.ID, "publication", TurnInput{Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	run, err := untilCodeStops(t, h, claimStepTest(t, f.db, "worker"))
	if err != nil || run.Status != store.RunFailed || run.LastError != "authorization denied" || calls != 0 {
		t.Fatalf("run %s, reason %q, provider calls %d, error %v", run.Status, run.LastError, calls, err)
	}
}

func TestPublicationRevokesCheckpointedToolProposal(t *testing.T) {
	t.Run("before_approval", func(t *testing.T) { exerciseProposalRevocation(t, false) })
	t.Run("after_human_approval", func(t *testing.T) { exerciseProposalRevocation(t, true) })
}

func TestPublicationAfterProjectionStopsModelDispatch(t *testing.T) {
	for _, driver := range []string{"text", "voice"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			var calls int
			f := newAgentSpecFixture(t, func(_ context.Context, _ providers.Role, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				calls++
				return finish(emit)
			})
			publish := func() error {
				_, err := f.agents.Publish(ctx, f.a.Owner, f.a.AgentID, registry.Version{SystemPrompt: "updated instructions"})
				return err
			}
			var err error
			if driver == "text" {
				err = f.h.RunTurn(ctx, f.a.Owner, f.a.ID, TurnInput{Text: "hello"}, func(e Event) error {
					if e.Type == "turn.started" {
						return publish()
					}
					return nil
				})
			} else {
				wire := &testStream{events: make(chan providers.RealtimeEvent)}
				close(wire.events)
				rp := &realtimeFixture{stream: wire}
				f.h.cfg.Realtime = func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
					return rp, publish()
				}
				err = (StreamDriver{f.h}).Run(ctx, CallRequest{Owner: f.a.Owner, SessionID: f.a.ID, CallID: uuid(), Mode: providers.Voice}, &testStream{})
				if rp.options.Mode != "" {
					t.Fatal("realtime provider opened with the superseded blueprint")
				}
			}
			if !errors.Is(err, api.ErrUnauthorizedForAgent) || calls != 0 {
				t.Fatalf("provider calls %d, driver error %v", calls, err)
			}
		})
	}
}
func exerciseProposalRevocation(t *testing.T, approve bool) {
	ctx := t.Context()
	repo := store.NewMemory()
	agents := repo.AgentRegistry()
	owner := api.Scope{TenantID: "tenant", UserID: "alice"}
	const id = "authorized-helper"
	v1 := registry.Version{SystemPrompt: "first revision", ToolPolicy: registry.ToolPolicy{AllowedTools: []string{"inspect"}}}
	if _, err := agents.Create(ctx, owner, registry.Definition{ID: id, Archetype: registry.Companion}, v1); err != nil {
		t.Fatal(err)
	}
	if _, err := agents.Install(ctx, owner, id, registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	session, err := repo.OpenAgentSession(ctx, owner, id, "")
	if err != nil {
		t.Fatal(err)
	}
	ops := &fixtures{}
	model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		if len(req.Tools) != 2 || req.Tools[0].Name != "ask_user" || req.Tools[1].Name != "inspect" {
			t.Fatal(req.Tools)
		}
		return batch(emit, call("first", "inspect", "{}"))
	}}
	h, err := New(Config{Store: repo, Durable: &controlledRuns{RunStore: repo}, Agents: agents, Tools: ops, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	if _, err = h.SubmitRun(ctx, owner, session.ID, "first", TurnInput{Text: "inspect"}); err != nil {
		t.Fatal(err)
	}
	run := claimStepTest(t, repo, "A")
	for i := 0; i < 2; i++ {
		if run, err = h.ExecuteRunStep(ctx, run); err != nil {
			t.Fatal(err)
		}
	}
	var checkpoint runCheckpoint
	if err = json.Unmarshal(run.Checkpoint, &checkpoint); err != nil || checkpoint.Phase != phaseModelSaved || checkpoint.AgentVersion != 1 {
		t.Fatal(checkpoint, err)
	}
	if approve {
		run, err = h.ExecuteRunStep(ctx, run)
		if err != nil || run.Status != store.RunWaitingApproval || run.Interaction == nil {
			t.Fatal("expected approval", run.Status, err)
		}
		if _, err = repo.DecideInteraction(ctx, owner, run.ID, interactiveDecision(run, store.Approve)); err != nil {
			t.Fatal(err)
		}
		run = claimStepTest(t, repo, "B")
	}
	if _, err = agents.Publish(ctx, owner, id, registry.Version{SystemPrompt: "second revision"}); err != nil {
		t.Fatal(err)
	}
	run, err = h.ExecuteRunStep(ctx, run)
	if err != nil || run.Status != store.RunFailed || run.LastError != "authorization denied" || ops.ops.Load() != 0 {
		t.Fatal(run.Status, run.LastError, ops.ops.Load(), err)
	}
}
