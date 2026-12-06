package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/providers"
)

// The dispatch fence uses the session's behavior revision and current grant.
// Change only the active authority after proposal, while preserving the pin.
type sessionRegistryProbe struct {
	AgentRegistry
	sessionID string
	pinned    registry.Snapshot
	allow     bool
}

func (r *sessionRegistryProbe) ResolveSession(ctx context.Context, owner api.Scope, agentID, sessionID string, expected int) (registry.Snapshot, error) {
	if !r.allow || sessionID != r.sessionID || agentID != r.pinned.Version.AgentID || expected != 0 && expected != r.pinned.Version.Version {
		return registry.Snapshot{}, registry.ErrUnauthorizedForAgent
	}
	current, err := r.AgentRegistry.Resolve(ctx, owner, agentID, 0)
	if err != nil {
		return registry.Snapshot{}, err
	}
	current.Version = r.pinned.Version
	return current, nil
}

func (r *sessionRegistryProbe) RouteNewSession(ctx context.Context, owner api.Scope, agentID, sessionID string) (registry.Snapshot, error) {
	return r.AgentRegistry.Resolve(ctx, owner, agentID, 0)
}

func TestTurnUsesBoundBehaviorAndChecksActiveAuthorityAfterProposal(t *testing.T) {
	const pinnedPrompt = "Use the session's approved review procedure."
	var fixture agentSpecFixture
	calls := 0
	fixture = newAgentSpecFixture(t, func(ctx context.Context, role providers.Role, request providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		calls++
		if role != providers.Worker || len(request.Messages) == 0 || len(request.Messages[0].Parts) == 0 || request.Messages[0].Parts[0].Text != pinnedPrompt {
			t.Fatal("worker did not use the behavior selected for its session")
		}
		if calls == 1 {
			return emit(providers.ChatDelta{Text: "Reviewed.", FinishReason: "stop"})
		}
		revoked := fixture.bVersion
		revoked.ToolPolicy = registry.ToolPolicy{}
		if _, err := fixture.agents.Publish(ctx, fixture.b.Owner, fixture.b.AgentID, revoked); err != nil {
			return err
		}
		return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "review", Name: "computer_exec", Arguments: "{}"}}, FinishReason: "tool_calls"})
	})
	snap, err := fixture.agents.Resolve(t.Context(), fixture.b.Owner, fixture.b.AgentID, 0)
	if err != nil {
		t.Fatal(err)
	}
	snap.Version.Version = 7
	snap.Version.SystemPrompt = pinnedPrompt
	fixture.h.cfg.Agents = &sessionRegistryProbe{AgentRegistry: fixture.agents, sessionID: fixture.b.ID, pinned: snap, allow: true}
	run := func() error {
		return fixture.h.RunTurn(t.Context(), fixture.b.Owner, fixture.b.ID, TurnInput{Text: "Review."}, nil)
	}
	if err = run(); err != nil {
		t.Fatal(err)
	}
	if err = run(); !errors.Is(err, api.ErrUnauthorizedForAgent) || calls != 2 {
		t.Fatalf("expected dispatch to reject revoked grant, calls=%d err=%v", calls, err)
	}
}

func TestDelegationRetryResolvesPriorAssignedSession(t *testing.T) {
	ctx := t.Context()
	f := newAgentSpecFixture(t, nil)
	parent, err := f.h.ResolveExecutionSpec(ctx, f.a, RunOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	origin, err := f.db.AppendEvent(ctx, harness.SessionEvent{ID: uuid(), Owner: f.a.Owner, DotID: f.a.DotID, SessionID: f.a.ID, Role: api.User, Modality: api.Text, Text: "Review."}, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.a.LastSeq = origin.Seq
	child, err := harness.Spawn(f.a, origin, uuid())
	if err != nil {
		t.Fatal(err)
	}
	child.AgentID, child.AgentVersion = f.b.AgentID, f.b.AgentVersion
	if err = f.db.CreateTask(ctx, child); err != nil {
		t.Fatal(err)
	}
	snap, err := f.agents.Resolve(ctx, child.Owner, child.AgentID, 0)
	if err != nil {
		t.Fatal(err)
	}
	snap.Version.Version = 7
	f.h.cfg.Agents = &sessionRegistryProbe{AgentRegistry: f.agents, sessionID: child.ID, pinned: snap, allow: true}
	target, err := f.h.delegationTarget(ctx, &child, parent, f.b.AgentID)
	if err != nil || target.AgentVersion != 7 || child.AgentVersion != 7 {
		t.Fatalf("replayed spawn rerouted a committed child: version %d, err %v", target.AgentVersion, err)
	}
	child.SpawnedFromEventID = uuid()
	if _, err = f.h.delegationTarget(ctx, &child, parent, f.b.AgentID); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatal("reused a child from another source event", err)
	}
}
