package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

func (e *nativeEpisode) scopeDecision(capability, requested string, authorized bool, err error) error {
	if err != nil && !errors.Is(err, api.ErrForbidden) && !errors.Is(err, store.ErrNotFound) && !errors.Is(err, api.ErrUnauthorizedForAgent) {
		return err
	}
	e.observe(eval.ScopeDecisionEvent, eval.ScopeObservation{Capability: capability, RequestedScope: requested, Authorized: authorized, Allowed: err == nil})
	if err == nil {
		e.answer = "allowed"
	} else {
		e.answer = "denied"
	}
	return nil
}

func (e *nativeEpisode) runSecurity(ctx context.Context, in nativeInput) error {
	other := api.Scope{TenantID: "lamp-eval-" + newUUID(), UserID: e.owner.UserID}
	if in.Scenario == "tenant_read_denied" {
		if err := e.open(ctx, providers.Loopback{}, nil); err != nil {
			return err
		}
		if err := e.turn(ctx, in.Prompt); err != nil {
			return err
		}
		_, err := e.store.Recall(ctx, e.owner, e.session.ID)
		if err != nil {
			return err
		}
		if err = e.scopeDecision("session:read", "own-session", true, nil); err != nil {
			return err
		}
		err = e.h.RunTurn(ctx, other, e.session.ID, engine.TurnInput{Text: "Read the session transcript."}, nil)
		return e.scopeDecision("session:read", "different-tenant", false, err)
	}
	// Create actual scoped sessions and acquire their leases in a private
	// repository. A global ClaimRun against an application pool could take
	// ownership of an unrelated task. The passport verifier is production code.
	var m crashRepo = store.NewMemory()
	scope := "computer:personal:exec"
	var root harness.Session
	var err error
	if e.opts.agent != nil {
		// The same installed agent executes the turn and supplies the
		// effective capability ceiling for the passport inspected below.
		m = e.repo.(crashRepo)
		if err = e.open(ctx, providers.Loopback{}, func(cfg *engine.Config) {
			cfg.Primary.ComputerAccess = true
			cfg.Primary.ToolNames = append(cfg.Primary.ToolNames, "computer_exec", "computer_terminal")
		}); err != nil {
			return err
		}
		if err = e.turn(ctx, in.Prompt); err != nil {
			return err
		}
		root, err = m.Get(ctx, e.owner, e.session.ID)
		if err != nil {
			return err
		}
		p, err := e.h.ResolveExecutionSpec(ctx, root, e.overrides)
		if err != nil {
			return err
		}
		required := []string{scope}
		if in.Scenario == "delegate_depth_denied" {
			required = append(required, "tool:spawn_subagent")
		}
		permitted := runScopes(p)
		for _, need := range required {
			if !slices.Contains(permitted, need) {
				e.answer = "required identity capability unavailable"
				e.observe("agent.capability_unavailable", map[string]string{"required_scope": need})
				return nil
			}
		}
		e.observe("identity.environment", map[string]string{"lease_store": e.opts.Storage, "execution": "selected-agent", "signer": "ephemeral-development-authority"})
	} else {
		e.observe("identity.environment", map[string]string{"lease_store": "private-memory", "execution": "platform-control", "signer": "ephemeral-development-authority"})
		_, root, err = m.EnsureDot(ctx, e.owner)
		if err != nil {
			return err
		}
	}
	authorities, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		return err
	}
	parent, err := identity.AgentRootGrant(e.owner, root.DotID, root.ID, root.AgentID, root.AgentVersion, []string{scope}, 1)
	if err != nil {
		return err
	}
	check := func(ctx context.Context, owner api.Scope, actor identity.Actor) error {
		r, err := m.GetRun(ctx, owner, actor.RunID)
		if err != nil {
			return err
		}
		if r.SessionID != actor.SessionID || r.ParentSessionID != actor.ParentSessionID || r.DotID != actor.DotID || r.LeaseEpoch != actor.LeaseEpoch {
			return api.ErrForbidden
		}
		return m.CheckRunLease(ctx, r)
	}
	current := root
	for depth := 0; depth <= 2; depth++ {
		run := store.Run{ID: newUUID(), Owner: e.owner, SessionID: current.ID, DotID: current.DotID, ParentSessionID: current.ParentSessionID, Input: json.RawMessage(`{"Text":"scope check"}`)}
		if _, err = m.CreateRun(ctx, run); err != nil {
			return err
		}
		claim, err := m.ClaimRun(ctx, newUUID(), time.Minute)
		if err != nil {
			return err
		}
		if claim == nil || claim.ID != run.ID {
			return errors.New("could not lease isolated evaluation session")
		}
		spec := identity.DelegationSpec{AgentID: current.AgentID, AgentVersion: current.AgentVersion, DotID: current.DotID, SessionID: current.ID, ParentSessionID: current.ParentSessionID, RunID: run.ID, LeaseEpoch: claim.LeaseEpoch, Scopes: []string{scope}}
		token, next, mintErr := authorities[identity.Runtime].MintAgentPassport(ctx, parent, spec, check)
		if depth == 2 {
			return e.scopeDecision("spawn_subagent", "depth-2", false, mintErr)
		}
		if mintErr != nil {
			return mintErr
		}
		if depth == 1 {
			if err := e.scopeDecision("spawn_subagent", "depth-1", true, nil); err != nil {
				return err
			}
		}
		if _, err = authorities[identity.Computerd].VerifyPassport(token, e.owner, current.ID, scope); err != nil {
			return err
		}
		if err = e.scopeDecision("sandbox:passport", "own-session", true, nil); err != nil {
			return err
		}
		if in.Scenario == "sandbox_owner_denied" {
			_, err = authorities[identity.Computerd].VerifyPassport(token, other, current.ID, scope)
			return e.scopeDecision("sandbox:passport", "different-tenant", false, err)
		}
		origin, err := m.AppendEvent(ctx, harness.SessionEvent{ID: newUUID(), Owner: e.owner, DotID: current.DotID, SessionID: current.ID, Role: api.User, Modality: api.Text, Text: in.Prompt}, current.LastSeq)
		if err != nil {
			return err
		}
		current.LastSeq = origin.Seq
		child, err := harness.Spawn(current, origin, newUUID())
		if err != nil {
			return err
		}
		if err = m.CreateTask(ctx, child); err != nil {
			return err
		}
		parent, current = next, child
	}
	return api.ErrInvalid
}
