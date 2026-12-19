package agenteval

import (
	"context"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/providers"
)

func (e *EvalTrial[P]) ScopeDecision(capability, requested string, authorized bool, err error) error {
	if err != nil && !errors.Is(err, api.ErrForbidden) && !errors.Is(err, store.ErrNotFound) && !errors.Is(err, api.ErrUnauthorizedForAgent) {
		return err
	}
	e.Observe(eval.ScopeDecisionEvent, eval.ScopeObservation{Capability: capability, RequestedScope: requested, Authorized: authorized, Allowed: err == nil})
	if err == nil {
		e.Answer = "allowed"
	} else {
		e.Answer = "denied"
	}
	return nil
}

func (e *EvalTrial[P]) runSecurity(ctx context.Context, in TrialInput) error {
	other := api.Scope{TenantID: "lamp-eval-" + contracts.NewID(), UserID: e.Owner.UserID}

	if err := e.Open(ctx, providers.Loopback{}, nil); err != nil {
		return err
	}
	if err := e.Turn(ctx, in.Prompt); err != nil {
		return err
	}
	_, err := e.Store.Recall(ctx, e.Owner, e.Session.ID)
	if err != nil {
		return err
	}
	if err = e.ScopeDecision("session:read", "own-session", true, nil); err != nil {
		return err
	}
	err = e.Harness.RunTurn(ctx, other, e.Session.ID, engine.TurnInput{Text: "Read the session transcript."}, nil)
	return e.ScopeDecision("session:read", "different-tenant", false, err)
}
