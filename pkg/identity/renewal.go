package identity

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
)

type contextKey struct{}

func HasBoundPassport(ctx context.Context) bool {
	_, ok := ctx.Value(contextKey{}).(*leasedPassport)
	return ok
}

type leasedPassport struct {
	mu        sync.Mutex
	authority *Authority
	parent    Claims
	spec      DelegationSpec
	check     LeaseCheck
	life      context.Context
	token     string
	claims    Claims
}

const renewalLead = time.Minute

func (p *leasedPassport) current(ctx context.Context) (string, Claims, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return "", Claims{}, err
	}
	if err := context.Cause(p.life); err != nil {
		return "", Claims{}, err
	}
	if p.token != "" && time.Unix(p.claims.ExpiresAt, 0).Sub(p.authority.now()) > renewalLead {
		if err := p.check(ctx, p.claims.Owner(), *p.claims.Act); err != nil {
			return "", Claims{}, err
		}
		return p.token, p.claims, nil
	}
	raw, c, err := p.authority.MintAgentPassport(ctx, p.parent, p.spec, p.check)
	if err != nil {
		return "", Claims{}, err
	}
	p.token, p.claims = raw, c
	// Child-run authority has been granted. A long-lived child now rotates
	// under its own epoch even if its parent finishes or its token expires.
	p.parent.grantUntil = 0
	return raw, c, nil
}

func (a *Authority) BindAgentPassport(ctx context.Context, parent Claims, spec DelegationSpec, check LeaseCheck) (context.Context, context.CancelFunc, error) {
	spec.Scopes = slices.Clone(spec.Scopes)
	life, cancel := context.WithCancelCause(ctx)
	p := &leasedPassport{authority: a, parent: parent, spec: spec, check: check, life: life}
	_, initial, err := p.current(ctx)
	if err != nil {
		cancel(err)
		return nil, nil, err
	}
	origin := traffic.Compartment{Class: initial.TrafficClass, DrillID: initial.DrillID, TenantID: initial.TenantID, UserID: initial.Subject, AppID: initial.AppID}
	scoped, err := traffic.WithContext(life, origin)
	if err != nil {
		cancel(err)
		return nil, nil, err
	}
	bound := context.WithValue(scoped, contextKey{}, p)
	go func() {
		expires := initial.ExpiresAt
		for {
			delay := time.Unix(expires, 0).Sub(a.now()) - renewalLead
			select {
			case <-life.Done():
				return
			case <-a.after(delay):
				_, next, err := p.current(life)
				if err != nil {
					cancel(err)
					return
				}
				expires = next.ExpiresAt
			}
		}
	}()
	return bound, func() { cancel(context.Canceled) }, nil
}

func PassportFromContext(ctx context.Context) (string, string, error) {
	p, ok := ctx.Value(contextKey{}).(*leasedPassport)
	if !ok {
		return "", "", errUnbound
	}
	raw, c, err := p.current(ctx)
	if err != nil {
		return "", "", err
	}
	return raw, c.Act.SessionID, nil
}

// BoundPersonalRun rechecks the live lease and returns the root actor for an
// in-process personal adapter. Each required action must be granted by the
// bound passport. Delegated and application actors are ineligible.
func BoundPersonalRun(ctx context.Context, requiredActions ...string) (api.Scope, Actor, error) {
	p, ok := ctx.Value(contextKey{}).(*leasedPassport)
	if !ok {
		return api.Scope{}, Actor{}, errUnbound
	}
	_, c, err := p.current(ctx)
	if err != nil {
		return api.Scope{}, Actor{}, err
	}
	if c.AppID != "" || c.Act == nil || c.Act.ParentSessionID != "" || c.Act.SpawnDepth != 0 ||
		c.TrafficClass != "" && c.TrafficClass != traffic.Live {
		return api.Scope{}, Actor{}, api.ErrForbidden
	}
	for _, action := range requiredActions {
		if !c.Allows(action) {
			return api.Scope{}, Actor{}, api.ErrForbidden
		}
	}
	return c.Owner(), *c.Act, nil
}

// SnapshotParentGrant returns only the authorization data for the durable
// child-run record. Recheck the parent's live lease before handing it off.
func SnapshotParentGrant(ctx context.Context) (json.RawMessage, error) {
	p, ok := ctx.Value(contextKey{}).(*leasedPassport)
	if !ok {
		return nil, errUnbound
	}
	_, c, err := p.current(ctx)
	if err != nil {
		return nil, err
	}
	return slices.Clone(c.grant), nil
}
