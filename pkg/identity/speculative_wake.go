package identity

import (
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
)

const speculativeWakeKind = "lamp-speculative-wake+jwt"
const speculativeWakeLifetime = 15 * time.Second

// MintSpeculativeWake authorizes just one bounded kind of operation. This
// credential can neither be delegated nor satisfy the run passport verifier.
func (a *Authority) MintSpeculativeWake(owner api.Scope, q hands.SpeculativeWakeRequest) (string, error) {
	if a == nil || a.role != Runtime || !validOwner(owner) || q.Validate() != nil {
		return "", api.ErrForbidden
	}
	raw, _, err := a.sign(speculativeWakeKind, Computerd, Claims{
		Subject: owner.UserID, TenantID: owner.TenantID, SessionID: q.SessionID,
		AgentID: q.AgentID, AgentVersion: q.AgentVersion, SpeculativeHoldMS: q.HoldMS,
		Scopes: []string{hands.SpeculativeWakeScope},
	}, speculativeWakeLifetime)
	return raw, err
}

func (a *Authority) VerifySpeculativeWake(raw string, owner api.Scope, q hands.SpeculativeWakeRequest) (Claims, error) {
	if a == nil || a.role != Computerd || !validOwner(owner) || q.Validate() != nil {
		return Claims{}, api.ErrForbidden
	}
	c, issuer, err := a.verify(raw, speculativeWakeKind, speculativeWakeLifetime)
	if err != nil || issuer != Runtime || c.Owner() != owner || c.SessionID != q.SessionID ||
		c.AgentID != q.AgentID || c.AgentVersion != q.AgentVersion || c.SpeculativeHoldMS != q.HoldMS ||
		c.Act != nil || len(c.Scopes) != 1 || c.Scopes[0] != hands.SpeculativeWakeScope {
		return Claims{}, api.ErrForbidden
	}
	return c, nil
}
