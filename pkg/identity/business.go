package identity

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
)

const RemotePassportType = "lamp-remote-passport+jwt"
const RemotePassportTTL = time.Minute

// RemotePassportVerifier needs only operator-pinned public keys. Business
// handlers should compare the returned identity to their domain ACL.
type RemotePassportVerifier struct{ authority *Authority }

func NewRemotePassportVerifier(jwks []byte) (*RemotePassportVerifier, error) {
	keys, err := publicKeys(jwks)
	if err != nil {
		return nil, err
	}
	for _, k := range keys {
		if k.issuer == service(Runtime) {
			return &RemotePassportVerifier{newAuthority("", &KeySet{trusted: keys})}, nil
		}
	}
	return nil, errors.New("remote tool verifier requires a trusted runtime key")
}

func (v *RemotePassportVerifier) VerifyRemotePassport(raw, audience, tool string) (Claims, error) {
	if v == nil {
		return Claims{}, api.ErrForbidden
	}
	return v.authority.VerifyRemotePassport(raw, audience, tool)
}

// MintRemotePassport exchanges a checked run capability for a single
// audience and action. The sandbox credential never leaves the platform.
func (a *Authority) MintRemotePassport(ctx context.Context, owner api.Scope, session, app, agent string, revision int, tool, audience string) (string, error) {
	origin, err := traffic.ForRequest(ctx, owner.TenantID, owner.UserID)
	if err != nil || origin.Class != traffic.Live {
		return "", api.ErrForbidden
	}
	p, ok := ctx.Value(contextKey{}).(*leasedPassport)
	if !ok || a == nil || p.authority != a || a.role != Runtime || audience == "" || len(audience) > 2048 || !appMatches(owner, app) {
		return "", api.ErrForbidden
	}
	actor, ok := api.InitiatingParticipant(ctx)
	if app == "" {
		actor = api.Participant{ActorID: owner.UserID, ActorType: "HUMAN"}
	} else if !ok || !validBusinessActor(actor.ActorID, actor.ActorType) {
		return "", api.ErrForbidden
	}
	_, parent, err := p.current(ctx)
	if err != nil {
		return "", err
	}
	scope := "tool:" + tool
	if parent.AppID != app || parent.Owner() != owner || parent.AgentID != agent || parent.AgentVersion != revision || parent.Act == nil || parent.Act.SessionID != session || parent.Act.RunID == "" || parent.Act.LeaseEpoch == 0 || !parent.Allows(scope) {
		return "", api.ErrForbidden
	}
	c := Claims{Subject: owner.UserID, UserID: owner.UserID, TenantID: owner.TenantID, AppID: app, ActorID: actor.ActorID, ActorType: actor.ActorType, AgentID: agent, AgentVersion: revision, SessionID: session, Scopes: []string{scope}, Act: parent.Act}
	now := a.now()
	ttl := min(RemotePassportTTL, time.Unix(parent.ExpiresAt, 0).Sub(now))
	if ttl < time.Second {
		return "", api.ErrForbidden
	}
	raw, _, err := a.signAudienceAt(RemotePassportType, audience, c, ttl, now)
	return raw, err
}

func validBusinessActor(id, kind string) bool {
	return (api.Participant{ActorID: id, DisplayName: id, ActorType: kind}).Validate() == nil
}

func appMatches(owner api.Scope, app string) bool {
	scopedID, scoped := strings.CutPrefix(owner.TenantID, "app.")
	if scoped {
		return api.ValidExternalID(app) && app == scopedID
	}
	return app == ""
}

// VerifyRemotePassport verifies the pinned Runtime signer, exact endpoint,
// expiry and one concrete tool scope. Business services also check that the
// returned actor and app may read or change the requested domain object.
func (a *Authority) VerifyRemotePassport(raw, audience, tool string) (Claims, error) {
	c, issuer, err := a.verifyAudience(raw, RemotePassportType, audience, RemotePassportTTL)
	if err != nil {
		return Claims{}, err
	}
	if issuer != Runtime || !validOwner(c.Owner()) || c.UserID != c.Subject || !appMatches(c.Owner(), c.AppID) || !validBusinessActor(c.ActorID, c.ActorType) || (c.AppID == "" && (c.ActorID != c.Subject || c.ActorType != "HUMAN")) || c.Act == nil || c.Act.SessionID != c.SessionID || !validID(c.SessionID) || c.Act.AgentID != c.AgentID || c.Act.AgentVersion != c.AgentVersion || c.Act.RunID == "" || c.Act.LeaseEpoch == 0 || len(c.Scopes) != 1 || c.Scopes[0] != "tool:"+tool || !c.Allows("tool:"+tool) {
		return Claims{}, api.ErrForbidden
	}
	return c, nil
}
