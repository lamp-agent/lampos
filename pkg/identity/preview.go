package identity

import (
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

const PreviewLifetime = 5 * time.Minute
const previewKind = "lamp-preview+jwt"
const edgePreviewKind = "lamp-edge-preview+jwt"

type PreviewGrant struct {
	Owner                                api.Scope
	SessionID, RunID, AgentID, SandboxID string
	DeviceID, MountID, Generation        string
	BindingRevision                      uint64
	AgentVersion, Port                   int
	ActorID, ActorType                   string
}

func (c Claims) validPreview() bool {
	if !validOwner(c.Owner()) || !validID(c.SessionID) || !validID(c.PreviewRunID) || !api.ValidAgentID(c.AgentID) || c.AgentVersion < 1 || !api.ValidPreviewPort(c.PreviewPort) {
		return false
	}
	if c.EdgeDevice != "" || c.EdgeMount != "" || c.EdgeGeneration != "" || c.EdgeBindingRevision != 0 {
		return c.PreviewSandbox == "" && c.ActorID == "" && c.ActorType == "" && c.edgePreview().Validate() == nil
	}
	if !validID(c.PreviewSandbox) {
		return false
	}
	if strings.HasPrefix(c.TenantID, "app.") {
		return (api.Participant{ActorID: c.ActorID, DisplayName: c.ActorID, ActorType: c.ActorType}).Validate() == nil
	}
	return c.ActorID == "" && c.ActorType == ""
}

func (a *Authority) MintPreview(grant PreviewGrant, audience string) (string, time.Time, error) {
	claims := Claims{Subject: grant.Owner.UserID, TenantID: grant.Owner.TenantID, SessionID: grant.SessionID, PreviewRunID: grant.RunID, AgentID: grant.AgentID, AgentVersion: grant.AgentVersion,
		PreviewSandbox: grant.SandboxID, PreviewPort: grant.Port, ActorID: grant.ActorID, ActorType: grant.ActorType,
		EdgeDevice: grant.DeviceID, EdgeMount: grant.MountID, EdgeGeneration: grant.Generation, EdgeBindingRevision: grant.BindingRevision}
	if a == nil || a.role != Gateway || !claims.validPreview() || !validID(audience) {
		return "", time.Time{}, api.ErrForbidden
	}
	raw, c, err := a.signAudience(previewKind, audience, claims, PreviewLifetime)
	return raw, time.Unix(c.ExpiresAt, 0), err
}

func (c Claims) edgePreview() edge.PreviewStream {
	return edge.PreviewStream{Owner: c.Owner(), DeviceID: c.EdgeDevice, MountID: c.EdgeMount, Generation: c.EdgeGeneration, BindingRevision: c.EdgeBindingRevision, SessionID: c.SessionID,
		RunID: c.PreviewRunID, AgentID: c.AgentID, AgentVersion: c.AgentVersion, Port: c.PreviewPort}
}

// MintEdgePreview derives a device-audience stream grant from the gateway's
// current authorization. The HTTP preview's verified deadline caps its expiry.
func (a *Authority) MintEdgePreview(q edge.PreviewStream, until time.Time) (string, error) {
	if a == nil || a.role != Gateway || q.Validate() != nil {
		return "", api.ErrForbidden
	}
	now := a.now()
	ttl := min(PreviewLifetime, until.Sub(now))
	if ttl <= 0 {
		return "", api.ErrForbidden
	}
	c := Claims{TenantID: q.Owner.TenantID, Subject: q.Owner.UserID, EdgeDevice: q.DeviceID, EdgeMount: q.MountID, EdgeGeneration: q.Generation, EdgeBindingRevision: q.BindingRevision,
		SessionID: q.SessionID, PreviewRunID: q.RunID, AgentID: q.AgentID, AgentVersion: q.AgentVersion, PreviewPort: q.Port}
	raw, _, err := a.signAudienceAt(edgePreviewKind, edgeAudience(q.DeviceID), c, ttl, now)
	return raw, err
}

func (v *EdgeVerifier) VerifyEdgePreview(q edge.PreviewStream) (Claims, error) {
	if v == nil || v.authority == nil || q.Validate() != nil {
		return Claims{}, api.ErrForbidden
	}
	c, issuer, err := v.authority.verifyAudience(q.Passport, edgePreviewKind, edgeAudience(q.DeviceID), PreviewLifetime)
	q.Passport = ""
	if err != nil || issuer != Gateway || !c.validPreview() || c.edgePreview() != q {
		return Claims{}, api.ErrForbidden
	}
	return c, nil
}

func (a *Authority) VerifyPreview(raw, audience string) (Claims, error) {
	c, caller, err := a.verifyAudience(raw, previewKind, audience, PreviewLifetime)
	if err != nil || caller != Gateway || !c.validPreview() {
		return Claims{}, api.ErrForbidden
	}
	return c, nil
}
