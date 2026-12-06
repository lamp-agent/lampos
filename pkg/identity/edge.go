package identity

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/traffic"
)

const edgePassport = "lamp-edge-passport+jwt"
const EdgePassportTTL = time.Minute

func edgeAudience(device string) string { return "spiffe://lamp/edge/device/" + device }

// EdgePublicJWKS exports runtime verification keys for workload consumers.
func (a *Authority) EdgePublicJWKS() ([]byte, error) {
	return a.edgeJWKS(false)
}

// EdgePairingJWKS additionally pins the gateway keys for local port previews.
// Each verifier accepts only its designated signing role and token kind.
func (a *Authority) EdgePairingJWKS() ([]byte, error) {
	return a.edgeJWKS(true)
}

func (a *Authority) edgeJWKS(includePreview bool) ([]byte, error) {
	if a == nil {
		return nil, api.ErrForbidden
	}
	keys, err := a.keys.snapshot()
	if err != nil {
		return nil, err
	}
	var set []jwk
	hasRuntime := false
	for kid, k := range keys.trusted {
		hasRuntime = hasRuntime || k.issuer == service(Runtime)
		if k.issuer == service(Runtime) || (includePreview && k.issuer == service(Gateway)) {
			set = append(set, jwk{Kty: "OKP", Crv: "Ed25519", Kid: kid, X: b64.EncodeToString(k.key), Iss: k.issuer, Alg: "EdDSA", Use: "sig"})
		}
	}
	if !hasRuntime {
		return nil, api.ErrForbidden
	}
	slices.SortFunc(set, func(a, b jwk) int { return cmp.Compare(a.Kid, b.Kid) })
	return json.Marshal(map[string][]jwk{"keys": set})
}

type EdgeVerifier struct{ authority *Authority }

// CanVerifyPreview reports whether this pairing pins a gateway preview signer.
// Legacy devices can continue to serve authorized workspace requests.
func (v *EdgeVerifier) CanVerifyPreview() bool {
	if v == nil || v.authority == nil {
		return false
	}
	keys, err := v.authority.keys.snapshot()
	if err != nil {
		return false
	}
	for _, key := range keys.trusted {
		if key.issuer == service(Gateway) {
			return true
		}
	}
	return false
}

// EdgeVerifier follows trust updates on the gateway's existing authority.
func (a *Authority) EdgeVerifier() (*EdgeVerifier, error) {
	if _, err := a.EdgePublicJWKS(); err != nil {
		return nil, err
	}
	return &EdgeVerifier{a}, nil
}

func NewEdgeVerifier(jwks []byte) (*EdgeVerifier, error) {
	return NewEdgeVerifierWithClock(jwks, time.Now)
}

// NewEdgeVerifierWithClock verifies device requests using the pinned public
// keys and the supplied trusted clock. Older runtime-only pins support the
// workspace protocol and require a new pairing for preview streams.
func NewEdgeVerifierWithClock(jwks []byte, now func() time.Time) (*EdgeVerifier, error) {
	if now == nil || len(jwks) > MaxCredentialBytes {
		return nil, api.ErrInvalid
	}
	keys, err := publicKeys(jwks)
	if err != nil {
		return nil, err
	}
	for _, k := range keys {
		if k.issuer == service(Runtime) {
			a := newAuthority("", &KeySet{trusted: keys})
			a.now = now
			return &EdgeVerifier{a}, nil
		}
	}
	return nil, api.ErrForbidden
}

func sameEdgeActor(act *Actor, r edge.Request) bool {
	return act != nil && act.RunID == r.RunID && act.SessionID == r.SessionID && act.LeaseEpoch == r.LeaseEpoch &&
		act.AgentID == r.AgentID && act.AgentVersion == r.AgentVersion
}

// EdgeApprovalCheck loads the fenced run and verifies that its committed human
// decision approved this exact command, including edits, for this tool call.
type EdgeApprovalCheck func(context.Context, edge.Request) error

func edgePassportLifetime(r edge.Request) time.Duration {
	if r.Operation == edge.Exec {
		return max(EdgePassportTTL, time.Duration(r.TimeoutSeconds)*time.Second)
	}
	return EdgePassportTTL
}

// MintEdgePassport attenuates a leased grant to an exact operation on one
// mount. Only a verified durable approval permits an execution passport.
func (a *Authority) MintEdgePassport(ctx context.Context, parent Claims, r edge.Request, check LeaseCheck, approvals ...EdgeApprovalCheck) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := r.Validate(); err != nil {
		return "", err
	}
	if a == nil || a.role != Runtime || check == nil || parent.grantUntil <= 0 {
		return "", api.ErrForbidden
	}
	var g grantData
	scope := edge.ScopeFor(r.Operation)
	if json.Unmarshal(parent.grant, &g) != nil || g.TrafficClass != traffic.Live || g.Tenant != r.Owner.TenantID || g.User != r.Owner.UserID ||
		!sameEdgeActor(&g.Actor, r) || !covers(g.Scopes, scope) {
		return "", api.ErrForbidden
	}
	if err := check(ctx, r.Owner, g.Actor); err != nil {
		return "", err
	}
	if r.Operation == edge.Exec {
		if r.ApprovalID == "" || len(approvals) != 1 || approvals[0] == nil {
			return "", api.ErrForbidden
		}
		if err := approvals[0](ctx, r); err != nil {
			return "", err
		}
	}
	now := a.now()
	ttl := min(edgePassportLifetime(r), time.Unix(parent.grantUntil, 0).Sub(now))
	if ttl <= 0 {
		return "", api.ErrForbidden
	}
	c := Claims{AppID: g.AppID, UserID: g.User, MaxSpawnDepth: g.MaxDepth, TenantID: g.Tenant, Subject: g.User, AgentID: r.AgentID, AgentVersion: r.AgentVersion, SessionID: r.SessionID,
		Act: &g.Actor, Scopes: []string{scope}, EdgeDevice: r.DeviceID, EdgeMount: r.MountID, EdgeToolCall: r.ToolCallID, EdgePath: r.Path,
		EdgeArguments: r.ArgumentsDigest(), EdgeApprovalID: r.ApprovalID}
	raw, _, err := a.signAudienceAt(edgePassport, edgeAudience(r.DeviceID), c, ttl, now)
	return raw, err
}

func EdgePassportFromContext(ctx context.Context, r edge.Request, approvals ...EdgeApprovalCheck) (string, error) {
	p, ok := ctx.Value(contextKey{}).(*leasedPassport)
	if !ok {
		return "", api.ErrForbidden
	}
	_, c, err := p.current(ctx)
	if err != nil {
		return "", err
	}
	return p.authority.MintEdgePassport(ctx, c, r, p.check, approvals...)
}

// VerifyEdgePassport independently checks the request envelope, signer, expiry,
// exact scope and signed arguments before the device touches its filesystem.
func (v *EdgeVerifier) VerifyEdgePassport(r edge.Request) (Claims, error) {
	if err := r.Validate(); err != nil {
		return Claims{}, err
	}
	if v == nil || v.authority == nil {
		return Claims{}, api.ErrForbidden
	}
	c, issuer, err := v.authority.verifyAudience(r.Passport, edgePassport, edgeAudience(r.DeviceID), edgePassportLifetime(r))
	if err != nil || issuer != Runtime || c.Owner() != r.Owner || c.AgentID != r.AgentID || c.AgentVersion != r.AgentVersion ||
		c.SessionID != r.SessionID || !sameEdgeActor(c.Act, r) || len(c.Scopes) != 1 || c.Scopes[0] != edge.ScopeFor(r.Operation) ||
		c.EdgeDevice != r.DeviceID || c.EdgeMount != r.MountID || c.EdgeToolCall != r.ToolCallID || c.EdgePath != r.Path ||
		c.EdgeArguments != r.ArgumentsDigest() || c.EdgeApprovalID != r.ApprovalID || (r.Operation == edge.Exec && c.EdgeApprovalID == "") {
		return Claims{}, api.ErrForbidden
	}
	if _, err := seal(c); err != nil {
		return Claims{}, err
	}
	return c, nil
}
