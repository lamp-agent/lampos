package identity

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/traffic"
)

const (
	MaxCredentialBytes = 64 << 10
	AccessTTL          = 15 * time.Minute
	PassportTTL        = 5 * time.Minute
	workloadTTL        = 2 * time.Minute
	access             = "lamp-access+jwt"
	workload           = "lamp-workload+jwt"
	passport           = "lamp-passport+jwt"
	userControl        = "lamp-user-control+jwt"
)

// An issuer's wall clock may lead the verifier slightly during an NTP
// correction. This allowance applies to iat only; exp remains a hard deadline.
const issuedAtSkew = 10 * time.Second

type Actor struct {
	AgentID         string `json:"agent_id,omitempty"`
	AgentVersion    int    `json:"agent_version,omitempty"`
	DotID           string `json:"dot_id"`
	ParentSessionID string `json:"parent_session_id"`
	SessionID       string `json:"session_id"`
	RunID           string `json:"run_id"`
	LeaseEpoch      uint64 `json:"lease_epoch"`
	SpawnDepth      int    `json:"spawn_depth"`
	Act             *Actor `json:"act,omitempty"`
}

type Claims struct {
	TrafficClass        traffic.Class `json:"traffic_class,omitempty"`
	DrillID             string        `json:"drill_id,omitempty"`
	FaultRules          []string      `json:"fault_rules,omitempty"`
	SpeculativeHoldMS   int64         `json:"speculative_hold_ms,omitempty"`
	EdgeDevice          string        `json:"edge_device_id,omitempty"`
	EdgeMount           string        `json:"edge_mount_id,omitempty"`
	EdgeGeneration      string        `json:"edge_connection_generation,omitempty"`
	EdgeBindingRevision uint64        `json:"edge_binding_revision,omitempty"`
	EdgeToolCall        string        `json:"edge_tool_call_id,omitempty"`
	EdgePath            string        `json:"edge_path,omitempty"`
	EdgeArguments       string        `json:"edge_arguments_sha256,omitempty"`
	EdgeApprovalID      string        `json:"edge_approval_id,omitempty"`
	PreviewSandbox      string        `json:"sandbox_id,omitempty"`
	PreviewRunID        string        `json:"preview_run_id,omitempty"`
	PreviewPort         int           `json:"port,omitempty"`
	UserID              string        `json:"user_id,omitempty"`
	AppID               string        `json:"app_id,omitempty"`
	ActorID             string        `json:"actor_id,omitempty"`
	ActorType           string        `json:"actor_type,omitempty"`
	AgentID             string        `json:"agent_id,omitempty"`
	AgentVersion        int           `json:"agent_version,omitempty"`
	Issuer              string        `json:"iss"`
	Subject             string        `json:"sub"`
	Audience            string        `json:"aud"`
	JTI                 string        `json:"jti"`
	IssuedAt            int64         `json:"iat"`
	ExpiresAt           int64         `json:"exp"`
	TenantID            string        `json:"tenant_id,omitempty"`
	SessionID           string        `json:"session_id,omitempty"`
	Scopes              []string      `json:"scopes,omitempty"`
	MaxSpawnDepth       int           `json:"max_spawn_depth,omitempty"`
	Act                 *Actor        `json:"act,omitempty"`
	// An independent snapshot binds the values allowed to authorize subsequent
	// delegation, including when callers modify the public inspection fields.
	grant            json.RawMessage
	grantUntil       int64
	verifiedDeadline time.Time
}

// VerifiedDeadline is a process-local monotonic cap computed while checking
// the signed expiry. It is absent from serialized claims.
func (c Claims) VerifiedDeadline() time.Time { return c.verifiedDeadline }

func validID(s string) bool {
	return len(s) > 0 && len(s) <= 512 && utf8.ValidString(s) && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "\r\n\x00")
}

func (c Claims) Owner() api.Scope { return api.Scope{TenantID: c.TenantID, UserID: c.Subject} }

func validOwner(owner api.Scope) bool { return validID(owner.TenantID) && validID(owner.UserID) }

type header struct {
	Alg      string   `json:"alg"`
	Typ      string   `json:"typ"`
	Kid      string   `json:"kid"`
	Critical []string `json:"crit,omitempty"`
	Encoded  *bool    `json:"b64,omitempty"`
}

func (a *Authority) sign(kind, aud string, c Claims, ttl time.Duration) (string, Claims, error) {
	return a.signAudience(kind, service(aud), c, ttl)
}

func (a *Authority) signAudience(kind, audience string, c Claims, ttl time.Duration) (string, Claims, error) {
	if a == nil {
		return "", Claims{}, errors.New("missing identity signer")
	}
	return a.signAudienceAt(kind, audience, c, ttl, a.now())
}

func (a *Authority) signAudienceAt(kind, audience string, c Claims, ttl time.Duration, now time.Time) (string, Claims, error) {
	if c.TenantID != "" {
		origin, err := traffic.ForOwner(c.TenantID, c.Subject)
		if err != nil || (c.TrafficClass != "" && c.TrafficClass != origin.Class) || (c.DrillID != "" && c.DrillID != origin.DrillID) {
			return "", Claims{}, api.ErrForbidden
		}
		c.TrafficClass, c.DrillID = origin.Class, origin.DrillID
		if !allowedCredentialTraffic(kind, c) {
			return "", Claims{}, api.ErrForbidden
		}
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", Claims{}, err
	}
	c.Issuer, c.Audience, c.JTI = service(a.role), audience, b64.EncodeToString(id[:])
	c.IssuedAt, c.ExpiresAt = now.Unix(), now.Add(ttl).Unix()
	raw, err := a.signPayload(kind, c)
	if err != nil {
		return "", Claims{}, err
	}
	return raw, c, nil
}

func (a *Authority) signPayload(kind string, value any) (string, error) {
	keys, err := a.keys.snapshot()
	if err != nil {
		return "", err
	}
	if len(keys.private) != ed25519.PrivateKeySize {
		return "", api.ErrForbidden
	}
	h, err := json.Marshal(header{Alg: "EdDSA", Typ: kind, Kid: keys.kid})
	if err != nil {
		return "", err
	}
	b, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	payload := b64.EncodeToString(h) + "." + b64.EncodeToString(b)
	if len(payload)+1+b64.EncodedLen(ed25519.SignatureSize) > MaxCredentialBytes {
		return "", fmt.Errorf("%w: credential too large", api.ErrInvalid)
	}
	return payload + "." + b64.EncodeToString(ed25519.Sign(keys.private, []byte(payload))), nil
}

func (a *Authority) verify(token, kind string, ttl time.Duration) (Claims, string, error) {
	if a == nil {
		return Claims{}, "", api.ErrForbidden
	}
	return a.verifyAudience(token, kind, service(a.role), ttl)
}

func (a *Authority) verifyPayload(token, kind string) ([]byte, string, error) {
	invalid := fmt.Errorf("%w: invalid %s credential", api.ErrForbidden, kind)
	if a == nil || len(token) > MaxCredentialBytes || strings.ContainsAny(token, " \r\n\t") {
		return nil, "", invalid
	}
	h, rest, ok := strings.Cut(token, ".")
	b, sig, complete := strings.Cut(rest, ".")
	if !ok || !complete || len(h) > 2048 {
		return nil, "", invalid
	}
	hraw, err := b64.DecodeString(h)
	var head header
	if err != nil || json.Unmarshal(hraw, &head) != nil || head.Alg != "EdDSA" || head.Typ != kind ||
		len(head.Critical) != 0 || (head.Encoded != nil && !*head.Encoded) {
		return nil, "", invalid
	}
	keys, err := a.keys.snapshot()
	if err != nil {
		return nil, "", err
	}
	k, ok := keys.trusted[head.Kid]
	signature, err := b64.DecodeString(sig)
	if !ok || err != nil || !ed25519.Verify(k.key, []byte(h+"."+b), signature) {
		return nil, "", invalid
	}
	payload, err := b64.DecodeString(b)
	if err != nil {
		return nil, "", invalid
	}
	return payload, k.issuer, nil
}

func (a *Authority) verifyAudience(token, kind, audience string, ttl time.Duration) (Claims, string, error) {
	payload, issuer, err := a.verifyPayload(token, kind)
	if err != nil {
		return Claims{}, "", err
	}
	invalid := fmt.Errorf("%w: invalid %s credential", api.ErrForbidden, kind)
	var c Claims
	if json.Unmarshal(payload, &c) != nil {
		return Claims{}, "", invalid
	}
	if c.TenantID != "" {
		origin, err := traffic.ForOwner(c.TenantID, c.Subject)
		if err != nil || c.TrafficClass != origin.Class || c.DrillID != origin.DrillID || !allowedCredentialTraffic(kind, c) {
			return Claims{}, "", invalid
		}
	} else if c.TrafficClass != "" || c.DrillID != "" || len(c.FaultRules) > 0 {
		return Claims{}, "", invalid
	}
	anchor := time.Now()
	observed := a.now()
	now := observed.Unix()
	if c.Issuer != issuer || c.Audience != audience || !validID(c.Subject) || !validID(c.JTI) ||
		c.IssuedAt <= 0 || c.IssuedAt > now+int64(issuedAtSkew/time.Second) || c.ExpiresAt <= now ||
		c.ExpiresAt <= c.IssuedAt || c.ExpiresAt-c.IssuedAt > int64(ttl/time.Second) {
		return Claims{}, "", invalid
	}
	remaining := min(time.Unix(c.ExpiresAt, 0).Sub(observed), time.Duration(c.ExpiresAt-c.IssuedAt)*time.Second)
	c.verifiedDeadline = anchor.Add(remaining)
	return c, strings.TrimPrefix(issuer, "spiffe://lamp/svc/"), nil
}

func (a *Authority) MintWorkload(audience string) (string, error) {
	if a == nil || !knownAudience(audience) {
		return "", api.ErrInvalid
	}
	raw, _, err := a.sign(workload, audience, Claims{Subject: service(a.role)}, workloadTTL)
	return raw, err
}

func (a *Authority) VerifyWorkload(raw string, allowedCallers ...string) (string, error) {
	c, caller, err := a.verify(raw, workload, workloadTTL)
	if err != nil {
		return "", err
	}
	if c.Subject != service(caller) || !slices.Contains(allowedCallers, caller) {
		return "", api.ErrForbidden
	}
	return caller, nil
}

func (a *Authority) MintAccess(owner api.Scope) (string, error) {
	if a == nil || a.role != Gateway || !validOwner(owner) || strings.HasPrefix(owner.TenantID, "app.") {
		return "", api.ErrForbidden
	}
	raw, _, err := a.sign(access, Gateway, Claims{Subject: owner.UserID, TenantID: owner.TenantID}, AccessTTL)
	return raw, err
}

func (a *Authority) VerifyAccess(raw string) (api.Scope, error) {
	c, err := a.VerifyAccessClaims(raw)
	return c.Owner(), err
}

func (a *Authority) VerifyAccessClaims(raw string) (Claims, error) {
	c, issuer, err := a.verify(raw, access, AccessTTL)
	if err != nil {
		return Claims{}, err
	}
	if a.role != Gateway || issuer != Gateway || !validOwner(c.Owner()) || strings.HasPrefix(c.TenantID, "app.") {
		return Claims{}, api.ErrForbidden
	}
	return c, nil
}

func ValidUserControlScope(scope string) bool {
	if hands.IsManualSnapshotScope(scope) {
		return true
	}
	switch scope {
	case "computer:personal:status", "computer:personal:wake", "computer:personal:pause", "computer:personal:desktop", hands.ReleaseDesktopScope, "computer:personal:purge_workspace", "computer:personal:reset", "computer:personal:preview":
		return true
	}
	return false
}

func (a *Authority) MintUserControl(owner api.Scope, sessionID, agentID string, agentVersion int, scopes []string) (string, error) {
	if a == nil || a.role != Gateway || !validOwner(owner) || !validID(sessionID) || !api.ValidAgentID(agentID) || agentVersion < 1 || len(scopes) == 0 {
		return "", api.ErrForbidden
	}
	for _, s := range scopes {
		if !ValidUserControlScope(s) {
			return "", api.ErrForbidden
		}
	}
	raw, _, err := a.sign(userControl, Computerd, Claims{Subject: owner.UserID, TenantID: owner.TenantID, SessionID: sessionID, AgentID: agentID, AgentVersion: agentVersion, Scopes: scopes}, workloadTTL)
	return raw, err
}

func (a *Authority) UserControlClaims(raw string, owner api.Scope, sessionID string) (Claims, error) {
	c, issuer, err := a.verify(raw, userControl, workloadTTL)
	if err != nil {
		return Claims{}, err
	}
	if a.role != Computerd || issuer != Gateway || !validOwner(owner) || c.Owner() != owner ||
		!validID(sessionID) || c.SessionID != sessionID || !api.ValidAgentID(c.AgentID) || c.AgentVersion < 1 || c.Act != nil || len(c.Scopes) == 0 {
		return Claims{}, api.ErrForbidden
	}
	for _, scope := range c.Scopes {
		if !ValidUserControlScope(scope) {
			return Claims{}, api.ErrForbidden
		}
	}
	return c, nil
}

func (a *Authority) VerifyUserControl(raw string, owner api.Scope, sessionID, agentID string, agentVersion int, requiredScope string) error {
	c, err := a.UserControlClaims(raw, owner, sessionID)
	if err != nil {
		return err
	}
	if c.AgentID != agentID || c.AgentVersion != agentVersion || !ValidUserControlScope(requiredScope) || !slices.Contains(c.Scopes, requiredScope) {
		return api.ErrForbidden
	}
	return nil
}
