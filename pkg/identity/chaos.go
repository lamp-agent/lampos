package identity

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
)

// ChaosVerifier holds a public-only trust set dedicated to drill activation.
// Its keys have no authority to authenticate ordinary gateway clients or RPCs.
type ChaosVerifier struct {
	authority *Authority
	live      []*Authority
}

// NewChaosVerifier rejects workload keys in a separately configured drill
// trust set. Supply the live authority for this deployment to detect key reuse
// even when a signing key has been relabeled with a different key ID.
func NewChaosVerifier(jwks []byte, live ...*Authority) (*ChaosVerifier, error) {
	if len(jwks) > MaxCredentialBytes {
		return nil, errors.New("invalid drill public key set")
	}
	keys, err := publicKeys(jwks)
	if err != nil {
		return nil, errors.New("invalid drill public key set")
	}
	for _, trial := range keys {
		if trial.issuer != service(Gateway) {
			return nil, errors.New("drill keys must have the gateway signing role")
		}
	}
	verifier := &ChaosVerifier{authority: newAuthority("", &KeySet{trusted: keys}), live: slices.Clone(live)}
	if err := verifier.checkIndependentKeys(); err != nil {
		return nil, err
	}
	return verifier, nil
}

func (v *ChaosVerifier) checkIndependentKeys() error {
	drillKeys, err := v.authority.keys.snapshot()
	if err != nil {
		return err
	}
	for _, deployed := range v.live {
		if deployed == nil {
			continue
		}
		pinned, err := deployed.keys.snapshot()
		if err != nil {
			return err
		}
		for _, trial := range drillKeys.trusted {
			for _, known := range pinned.trusted {
				if bytes.Equal(known.key, trial.key) {
					return errors.New("drill keys must be independent of workload keys")
				}
			}
		}
	}
	return nil
}

func (v *ChaosVerifier) VerifyChaosToken(raw string, expected traffic.Compartment) (ChaosGrant, error) {
	// The workload trust set may have rotated since startup.
	if v == nil || v.checkIndependentKeys() != nil {
		return ChaosGrant{}, api.ErrForbidden
	}
	return v.authority.VerifyChaosToken(raw, expected)
}

// NewChaosSigner creates an offline issuer from a dedicated Ed25519 key.
// The public-only JWKS return value can be pinned on serving replicas.
func NewChaosSigner(kid string, private ed25519.PrivateKey) (*Authority, []byte, error) {
	if !validID(kid) || len(private) != ed25519.PrivateKeySize {
		return nil, nil, errors.New("invalid drill signing key")
	}
	key := jwk{Kty: "OKP", Crv: "Ed25519", Alg: "EdDSA", Use: "sig", Kid: kid, Iss: service(Gateway), X: b64.EncodeToString(private.Public().(ed25519.PublicKey))}
	public, err := json.Marshal(map[string][]jwk{"keys": {key}})
	if err != nil {
		return nil, nil, err
	}
	issuer, err := NewAuthority(Gateway, kid, private, public)
	if err != nil {
		return nil, nil, err
	}
	return issuer, public, nil
}

const (
	ChaosTokenHeader = "X-Lamp-Chaos-Token"
	ChaosTokenTTL    = 2 * time.Minute
	chaosTokenKind   = "lamp-chaos+jwt"
	chaosAudience    = "spiffe://lamp/resilience/drill"
)

// Bind each credential to its purpose. Manual, speculative, preview and edge
// credentials target persistent user infrastructure. These must never be
// minted for a drill or accepted by their independently verifying consumers.
func allowedCredentialTraffic(kind string, c Claims) bool {
	if kind != chaosTokenKind && len(c.FaultRules) != 0 {
		return false
	}
	if c.TrafficClass == traffic.Live {
		return kind != chaosTokenKind
	}
	switch kind {
	case access, appService, passport, chaosTokenKind:
		return true
	}
	return false
}

// ChaosGrant bounds a fixed set of faults to one synthetic tenant and user.
// A verified grant reports both the signed expiry and a local monotonic bound.
type ChaosGrant struct {
	Compartment traffic.Compartment
	FaultRules  []string
	ExpiresAt   time.Time
	deadline    time.Time
}

func (g ChaosGrant) VerifiedDeadline() time.Time { return g.deadline }

func validFaultRules(rules []string) bool {
	if len(rules) > 10 {
		return false
	}
	for i, rule := range rules {
		if !traffic.ValidFaultRule(rule) || slices.Contains(rules[:i], rule) {
			return false
		}
	}
	return true
}

func (a *Authority) MintChaosToken(g ChaosGrant, ttl time.Duration) (string, error) {
	c := g.Compartment
	if a == nil || a.role != Gateway || c.Validate() != nil || c.Class != traffic.DrillShadow ||
		ttl < time.Second || ttl > ChaosTokenTTL || !g.ExpiresAt.IsZero() || !validFaultRules(g.FaultRules) {
		return "", api.ErrForbidden
	}
	claims := Claims{Subject: c.UserID, TenantID: c.TenantID, AppID: c.AppID, TrafficClass: c.Class, DrillID: c.DrillID, FaultRules: slices.Clone(g.FaultRules)}
	raw, _, err := a.signAudience(chaosTokenKind, chaosAudience, claims, ttl)
	return raw, err
}

// VerifyChaosToken takes the authenticated owner. The unverified token
// cannot choose the tenant or its recipient. The distinct type and audience
// also prevent an access token or ordinary passport being used for a drill.
func (a *Authority) VerifyChaosToken(raw string, expected traffic.Compartment) (ChaosGrant, error) {
	if expected.Validate() != nil || expected.Class != traffic.DrillShadow {
		return ChaosGrant{}, api.ErrForbidden
	}
	c, signer, err := a.verifyAudience(raw, chaosTokenKind, chaosAudience, ChaosTokenTTL)
	if err != nil || signer != Gateway || c.TrafficClass != expected.Class || c.DrillID != expected.DrillID || c.TenantID != expected.TenantID ||
		c.Subject != expected.UserID || c.AppID != expected.AppID || !validFaultRules(c.FaultRules) {
		return ChaosGrant{}, api.ErrForbidden
	}
	return ChaosGrant{Compartment: expected, FaultRules: c.FaultRules, ExpiresAt: time.Unix(c.ExpiresAt, 0), deadline: c.verifiedDeadline}, nil
}
