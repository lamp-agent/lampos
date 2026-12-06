// Package identity signs and verifies role-bound lamp workload and user credentials.
package identity

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

const (
	Gateway = "gateway"
	// App is a verification-only audience. The consumer BFF never signs
	// workload credentials and is not a trusted JWKS issuer.
	App            = "app"
	Runtime        = "runtime"
	Computerd      = "computerd"
	Realtime       = "realtime"
	Scheduler      = "scheduler"
	Evolved        = "evolved"
	PassportHeader = "X-Lamp-Agent-Passport"
)

var b64 = base64.RawURLEncoding.Strict()

func service(role string) string { return "spiffe://lamp/svc/" + role }

func knownRole(role string) bool {
	switch role {
	case Gateway, Runtime, Computerd, Realtime, Scheduler, Evolved:
		return true
	}
	return false
}

func knownAudience(role string) bool { return role == App || knownRole(role) }

type publicKey struct {
	issuer string
	key    ed25519.PublicKey
}

type Authority struct {
	role  string
	keys  *keyRing
	now   func() time.Time
	after func(time.Duration) <-chan time.Time
}

type jwk struct {
	Kty string  `json:"kty"`
	Crv string  `json:"crv"`
	Kid string  `json:"kid"`
	X   string  `json:"x"`
	Iss string  `json:"iss"`
	Alg string  `json:"alg,omitempty"`
	Use string  `json:"use,omitempty"`
	D   *string `json:"d,omitempty"`
}

// NewAuthority accepts a public JWKS pinned by the operator. The iss extension
// binds each kid to exactly one service. Old verifying keys may coexist during rotation.
func NewAuthority(role, kid string, private ed25519.PrivateKey, jwks []byte) (*Authority, error) {
	set, err := signingKeys(role, kid, private, jwks)
	if err != nil {
		return nil, err
	}
	return newAuthority(role, set), nil
}

func newAuthority(role string, set *KeySet) *Authority {
	a := &Authority{role: role, keys: &keyRing{}, now: time.Now, after: time.After}
	a.keys.current.Store(set)
	return a
}

func signingKeys(role, kid string, private ed25519.PrivateKey, jwks []byte) (*KeySet, error) {
	if !knownRole(role) || !validID(kid) || len(private) != ed25519.PrivateKeySize {
		return nil, errors.New("invalid service signing configuration")
	}
	keys, err := publicKeys(jwks)
	if err != nil {
		return nil, err
	}
	local := keys[kid]
	if local.issuer != service(role) || !bytes.Equal(local.key, private.Public().(ed25519.PublicKey)) ||
		!bytes.Equal(private, ed25519.NewKeyFromSeed(private.Seed())) {
		return nil, errors.New("service signer does not match its trusted public key")
	}
	return &KeySet{kid: kid, private: bytes.Clone(private), trusted: keys}, nil
}

func publicKeys(jwks []byte) (map[string]publicKey, error) {
	var set struct {
		Keys []jwk `json:"keys"`
	}
	if err := json.Unmarshal(jwks, &set); err != nil || len(set.Keys) == 0 {
		return nil, errors.New("invalid public identity JWKS")
	}
	keys := make(map[string]publicKey, len(set.Keys))
	keyRoles := map[string]string{}
	for _, k := range set.Keys {
		raw, err := b64.DecodeString(k.X)
		role, ok := strings.CutPrefix(k.Iss, "spiffe://lamp/svc/")
		if !ok || !knownRole(role) || !validID(k.Kid) || k.Kty != "OKP" || k.Crv != "Ed25519" ||
			k.D != nil || (k.Alg != "" && k.Alg != "EdDSA") || (k.Use != "" && k.Use != "sig") || err != nil || len(raw) != ed25519.PublicKeySize {
			return nil, errors.New("invalid public service verification key")
		}
		keyMaterial := string(raw)
		if _, exists := keys[k.Kid]; exists || (keyRoles[keyMaterial] != "" && keyRoles[keyMaterial] != role) {
			return nil, errors.New("ambiguous key identity or shared cross-service key")
		}
		keys[k.Kid] = publicKey{k.Iss, raw}
		keyRoles[keyMaterial] = role
	}
	return keys, nil
}

// WorkloadVerifier accepts tokens for one audience and holds only public keys.
type WorkloadVerifier struct{ authority *Authority }

func NewWorkloadVerifier(role string, jwks []byte) (*WorkloadVerifier, error) {
	if !knownAudience(role) {
		return nil, errors.New("unknown workload audience")
	}
	keys, err := publicKeys(jwks)
	if err != nil {
		return nil, err
	}
	return &WorkloadVerifier{newAuthority(role, &KeySet{trusted: keys})}, nil
}

func (v *WorkloadVerifier) VerifyWorkload(raw string, callers ...string) (string, error) {
	return v.authority.VerifyWorkload(raw, callers...)
}

// NewDevelopmentAuthorities generates independent, process-local keys for a
// single all-in-one development launcher or test.
func NewDevelopmentAuthorities() (map[string]*Authority, error) {
	return NewDevelopmentAuthoritiesWithClock(time.Now)
}

// NewDevelopmentAuthoritiesWithClock creates an isolated set of development
// keys whose issuer and verifier share a clock. Operator keys use NewAuthority.
func NewDevelopmentAuthoritiesWithClock(now func() time.Time) (map[string]*Authority, error) {
	if now == nil {
		return nil, errors.New("development authorities require a clock")
	}
	private := map[string]ed25519.PrivateKey{}
	var keys []jwk
	for _, role := range []string{Gateway, Runtime, Computerd, Realtime, Scheduler, Evolved} {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, err
		}
		keys = append(keys, jwk{Kty: "OKP", Crv: "Ed25519", Kid: role, X: b64.EncodeToString(pub), Iss: service(role), Alg: "EdDSA", Use: "sig"})
		private[role] = priv
	}
	raw, err := json.Marshal(map[string]any{"keys": keys})
	if err != nil {
		return nil, err
	}
	out := map[string]*Authority{}
	for role, key := range private {
		out[role], err = NewAuthority(role, role, key, raw)
		if err != nil {
			return nil, err
		}
		out[role].now = now
	}
	return out, nil
}
