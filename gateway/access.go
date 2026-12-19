package gateway

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/gateway/authn"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type Principal struct {
	TenantID string `yaml:"tenant_id"`
	UserID   string `yaml:"user_id"`
	TokenEnv string `yaml:"token_env"`
}

type credentials struct {
	owner  api.Scope
	digest [32]byte
}

type access struct {
	keys          []credentials
	signingKey    []byte
	userAuthority *identity.Authority
	bootstrapKeys []authn.BootstrapCredential
	memoryAuth    *authn.Memory
}

func newAccess(cfg Config, roles Roles, getenv func(string) string) (*access, error) {
	a, err := cfg.configuredAccess(roles, getenv)
	if err != nil {
		return nil, err
	}
	if cfg.Storage.Driver == "memory" {
		a.memoryAuth = authn.NewMemory()
		if roles.Gateway && roles.Realtime && len(a.signingKey) == 0 {
			a.signingKey = make([]byte, 32)
			if _, err := rand.Read(a.signingKey); err != nil {
				return nil, err
			}
		}
	}
	return a, nil
}

// configuredAccess resolves credential references without generating keys or opening stores.
func (cfg Config) configuredAccess(roles Roles, getenv func(string) string) (*access, error) {
	a := &access{}
	seen := map[[32]byte]bool{}
	for _, p := range cfg.Principals {
		if strings.HasPrefix(p.TenantID, "app.") {
			c, err := traffic.ForOwner(p.TenantID, p.UserID)
			if !cfg.Resilience.ChaosEnabled || err != nil || c.Class != traffic.DrillShadow {
				return nil, errors.New("tenant prefix app. is reserved for business applications")
			}
		}
		owner := api.Scope{TenantID: p.TenantID, UserID: p.UserID}
		if err := owner.Validate(); err != nil {
			return nil, err
		}
		if p.TokenEnv == "" {
			return nil, errors.New("principal requires a token environment reference")
		}
		if cfg.PasswordlessLocalFixture && p.TenantID == authn.FixtureTenant {
			return nil, errors.New("principal tenant reserved for local fixture")
		}
		token := getenv(p.TokenEnv)
		if token == "" {
			continue
		} // An unconfigured principal has no credential and cannot sign in.
		hash := sha256.Sum256([]byte(token))
		if seen[hash] {
			return nil, errors.New("bearer credential assigned to multiple principals")
		}
		seen[hash] = true
		a.keys = append(a.keys, credentials{owner, hash})
	}
	if roles.Gateway {
		keys, err := authn.BootstrapKeys(cfg.PasswordlessBootstrap, cfg.PasswordlessLocalFixture, seen, getenv)
		if err != nil {
			return nil, err
		}
		a.bootstrapKeys = keys
	}
	secret := getenv("LAMP_CALL_SIGNING_KEY")
	if secret != "" {
		if len(secret) < 32 || strings.TrimSpace(secret) == "" {
			return nil, errors.New("LAMP_CALL_SIGNING_KEY must contain at least 32 bytes")
		}
		a.signingKey = []byte(secret)
	} else if (roles.Gateway || roles.Realtime) && !(roles.Gateway && roles.Realtime && cfg.Storage.Driver == "memory") {
		return nil, errors.New("set LAMP_CALL_SIGNING_KEY for persistent or split-role call endpoints")
	}
	return a, nil
}

func (a *access) authenticate(r *http.Request) (api.Scope, bool) {
	owner, _, ok := a.authenticateDeadline(r)
	return owner, ok
}

func (a *access) authenticateDeadline(r *http.Request) (api.Scope, time.Time, bool) {
	owner, deadline, ok := a.personalCredential(r)
	return owner, deadline, ok && !traffic.Reserved(owner.TenantID) && !traffic.Reserved(owner.UserID)
}

func (a *access) personalCredential(r *http.Request) (api.Scope, time.Time, bool) {
	value, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || value == "" {
		return api.Scope{}, time.Time{}, false
	}
	if owner, ok := a.staticOwner(value); ok {
		return owner, time.Time{}, true
	}
	if a.userAuthority != nil {
		c, err := a.userAuthority.VerifyAccessClaims(value)
		return c.Owner(), c.VerifiedDeadline(), err == nil
	}
	return api.Scope{}, time.Time{}, false
}

func (a *access) staticOwner(value string) (api.Scope, bool) {
	hash := sha256.Sum256([]byte(value))
	for _, key := range a.keys {
		if subtle.ConstantTimeCompare(key.digest[:], hash[:]) == 1 {
			return key.owner, true
		}
	}
	return api.Scope{}, false
}

// These HMAC tickets grant direct access to serving media and workspace
// endpoints. Check the owner at both ends, including tickets minted earlier.
func liveTicketOwner(owner api.Scope) bool {
	return authn.LiveTicketOwner(owner)
}

func (a *access) issue(ticket callTicket) (string, error) {
	if !liveTicketOwner(ticket.Owner) {
		return "", api.ErrForbidden
	}
	if len(a.signingKey) == 0 {
		return "", errors.New("shared call signer not configured")
	}
	body, err := json.Marshal(ticket)
	if err != nil {
		return "", err
	}
	buf := base64.RawURLEncoding.EncodeToString(body)
	mac := hmac.New(sha256.New, a.signingKey)
	mac.Write([]byte("lamp.call.v1." + buf))
	return buf + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func (a *access) verify(token, id string, now time.Time) (callTicket, error) {
	var out callTicket
	if len(a.signingKey) == 0 || len(token) > 4096 {
		return out, api.ErrForbidden
	}
	body, signature, ok := strings.Cut(token, ".")
	if !ok {
		return out, api.ErrForbidden
	}
	raw, err := base64.RawURLEncoding.DecodeString(signature)
	if err != nil {
		return out, api.ErrForbidden
	}
	mac := hmac.New(sha256.New, a.signingKey)
	mac.Write([]byte("lamp.call.v1." + body))
	if !hmac.Equal(raw, mac.Sum(nil)) {
		return out, api.ErrForbidden
	}
	b, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil || json.Unmarshal(b, &out) != nil || !liveTicketOwner(out.Owner) || out.CallID != id || out.SessionID == "" || out.Expires <= now.Unix() {
		return callTicket{}, api.ErrForbidden
	}
	return out, nil
}

func newUUID() string { return contracts.NewID() }
