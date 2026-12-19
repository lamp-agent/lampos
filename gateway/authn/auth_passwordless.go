package authn

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"unicode"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/identity"
)

const FixtureTenant = "lamp.local-fixture"

type BootstrapGrant struct {
	DataRegion        string `yaml:"data_region"`
	TenantID          string `yaml:"tenant_id"`
	UserID            string `yaml:"user_id"`
	Handle            string `yaml:"handle"`
	DeviceFingerprint string `yaml:"device_fingerprint"`
	TokenEnv          string `yaml:"token_env"`
}

type BootstrapCredential struct {
	owner                      api.Scope
	digest                     [sha256.Size]byte
	handle, device, dataRegion string
}

// BootstrapKeys resolves the selectors and rejects credentials shared
// with a different bootstrap grant or an existing static principal.
func BootstrapKeys(grants []BootstrapGrant, fixture bool, seen map[[32]byte]bool, getenv func(string) string) ([]BootstrapCredential, error) {
	var keys []BootstrapCredential
	for _, grant := range grants {
		if traffic.Reserved(grant.TenantID) || traffic.Reserved(grant.UserID) {
			return nil, errors.New("drill identities cannot use passwordless bootstrap")
		}
		if strings.HasPrefix(grant.TenantID, "app.") {
			return nil, errors.New("tenant prefix app. is reserved for business applications")
		}
		owner := api.Scope{TenantID: grant.TenantID, UserID: grant.UserID}
		if grant.DataRegion != "" && !api.ValidDataRegion(grant.DataRegion) || owner.Validate() != nil || !ValidLoginID(owner.TenantID, 512) || !ValidLoginID(owner.UserID, 255) ||
			grant.TokenEnv == "" || (fixture && owner.TenantID == FixtureTenant) {
			return nil, errors.New("invalid passwordless bootstrap grant")
		}
		handle := grant.Handle
		if handle == "" {
			handle = grant.UserID
		}
		if !ValidLoginID(handle, 200) || (grant.DeviceFingerprint != "" && !ValidLoginID(grant.DeviceFingerprint, 255)) {
			return nil, errors.New("invalid passwordless login selector")
		}
		raw := getenv(grant.TokenEnv)
		if raw == "" {
			continue
		}
		sum := sha256.Sum256([]byte(raw))
		if len(raw) < 32 || len(raw) > 1024 || seen[sum] {
			return nil, errors.New("bootstrap credential invalid or reused")
		}
		seen[sum] = true
		keys = append(keys, BootstrapCredential{owner, sum, handle, grant.DeviceFingerprint, grant.DataRegion})
	}
	return keys, nil
}

// LiveTicketOwner excludes shadow principals from live credentials.
func LiveTicketOwner(owner api.Scope) bool {
	c, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	return err == nil && c.Class == traffic.Live
}

type Login struct {
	HTTP
	Authority    *identity.Authority
	Driver       string
	LocalFixture bool
	Keys         []BootstrapCredential
	Change       func(context.Context, Change) (api.Scope, error)
}

type loginRequest struct {
	Handle string `json:"handle"`
	Device string `json:"device_fingerprint"`
	Ticket string `json:"bootstrap_token"`
}

type TokenPair struct {
	Access    string `json:"access_token"`
	Refresh   string `json:"refresh_token"`
	Type      string `json:"token_type"`
	ExpiresIn int64  `json:"expires_in"`
}

func IsLocalHost(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		host = address
	}
	return strings.EqualFold(host, "localhost") || net.ParseIP(strings.Trim(host, "[]")).IsLoopback()
}

// LocalLogin requires loopback listeners at both ends of the request.
// The caller verifies that this is an in-process memory fixture.
func LocalLogin(r *http.Request) bool {
	if !IsLocalHost(r.RemoteAddr) || !IsLocalHost(r.Host) {
		return false
	}
	if r.Header.Get("Forwarded") != "" {
		return false
	}
	for _, header := range []string{"X-Forwarded-For", "X-Forwarded-Host", "X-Real-IP"} {
		for _, values := range r.Header.Values(header) {
			for _, address := range strings.Split(values, ",") {
				if !IsLocalHost(strings.TrimSpace(address)) {
					return false
				}
			}
		}
	}
	if origin := r.Header.Get("Origin"); origin != "" {
		u, err := url.Parse(origin)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || !IsLocalHost(u.Host) {
			return false
		}
	}
	return true
}

func CredentialDigest(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func ValidLoginID(s string, maxBytes int) bool {
	return s != "" && len(s) <= maxBytes && strings.TrimSpace(s) == s && strings.IndexFunc(s, unicode.IsControl) < 0
}

func (s Login) loginOwner(r *http.Request, q loginRequest) (api.Scope, string, string, error) {
	q.Handle = strings.TrimSpace(q.Handle)
	q.Device = strings.TrimSpace(q.Device)
	if (q.Handle == "") == (q.Device == "") || (q.Handle != "" && !ValidLoginID(q.Handle, 200)) ||
		(q.Device != "" && !ValidLoginID(q.Device, 255)) || len(q.Ticket) > 1024 {
		return api.Scope{}, "", "", api.ErrInvalid
	}
	if q.Ticket != "" {
		hash := sha256.Sum256([]byte(q.Ticket))
		for _, key := range s.Keys {
			if subtle.ConstantTimeCompare(hash[:], key.digest[:]) == 1 &&
				((q.Handle != "" && q.Handle == key.handle) || (q.Device != "" && q.Device == key.device)) {
				return key.owner, hex.EncodeToString(hash[:]), key.dataRegion, nil
			}
		}
		return api.Scope{}, "", "", api.ErrForbidden
	}
	if !s.LocalFixture || !LocalLogin(r) {
		return api.Scope{}, "", "", api.ErrForbidden
	}
	subject := "handle." + q.Handle
	if q.Device != "" {
		subject = "device." + CredentialDigest(q.Device)
	}
	return api.Scope{TenantID: FixtureTenant, UserID: subject}, "", "", nil
}

func (s Login) authReady(w http.ResponseWriter) bool {
	if s.Authority == nil || (s.Driver != "memory" && s.Driver != "postgres") {
		s.Problem(w, http.StatusServiceUnavailable, "passwordless_unavailable")
		return false
	}
	return true
}

func (s Login) Passwordless(w http.ResponseWriter, r *http.Request) {
	if !s.authReady(w) {
		return
	}
	var q loginRequest
	if s.Decode(http.MaxBytesReader(w, r.Body, 4096), &q) != nil {
		s.Fail(w, api.ErrInvalid)
		return
	}
	owner, ticket, region, err := s.loginOwner(r, q)
	if err != nil {
		s.authFailure(w, err)
		return
	}
	if s.Admit(w, r, owner) {
		s.exchangeToken(w, r, Change{Action: "login", Owner: owner, TicketDigest: ticket, DataRegion: region})
	}
}

func (s Login) RefreshUser(w http.ResponseWriter, r *http.Request) {
	if !s.authReady(w) {
		return
	}
	var q struct {
		Refresh string `json:"refresh_token"`
	}
	if s.Decode(http.MaxBytesReader(w, r.Body, 4096), &q) != nil {
		s.Fail(w, api.ErrInvalid)
		return
	}
	if raw, err := base64.RawURLEncoding.Strict().DecodeString(q.Refresh); err != nil || len(raw) != 32 {
		s.authFailure(w, api.ErrForbidden)
		return
	}
	s.exchangeToken(w, r, Change{Action: "refresh", PriorDigest: CredentialDigest(q.Refresh)})
}

func (s Login) authFailure(w http.ResponseWriter, err error) {
	if errors.Is(err, api.ErrForbidden) {
		s.Problem(w, http.StatusUnauthorized, "invalid_credential")
		return
	}
	s.Fail(w, err)
}

func (s Login) exchangeToken(w http.ResponseWriter, r *http.Request, change Change) {
	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		s.Fail(w, err)
		return
	}
	refresh := base64.RawURLEncoding.EncodeToString(secret[:])
	change.NextDigest = CredentialDigest(refresh)
	owner, err := s.Change(r.Context(), change)
	if err != nil {
		s.authFailure(w, err)
		return
	}
	jwt, err := s.Authority.MintAccess(owner)
	if err != nil {
		s.Fail(w, err)
		return
	}
	s.WriteJSON(w, http.StatusOK, TokenPair{jwt, refresh, "Bearer", int64(identity.AccessTTL.Seconds())})
}
