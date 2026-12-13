package gateway

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

const fixtureTenant = "lamp.local-fixture"

type BootstrapGrant struct {
	DataRegion        string `yaml:"data_region"`
	TenantID          string `yaml:"tenant_id"`
	UserID            string `yaml:"user_id"`
	Handle            string `yaml:"handle"`
	DeviceFingerprint string `yaml:"device_fingerprint"`
	TokenEnv          string `yaml:"token_env"`
}

type bootstrapCredential struct {
	owner                      api.Scope
	digest                     [sha256.Size]byte
	handle, device, dataRegion string
}

type loginRequest struct {
	Handle string `json:"handle"`
	Device string `json:"device_fingerprint"`
	Ticket string `json:"bootstrap_token"`
}

type tokenPair struct {
	Access    string `json:"access_token"`
	Refresh   string `json:"refresh_token"`
	Type      string `json:"token_type"`
	ExpiresIn int64  `json:"expires_in"`
}

func isLocalHost(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		host = address
	}
	return strings.EqualFold(host, "localhost") || net.ParseIP(strings.Trim(host, "[]")).IsLoopback()
}

func (s *service) localLogin(r *http.Request) bool {
	// This development mode assumes both the Next.js listener and Gateway
	// bind to loopback. An external reverse proxy must use ticketed login.
	if !s.config.PasswordlessLocalFixture || s.config.Storage.Driver != "memory" ||
		!s.roles.Gateway || !s.roles.Harness || s.brain != nil || s.config.RuntimeURL != "" || !isLocalHost(s.config.Listen) ||
		!isLocalHost(r.RemoteAddr) || !isLocalHost(r.Host) {
		return false
	}
	if r.Header.Get("Forwarded") != "" {
		return false
	}
	for _, header := range []string{"X-Forwarded-For", "X-Forwarded-Host", "X-Real-IP"} {
		for _, values := range r.Header.Values(header) {
			for _, address := range strings.Split(values, ",") {
				if !isLocalHost(strings.TrimSpace(address)) {
					return false
				}
			}
		}
	}
	if origin := r.Header.Get("Origin"); origin != "" {
		u, err := url.Parse(origin)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || !isLocalHost(u.Host) {
			return false
		}
	}
	return true
}

func credentialDigest(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func validLoginID(s string, maxBytes int) bool {
	return s != "" && len(s) <= maxBytes && strings.TrimSpace(s) == s && strings.IndexFunc(s, unicode.IsControl) < 0
}

func (s *service) loginOwner(r *http.Request, q loginRequest) (api.Scope, string, string, error) {
	q.Handle = strings.TrimSpace(q.Handle)
	q.Device = strings.TrimSpace(q.Device)
	if (q.Handle == "") == (q.Device == "") || (q.Handle != "" && !validLoginID(q.Handle, 200)) ||
		(q.Device != "" && !validLoginID(q.Device, 255)) || len(q.Ticket) > 1024 {
		return api.Scope{}, "", "", api.ErrInvalid
	}
	if q.Ticket != "" {
		hash := sha256.Sum256([]byte(q.Ticket))
		for _, key := range s.access.bootstrapKeys {
			if subtle.ConstantTimeCompare(hash[:], key.digest[:]) == 1 &&
				((q.Handle != "" && q.Handle == key.handle) || (q.Device != "" && q.Device == key.device)) {
				return key.owner, hex.EncodeToString(hash[:]), key.dataRegion, nil
			}
		}
		return api.Scope{}, "", "", api.ErrForbidden
	}
	if !s.localLogin(r) {
		return api.Scope{}, "", "", api.ErrForbidden
	}
	subject := "handle." + q.Handle
	if q.Device != "" {
		subject = "device." + credentialDigest(q.Device)
	}
	return api.Scope{TenantID: fixtureTenant, UserID: subject}, "", "", nil
}

func (s *service) mountPhase4Auth(mux *http.ServeMux) {
	if !s.roles.Gateway {
		return
	}
	mux.HandleFunc("POST /v1/auth/passwordless", s.passwordless)
	mux.HandleFunc("POST /v1/auth/refresh", s.refreshUser)
	mux.HandleFunc("GET /v1/me", s.authenticated(s.currentUser))
}

func (s *service) currentUser(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	if s.config.OrganizationRBAC.Enabled {
		out, err := s.organizationControl(r.Context(), organizationRequest{Owner: owner, Action: "profile"})
		if err != nil {
			fail(w, err)
			return
		}
		if out.Profile != nil {
			s.writeCurrentUser(w, owner, out.Profile.DotID, *out.Profile)
			return
		}
	}
	dot, primary, err := s.control().EnsureDot(r.Context(), owner)
	if err != nil {
		fail(w, err)
		return
	}
	s.writeCurrentUser(w, owner, dot.ID, primary)
}

// A separated Gateway cannot attest the Runtime's provider configuration.
// Do not infer demo mode from the hostname, handle or a single fallback.
func (s *service) localChatFixture() bool {
	cfg := s.config.Providers
	if !s.roles.Harness || len(cfg.Routes[providers.DotChat]) == 0 {
		return false
	}
	for _, role := range []providers.Role{providers.DotChat, providers.Economy, providers.Frontier, providers.Worker, cfg.DegradedModelRole} {
		for _, name := range cfg.Routes[role] {
			if cfg.Endpoints[name].Protocol != "loopback" {
				return false
			}
		}
	}
	return true
}

func (s *service) writeCurrentUser(w http.ResponseWriter, owner api.Scope, dotID string, primary harness.Session) {
	resp := map[string]any{
		"user":            map[string]string{"id": owner.UserID, "tenant_id": owner.TenantID},
		"dot":             map[string]string{"id": dotID, "user_id": owner.UserID},
		"primary_session": sessionJSON(primary),
	}
	if s.localChatFixture() {
		resp["loopback_chat"] = true
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *service) authReady(w http.ResponseWriter) bool {
	if s.access == nil || s.access.userAuthority == nil || (s.config.Storage.Driver != "memory" && s.config.Storage.Driver != "postgres") {
		callProblem(w, http.StatusServiceUnavailable, "passwordless_unavailable")
		return false
	}
	return true
}

func (s *service) passwordless(w http.ResponseWriter, r *http.Request) {
	if !s.authReady(w) {
		return
	}
	var q loginRequest
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 4096), &q) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	owner, ticket, region, err := s.loginOwner(r, q)
	if err != nil {
		authFailure(w, err)
		return
	}
	if s.admit(w, r, owner) {
		s.exchangeToken(w, r, authChange{Action: "login", Owner: owner, TicketDigest: ticket, DataRegion: region})
	}
}

func (s *service) refreshUser(w http.ResponseWriter, r *http.Request) {
	if !s.authReady(w) {
		return
	}
	var q struct {
		Refresh string `json:"refresh_token"`
	}
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 4096), &q) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	if raw, err := base64.RawURLEncoding.Strict().DecodeString(q.Refresh); err != nil || len(raw) != 32 {
		authFailure(w, api.ErrForbidden)
		return
	}
	s.exchangeToken(w, r, authChange{Action: "refresh", PriorDigest: credentialDigest(q.Refresh)})
}

func authFailure(w http.ResponseWriter, err error) {
	if errors.Is(err, api.ErrForbidden) {
		callProblem(w, http.StatusUnauthorized, "invalid_credential")
		return
	}
	fail(w, err)
}

func (s *service) exchangeToken(w http.ResponseWriter, r *http.Request, change authChange) {
	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		fail(w, err)
		return
	}
	refresh := base64.RawURLEncoding.EncodeToString(secret[:])
	change.NextDigest = credentialDigest(refresh)
	owner, err := s.changeUserCredential(r.Context(), change)
	if err != nil {
		authFailure(w, err)
		return
	}
	jwt, err := s.access.userAuthority.MintAccess(owner)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, tokenPair{jwt, refresh, "Bearer", int64(identity.AccessTTL.Seconds())})
}

func (s *service) changeUserCredential(ctx context.Context, change authChange) (api.Scope, error) {
	if s.brain == nil || s.roles.Harness {
		return s.applyAuth(ctx, change)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	body, err := s.brain.post(ctx, "Auth", change)
	if err != nil {
		return api.Scope{}, err
	}
	defer body.Close()
	var owner api.Scope
	if err := json.NewDecoder(io.LimitReader(body, 4096)).Decode(&owner); err != nil {
		return api.Scope{}, err
	}
	return owner, owner.Validate()
}

// Called only after the Runtime RPC gateway-workload check.
func (s *service) rpcPhase4Auth(w http.ResponseWriter, r *http.Request) {
	if s.runtimeAuthority == nil {
		callProblem(w, http.StatusUnauthorized, "invalid_service_identity")
		return
	}
	var q authChange
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 4096), &q) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	if q.Action == "login" && q.TicketDigest == "" {
		fail(w, api.ErrForbidden)
		return
	}
	owner, err := s.applyAuth(r.Context(), q)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, owner)
}
