package gateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type OIDCConfig struct {
	Providers []OIDCProviderConfig `yaml:"providers"`
}

type OIDCProviderConfig struct {
	ID               string   `yaml:"id"`
	Label            string   `yaml:"label"`
	Issuer           string   `yaml:"issuer"`
	ClientID         string   `yaml:"client_id"`
	ClientSecretEnv  string   `yaml:"client_secret_env"`
	RedirectURL      string   `yaml:"redirect_url"`
	JWKSURL          string   `yaml:"jwks_url"`
	AuthorizationURL string   `yaml:"authorization_url"`
	TokenURL         string   `yaml:"token_url"`
	Scopes           []string `yaml:"scopes"`
	DefaultOrgID     string   `yaml:"default_org_id"`
	DefaultRole      string   `yaml:"default_role"`
}

type oidcProvider struct {
	config OIDCProviderConfig
	client *identity.OIDCProvider
	secure bool
	key    string
}

type oidcService struct {
	providers map[string]oidcProvider
}

var oidcProviderID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func newOIDCService(cfg OIDCConfig, getenv func(string) string) (*oidcService, error) {
	if len(cfg.Providers) == 0 {
		return nil, nil
	}
	s := &oidcService{providers: make(map[string]oidcProvider, len(cfg.Providers))}
	for i, p := range cfg.Providers {
		if p.DefaultRole == "" {
			p.DefaultRole = "member"
		}
		if !oidcProviderID.MatchString(p.ID) || !validOrgID(p.DefaultOrgID) || p.DefaultOrgID == fixtureTenant || orgRoleRank(p.DefaultRole) == 0 ||
			p.Label != "" && (!utf8.ValidString(p.Label) || !validLoginID(p.Label, 120)) ||
			!validLoginID(p.Issuer, 1024) || !validLoginID(p.ClientID, 512) || !api.ValidRemoteSecretRef(p.ClientSecretEnv) {
			return nil, fmt.Errorf("invalid oidc.providers[%d] configuration", i)
		}
		if _, exists := s.providers[p.ID]; exists {
			return nil, errors.New("duplicate OIDC provider ID")
		}
		secret := getenv(p.ClientSecretEnv)
		if secret == "" || len(secret) > 4096 {
			return nil, fmt.Errorf("invalid oidc.providers[%d] client secret environment value", i)
		}
		client, err := identity.NewOIDCProvider(identity.OIDCProviderOptions{
			Issuer: p.Issuer, ClientID: p.ClientID, ClientSecret: secret, RedirectURL: p.RedirectURL,
			AuthorizationURL: p.AuthorizationURL, TokenURL: p.TokenURL, JWKSURL: p.JWKSURL, Scopes: p.Scopes,
		}, nil)
		if err != nil {
			return nil, fmt.Errorf("oidc.providers[%d]: %w", i, err)
		}
		redirect, err := url.Parse(p.RedirectURL)
		if err != nil || !strings.HasSuffix(redirect.EscapedPath(), "/v1/auth/oidc/"+p.ID+"/callback") {
			return nil, fmt.Errorf("oidc.providers[%d] redirect_url must address its gateway callback", i)
		}
		s.providers[p.ID] = oidcProvider{
			config: p, client: client, secure: redirect.Scheme == "https",
			key: credentialDigest(strings.Join([]string{p.ID, p.Issuer, p.ClientID, p.RedirectURL, p.DefaultOrgID, p.DefaultRole}, "\x00")),
		}
	}
	return s, nil
}

type oidcState struct {
	ProviderKey string
	Verifier    string
	Nonce       string
}

func (s *service) mountOIDC(mux *http.ServeMux) {
	if !s.roles.Gateway {
		return
	}
	mux.HandleFunc("GET /v1/auth/oidc/providers", s.listOIDCProviders)
	if s.oidc != nil {
		mux.HandleFunc("GET /v1/auth/oidc/{provider}/login", s.oidcLogin)
		mux.HandleFunc("GET /v1/auth/oidc/{provider}/callback", s.oidcCallback)
	}
}

func (s *service) listOIDCProviders(w http.ResponseWriter, _ *http.Request) {
	type provider struct {
		ID       string `json:"id"`
		Label    string `json:"label"`
		LoginURL string `json:"login_url"`
	}
	providers := []provider{}
	if s.oidc != nil {
		for id, p := range s.oidc.providers {
			label := p.config.Label
			if label == "" {
				label = id
			}
			providers = append(providers, provider{ID: id, Label: label, LoginURL: "/bff/v1/auth/oidc/" + id + "/login"})
		}
		slices.SortFunc(providers, func(a, b provider) int { return strings.Compare(a.ID, b.ID) })
	}
	writeJSON(w, http.StatusOK, struct {
		Providers []provider `json:"providers"`
	}{Providers: providers})
}

func (s *service) oidcRequest(w http.ResponseWriter, r *http.Request) (oidcProvider, bool) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return oidcProvider{}, false
	}
	p, ok := s.oidc.providers[r.PathValue("provider")]
	if !ok {
		http.NotFound(w, r)
		return oidcProvider{}, false
	}
	if s.cache == nil || s.access == nil || s.access.userAuthority == nil {
		callProblem(w, http.StatusServiceUnavailable, "oidc_unavailable")
		return oidcProvider{}, false
	}
	return p, true
}

func (s *service) oidcLogin(w http.ResponseWriter, r *http.Request) {
	p, ok := s.oidcRequest(w, r)
	if !ok {
		return
	}
	// Give unauthenticated login attempts a dedicated bucket so a flood cannot
	// exhaust the organization's authenticated API allowance.
	if allowed, _, err := s.limits.admit(r.Context(), "oidc\x00"+p.config.ID); err != nil || !allowed {
		callProblem(w, http.StatusTooManyRequests, "oidc_login_limited")
		return
	}
	state, proof, err := newOAuthState()
	if err != nil {
		fail(w, err)
		return
	}
	verifier, challenge, err := identity.NewPKCE()
	if err != nil {
		fail(w, err)
		return
	}
	nonce, err := identity.OAuthNonce()
	if err != nil {
		fail(w, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	target, err := p.client.AuthorizeURL(ctx, state, nonce, challenge)
	if err != nil {
		callProblem(w, http.StatusBadGateway, "oidc_provider_unavailable")
		return
	}
	if err := setOAuthState(ctx, s.cache, nil, "oidc", oauthStateKey(state, proof), oidcState{p.key, verifier, nonce}); err != nil {
		callProblem(w, http.StatusServiceUnavailable, "oidc_unavailable")
		return
	}
	writeOAuthCookie(w, "oidc", state, proof, p.secure)
	http.Redirect(w, r, target, http.StatusFound)
}

func (s *service) oidcCallback(w http.ResponseWriter, r *http.Request) {
	p, ok := s.oidcRequest(w, r)
	if !ok {
		return
	}
	if len(r.URL.RawQuery) > 8192 {
		authFailure(w, api.ErrForbidden)
		return
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(q["state"]) != 1 || len(q["code"]) != 1 || q.Get("error") != "" ||
		len(q["iss"]) > 1 || q.Has("iss") && q.Get("iss") != p.config.Issuer {
		authFailure(w, api.ErrForbidden)
		return
	}
	state := q.Get("state")
	proof, err := readOAuthCookie(r, "oidc", state, p.secure)
	if err != nil {
		authFailure(w, err)
		return
	}
	var lease oidcState
	if err := consumeOAuthState(r.Context(), s.cache, nil, "oidc", oauthStateKey(state, proof), &lease); err != nil {
		authFailure(w, err)
		return
	}
	writeOAuthCookie(w, "oidc", state, "", p.secure)
	if lease.ProviderKey != p.key {
		authFailure(w, api.ErrForbidden)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	verified, err := p.client.Exchange(ctx, q.Get("code"), lease.Verifier, lease.Nonce)
	if errors.Is(err, identity.ErrOIDCCredential) {
		authFailure(w, api.ErrForbidden)
		return
	}
	if err != nil {
		callProblem(w, http.StatusBadGateway, "oidc_provider_unavailable")
		return
	}
	link := oidcCredential{Provider: p.config.ID, Issuer: verified.Issuer, Subject: verified.Subject, Email: verified.Email, Org: p.config.DefaultOrgID, Role: p.config.DefaultRole}
	if s.admit(w, r, link.owner()) {
		s.exchangeToken(w, r.WithContext(ctx), authChange{Action: "oidc", OIDC: &link})
	}
}
