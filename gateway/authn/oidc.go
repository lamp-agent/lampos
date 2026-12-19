package authn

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

type OIDCService struct {
	providers map[string]oidcProvider
}

var oidcProviderID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func NewOIDCService(cfg OIDCConfig, getenv func(string) string) (*OIDCService, error) {
	if len(cfg.Providers) == 0 {
		return nil, nil
	}
	s := &OIDCService{providers: make(map[string]oidcProvider, len(cfg.Providers))}
	for i, p := range cfg.Providers {
		if p.DefaultRole == "" {
			p.DefaultRole = "member"
		}
		if !oidcProviderID.MatchString(p.ID) || !validOrgID(p.DefaultOrgID) || p.DefaultOrgID == FixtureTenant || orgRoleRank(p.DefaultRole) == 0 ||
			p.Label != "" && (!utf8.ValidString(p.Label) || !ValidLoginID(p.Label, 120)) ||
			!ValidLoginID(p.Issuer, 1024) || !ValidLoginID(p.ClientID, 512) || !api.ValidRemoteSecretRef(p.ClientSecretEnv) {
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
			key: CredentialDigest(strings.Join([]string{p.ID, p.Issuer, p.ClientID, p.RedirectURL, p.DefaultOrgID, p.DefaultRole}, "\x00")),
		}
	}
	return s, nil
}

type OIDCState struct {
	ProviderKey string
	Verifier    string
	Nonce       string
}

// OIDCStates binds a single-use lease to the browser proof cookie.
// Save and Consume must use shared storage across gateway replicas.
type OIDCStates interface {
	New() (state, proof string, err error)
	Save(context.Context, http.ResponseWriter, string, string, bool, OIDCState) error
	Consume(http.ResponseWriter, *http.Request, string, bool) (OIDCState, error)
}

type OIDC struct {
	Login
	Providers *OIDCService
	States    OIDCStates
	Limit     func(context.Context, string) (bool, time.Duration, error)
}

func (s OIDC) List(w http.ResponseWriter, _ *http.Request) {
	type provider struct {
		ID       string `json:"id"`
		Label    string `json:"label"`
		LoginURL string `json:"login_url"`
	}
	providers := []provider{}
	if s.Providers != nil {
		for id, p := range s.Providers.providers {
			label := p.config.Label
			if label == "" {
				label = id
			}
			providers = append(providers, provider{ID: id, Label: label, LoginURL: "/bff/v1/auth/oidc/" + id + "/login"})
		}
		slices.SortFunc(providers, func(a, b provider) int { return strings.Compare(a.ID, b.ID) })
	}
	s.WriteJSON(w, http.StatusOK, struct {
		Providers []provider `json:"providers"`
	}{Providers: providers})
}

func (s OIDC) oidcRequest(w http.ResponseWriter, r *http.Request) (oidcProvider, bool) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return oidcProvider{}, false
	}
	p, ok := s.Providers.providers[r.PathValue("provider")]
	if !ok {
		http.NotFound(w, r)
		return oidcProvider{}, false
	}
	if s.States == nil || s.Authority == nil {
		s.Problem(w, http.StatusServiceUnavailable, "oidc_unavailable")
		return oidcProvider{}, false
	}
	return p, true
}

func (s OIDC) Start(w http.ResponseWriter, r *http.Request) {
	p, ok := s.oidcRequest(w, r)
	if !ok {
		return
	}
	// Give unauthenticated login attempts a dedicated bucket so a flood cannot
	// exhaust the organization's authenticated API allowance.
	if allowed, _, err := s.Limit(r.Context(), "oidc\x00"+p.config.ID); err != nil || !allowed {
		s.Problem(w, http.StatusTooManyRequests, "oidc_login_limited")
		return
	}
	state, proof, err := s.States.New()
	if err != nil {
		s.Fail(w, err)
		return
	}
	verifier, challenge, err := identity.NewPKCE()
	if err != nil {
		s.Fail(w, err)
		return
	}
	nonce, err := identity.OAuthNonce()
	if err != nil {
		s.Fail(w, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	target, err := p.client.AuthorizeURL(ctx, state, nonce, challenge)
	if err != nil {
		s.Problem(w, http.StatusBadGateway, "oidc_provider_unavailable")
		return
	}
	if err := s.States.Save(ctx, w, state, proof, p.secure, OIDCState{p.key, verifier, nonce}); err != nil {
		s.Problem(w, http.StatusServiceUnavailable, "oidc_unavailable")
		return
	}
	http.Redirect(w, r, target, http.StatusFound)
}

func (s OIDC) Callback(w http.ResponseWriter, r *http.Request) {
	p, ok := s.oidcRequest(w, r)
	if !ok {
		return
	}
	if len(r.URL.RawQuery) > 8192 {
		s.authFailure(w, api.ErrForbidden)
		return
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(q["state"]) != 1 || len(q["code"]) != 1 || q.Get("error") != "" ||
		len(q["iss"]) > 1 || q.Has("iss") && q.Get("iss") != p.config.Issuer {
		s.authFailure(w, api.ErrForbidden)
		return
	}
	state := q.Get("state")
	lease, err := s.States.Consume(w, r, state, p.secure)
	if err != nil {
		s.authFailure(w, err)
		return
	}
	if lease.ProviderKey != p.key {
		s.authFailure(w, api.ErrForbidden)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	verified, err := p.client.Exchange(ctx, q.Get("code"), lease.Verifier, lease.Nonce)
	if errors.Is(err, identity.ErrOIDCCredential) {
		s.authFailure(w, api.ErrForbidden)
		return
	}
	if err != nil {
		s.Problem(w, http.StatusBadGateway, "oidc_provider_unavailable")
		return
	}
	link := oidcCredential{Provider: p.config.ID, Issuer: verified.Issuer, Subject: verified.Subject, Email: verified.Email, Org: p.config.DefaultOrgID, Role: p.config.DefaultRole}
	if s.Admit(w, r, link.owner()) {
		s.exchangeToken(w, r.WithContext(ctx), Change{Action: "oidc", OIDC: &link})
	}
}
