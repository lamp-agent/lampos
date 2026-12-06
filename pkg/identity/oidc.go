package identity

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	jose "github.com/go-jose/go-jose/v3"
	"github.com/go-jose/go-jose/v3/jwt"
	"golang.org/x/sync/singleflight"
)

// ErrOIDCCredential identifies a rejected provider credential without carrying
// any provider response, code, token or claim details.
var ErrOIDCCredential = errors.New("invalid OIDC credential")

var errOIDCProvider = errors.New("OIDC provider unavailable")

func OAuthNonce() (string, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw[:]), nil
}

func NewPKCE() (verifier, challenge string, err error) {
	verifier, err = OAuthNonce()
	if err != nil {
		return "", "", err
	}
	digest := sha256.Sum256([]byte(verifier))
	return verifier, base64.RawURLEncoding.EncodeToString(digest[:]), nil
}

type OIDCProviderOptions struct {
	Issuer, ClientID, ClientSecret, RedirectURL string
	AuthorizationURL, TokenURL, JWKSURL         string
	Scopes                                      []string
}

type oidcMetadata struct {
	Issuer    string   `json:"issuer"`
	Authorize string   `json:"authorization_endpoint"`
	Token     string   `json:"token_endpoint"`
	JWKS      string   `json:"jwks_uri"`
	Auth      []string `json:"token_endpoint_auth_methods_supported"`
}

type OIDCProvider struct {
	opts        OIDCProviderOptions
	http        *http.Client
	mu          sync.Mutex
	loads       singleflight.Group
	metadata    oidcMetadata
	metadataAt  time.Time
	keys        *jose.JSONWebKeySet
	keysURL     string
	keysAt      time.Time
	keysTryAt   time.Time
	keysForceAt time.Time
}

type OIDCIdentity struct {
	Issuer, Subject, Email string
}

// NewOIDCProvider accepts HTTPS and local HTTP test endpoints. The transport
// may be supplied by the host. Redirects are disabled for all provider calls.
func NewOIDCProvider(opts OIDCProviderOptions, client *http.Client) (*OIDCProvider, error) {
	if !oidcEndpoint(opts.Issuer, false) || !oidcEndpoint(opts.RedirectURL, false) ||
		opts.ClientID == "" || opts.ClientSecret == "" || len(opts.Scopes) > 32 {
		return nil, errors.New("invalid OIDC provider configuration")
	}
	if (opts.AuthorizationURL != "" || opts.TokenURL != "") &&
		(!oidcEndpoint(opts.AuthorizationURL, true) || !oidcEndpoint(opts.TokenURL, true) || opts.JWKSURL == "") {
		return nil, errors.New("invalid explicit OIDC endpoints")
	}
	if opts.JWKSURL != "" && !oidcEndpoint(opts.JWKSURL, true) {
		return nil, errors.New("invalid OIDC JWKS URL")
	}
	for _, scope := range opts.Scopes {
		if scope == "" || len(scope) > 128 || strings.ContainsAny(scope, " \t\r\n\x00") {
			return nil, errors.New("invalid OIDC scope")
		}
	}
	opts.Scopes = slices.Clone(opts.Scopes)
	if !slices.Contains(opts.Scopes, "openid") {
		opts.Scopes = append([]string{"openid"}, opts.Scopes...)
	}
	configured := http.Client{}
	if client != nil {
		configured.Transport = client.Transport
	}
	configured.Timeout = 10 * time.Second
	configured.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &OIDCProvider{opts: opts, http: &configured}, nil
}

func oidcEndpoint(raw string, allowQuery bool) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || (!allowQuery && (u.RawQuery != "" || u.ForceQuery)) {
		return false
	}
	return u.Scheme == "https" || u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback())
}

func (p *OIDCProvider) getJSON(ctx context.Context, target string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return errOIDCProvider
	}
	return p.receiveJSON(req, out)
}

func (p *OIDCProvider) receiveJSON(req *http.Request, out any) error {
	req.Header.Set("Accept", "application/json")
	res, err := p.http.Do(req)
	if err != nil {
		return errOIDCProvider
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return errOIDCProvider
	}
	const maxOIDCResponse = 256 << 10
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxOIDCResponse+1))
	if err != nil || len(raw) > maxOIDCResponse || json.Unmarshal(raw, out) != nil {
		return errOIDCProvider
	}
	return nil
}

func (p *OIDCProvider) discover(ctx context.Context) (oidcMetadata, error) {
	if p.opts.AuthorizationURL != "" {
		return oidcMetadata{Issuer: p.opts.Issuer, Authorize: p.opts.AuthorizationURL, Token: p.opts.TokenURL, JWKS: p.opts.JWKSURL}, nil
	}
	p.mu.Lock()
	cached, fresh := p.metadata, time.Since(p.metadataAt) < time.Hour
	p.mu.Unlock()
	if fresh {
		return cached, nil
	}
	value, err := oidcLoad(ctx, &p.loads, "discovery", func() (any, error) {
		var m oidcMetadata
		target := strings.TrimSuffix(p.opts.Issuer, "/") + "/.well-known/openid-configuration"
		if err := p.getJSON(ctx, target, &m); err != nil {
			return nil, err
		}
		if p.opts.JWKSURL != "" {
			m.JWKS = p.opts.JWKSURL
		}
		if m.Issuer != p.opts.Issuer || !oidcEndpoint(m.Authorize, true) || !oidcEndpoint(m.Token, true) || !oidcEndpoint(m.JWKS, true) {
			return nil, errOIDCProvider
		}
		p.mu.Lock()
		p.metadata, p.metadataAt = m, time.Now()
		p.mu.Unlock()
		return m, nil
	})
	if err != nil {
		return oidcMetadata{}, err
	}
	return value.(oidcMetadata), nil
}

func oidcLoad(ctx context.Context, loads *singleflight.Group, key string, f func() (any, error)) (any, error) {
	select {
	case result := <-loads.DoChan(key, f):
		return result.Val, result.Err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p *OIDCProvider) AuthorizeURL(ctx context.Context, state, nonce, challenge string) (string, error) {
	m, err := p.discover(ctx)
	if err != nil {
		return "", err
	}
	u, err := url.Parse(m.Authorize)
	if err != nil {
		return "", errOIDCProvider
	}
	q := u.Query()
	q.Set("response_type", "code")
	q.Set("response_mode", "query")
	q.Set("client_id", p.opts.ClientID)
	q.Set("redirect_uri", p.opts.RedirectURL)
	q.Set("scope", strings.Join(p.opts.Scopes, " "))
	q.Set("state", state)
	q.Set("nonce", nonce)
	q.Set("code_challenge", challenge)
	q.Set("code_challenge_method", "S256")
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (p *OIDCProvider) Exchange(ctx context.Context, code, verifier, nonce string) (OIDCIdentity, error) {
	if code == "" || len(code) > 4096 || verifier == "" || nonce == "" {
		return OIDCIdentity{}, ErrOIDCCredential
	}
	m, err := p.discover(ctx)
	if err != nil {
		return OIDCIdentity{}, err
	}
	form := url.Values{
		"grant_type": {"authorization_code"}, "code": {code},
		"redirect_uri": {p.opts.RedirectURL}, "code_verifier": {verifier},
	}
	useBasic := len(m.Auth) == 0 || slices.Contains(m.Auth, "client_secret_basic")
	if !useBasic {
		if !slices.Contains(m.Auth, "client_secret_post") {
			return OIDCIdentity{}, errOIDCProvider
		}
		form.Set("client_id", p.opts.ClientID)
		form.Set("client_secret", p.opts.ClientSecret)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.Token, strings.NewReader(form.Encode()))
	if err != nil {
		return OIDCIdentity{}, errOIDCProvider
	}
	if useBasic {
		req.SetBasicAuth(url.QueryEscape(p.opts.ClientID), url.QueryEscape(p.opts.ClientSecret))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	var response struct {
		IDToken string `json:"id_token"`
	}
	if err := p.receiveJSON(req, &response); err != nil {
		return OIDCIdentity{}, err
	}
	return p.verify(ctx, m.JWKS, response.IDToken, nonce)
}

func (p *OIDCProvider) jwks(ctx context.Context, target string, force bool) (*jose.JSONWebKeySet, error) {
	p.mu.Lock()
	cached := p.keys
	fresh := p.keysURL == target && time.Since(p.keysAt) < 5*time.Minute
	recent := p.keysURL == target && time.Since(p.keysForceAt) < 5*time.Second
	p.mu.Unlock()
	if fresh && (!force || recent) {
		return cached, nil
	}
	loaded, err := oidcLoad(ctx, &p.loads, "keys:"+target, func() (any, error) {
		p.mu.Lock()
		if p.keysURL == target && ((!force && time.Since(p.keysTryAt) < 5*time.Second) ||
			(force && time.Since(p.keysForceAt) < 5*time.Second)) {
			keys := p.keys
			fresh := time.Since(p.keysAt) < 5*time.Minute
			p.mu.Unlock()
			if keys != nil && fresh {
				return keys, nil
			}
			return nil, errOIDCProvider
		}
		if p.keysURL != target {
			p.keysURL, p.keys, p.keysAt, p.keysForceAt = target, nil, time.Time{}, time.Time{}
		}
		p.keysTryAt = time.Now()
		if force {
			p.keysForceAt = p.keysTryAt
		}
		p.mu.Unlock()
		var keys jose.JSONWebKeySet
		if err := p.getJSON(ctx, target, &keys); err != nil {
			return nil, err
		}
		if len(keys.Keys) == 0 || len(keys.Keys) > 64 {
			return nil, errOIDCProvider
		}
		p.mu.Lock()
		if p.keysURL == target {
			p.keys, p.keysAt = &keys, time.Now()
		}
		p.mu.Unlock()
		return &keys, nil
	})
	if err != nil {
		return nil, err
	}
	return loaded.(*jose.JSONWebKeySet), nil
}

func (p *OIDCProvider) verify(ctx context.Context, target, raw, nonce string) (OIDCIdentity, error) {
	if len(raw) > 32<<10 || strings.Count(raw, ".") != 2 || strings.ContainsAny(raw, "{}[] \t\n\r") {
		return OIDCIdentity{}, ErrOIDCCredential
	}
	signed, err := jose.ParseSigned(raw)
	if err != nil || len(signed.Signatures) != 1 {
		return OIDCIdentity{}, ErrOIDCCredential
	}
	header := signed.Signatures[0].Protected
	switch jose.SignatureAlgorithm(header.Algorithm) {
	case jose.RS256, jose.ES256, jose.EdDSA:
	default:
		return OIDCIdentity{}, ErrOIDCCredential
	}
	if header.JSONWebKey != nil {
		return OIDCIdentity{}, ErrOIDCCredential
	}
	var claims struct {
		jwt.Claims
		Nonce         string `json:"nonce"`
		Party         string `json:"azp"`
		Email         string `json:"email"`
		EmailVerified bool   `json:"email_verified"`
	}
	keys, err := p.jwks(ctx, target, false)
	if err != nil {
		return OIDCIdentity{}, err
	}
	payload := oidcVerifySignature(keys, header, signed)
	if payload == nil {
		keys, err = p.jwks(ctx, target, true)
		if err != nil {
			return OIDCIdentity{}, err
		}
		payload = oidcVerifySignature(keys, header, signed)
	}
	if payload == nil || json.Unmarshal(payload, &claims) != nil {
		return OIDCIdentity{}, ErrOIDCCredential
	}
	now := time.Now()
	if claims.Issuer != p.opts.Issuer || !slices.Contains(claims.Audience, p.opts.ClientID) ||
		(claims.Party != "" || len(claims.Audience) > 1) && claims.Party != p.opts.ClientID ||
		claims.Expiry == nil || !claims.Expiry.Time().After(now) ||
		claims.IssuedAt == nil || claims.IssuedAt.Time().After(now.Add(time.Minute)) ||
		claims.NotBefore != nil && claims.NotBefore.Time().After(now) ||
		claims.Subject == "" || len(claims.Subject) > 255 || strings.ContainsRune(claims.Subject, 0) ||
		subtle.ConstantTimeCompare([]byte(claims.Nonce), []byte(nonce)) != 1 {
		return OIDCIdentity{}, ErrOIDCCredential
	}
	identity := OIDCIdentity{Issuer: claims.Issuer, Subject: claims.Subject}
	if claims.EmailVerified && len(claims.Email) <= 320 && !strings.ContainsRune(claims.Email, 0) {
		identity.Email = claims.Email
	}
	return identity, nil
}

func oidcVerifySignature(keys *jose.JSONWebKeySet, header jose.Header, signed *jose.JSONWebSignature) []byte {
	for _, key := range keys.Keys {
		if header.KeyID != "" && key.KeyID != header.KeyID || key.Use != "" && key.Use != "sig" ||
			key.Algorithm != "" && key.Algorithm != header.Algorithm || !key.IsPublic() {
			continue
		}
		if rsaKey, ok := key.Key.(*rsa.PublicKey); ok && (rsaKey.N == nil || rsaKey.N.BitLen() < 2048) {
			continue
		}
		if payload, err := signed.Verify(key.Key); err == nil {
			return payload
		}
	}
	return nil
}
