package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/authn"
)

type ConnectorOAuthConfig struct {
	Provider        string   `yaml:"provider"`
	ClientID        string   `yaml:"client_id"`
	ClientSecretEnv string   `yaml:"client_secret_env"`
	RedirectURL     string   `yaml:"redirect_url"`
	AuthorizeURL    string   `yaml:"authorize_url"`
	TokenURL        string   `yaml:"token_url"`
	BaseURL         string   `yaml:"base_url"`
	Scopes          []string `yaml:"scopes"`
}

const Path = "/v1/connectors"

var errConnectorToken = errors.New("connector token exchange failed")

type connectorProvider struct {
	ConnectorOAuthConfig
	secret   string
	insecure bool
	mcp      *MCPConfig
	binding  string
}

func connectorProviders(config []ConnectorOAuthConfig, roles Roles, getenv func(string) string) (map[string]connectorProvider, error) {
	out := make(map[string]connectorProvider, len(config))
	for _, row := range config {
		if !api.ValidConnectorProvider(row.Provider) || out[row.Provider].Provider != "" ||
			!authn.ValidLoginID(row.ClientID, 512) ||
			(row.Provider != "slack" || row.ClientSecretEnv != "") && !api.ValidRemoteSecretRef(row.ClientSecretEnv) {
			return nil, errors.New("invalid connector OAuth configuration")
		}
		var authorize, token string
		switch row.Provider {
		case "github":
			authorize, token = "https://github.com/login/oauth/authorize", "https://github.com/login/oauth/access_token"
		case "google":
			authorize, token = "https://accounts.google.com/o/oauth2/v2/auth", "https://oauth2.googleapis.com/token"
		case "slack":
			authorize, token = "https://slack.com/oauth/v2/authorize", "https://slack.com/api/oauth.v2.access"
		case "linear":
			authorize, token = "https://linear.app/oauth/authorize", "https://api.linear.app/oauth/token"
		case "notion":
			// Notion's native exchange does not document PKCE. Require a
			// configured relay that enforces the verifier before issuing a token.
			if row.AuthorizeURL == "" || row.TokenURL == "" {
				return nil, errors.New("notion connector requires PKCE relay endpoints")
			}
		}
		if row.AuthorizeURL == "" {
			row.AuthorizeURL = authorize
		}
		if row.TokenURL == "" {
			row.TokenURL = token
		}
		if row.BaseURL == "" {
			row.BaseURL = connectorBaseURLs[row.Provider]
		}
		if row.BaseURL != "" && connectorURL(row.BaseURL) == nil {
			return nil, errors.New("invalid connector API base URL")
		}
		a, t, cb := connectorURL(row.AuthorizeURL), connectorURL(row.TokenURL), connectorURL(row.RedirectURL)
		if a == nil || t == nil || cb == nil || cb.EscapedPath() != Path+"/"+row.Provider+"/callback" ||
			row.Provider == "notion" && (strings.EqualFold(t.Hostname(), "api.notion.com") || strings.EqualFold(a.Hostname(), "api.notion.com")) {
			return nil, errors.New("invalid connector OAuth endpoint")
		}
		scopes, err := api.NormalizeConnectorScopes(row.Scopes)
		if err != nil || len(scopes) == 0 || len(strings.Join(scopes, " ")) > 4096 {
			return nil, errors.New("invalid connector OAuth scopes")
		}
		row.Scopes = scopes
		p := connectorProvider{ConnectorOAuthConfig: row, insecure: cb.Scheme != "https"}
		if roles.Harness && row.Provider != "slack" {
			p.secret = getenv(row.ClientSecretEnv)
			if !authn.ValidLoginID(p.secret, 1024) {
				return nil, errors.New("missing connector OAuth client secret")
			}
		}
		out[row.Provider] = p
	}
	return out, nil
}

func connectorURL(raw string) *url.URL {
	u, err := url.Parse(raw)
	if err != nil || len(raw) > 2048 || u.User != nil || u.Hostname() == "" || u.Fragment != "" ||
		u.RawQuery != "" || u.ForceQuery || u.Opaque != "" ||
		u.Scheme != "https" && (u.Scheme != "http" || !authn.IsLocalHost(u.Hostname())) {
		return nil
	}
	return u
}

func (p connectorProvider) authorizeURL(state, challenge string, scopes []string) string {
	query := url.Values{
		"client_id": {p.ClientID}, "redirect_uri": {p.RedirectURL}, "state": {state},
		"response_type": {"code"}, "code_challenge": {challenge}, "code_challenge_method": {"S256"},
	}
	switch p.Provider {
	case "slack":
		query.Set("scope", "")
		query.Set("user_scope", strings.Join(scopes, ","))
	case "linear":
		query.Set("scope", strings.Join(scopes, ","))
		query.Set("actor", "user")
	default:
		query.Set("scope", strings.Join(scopes, " "))
	}
	if p.Provider == "google" {
		query.Set("access_type", "offline")
		query.Set("prompt", "consent")
	}
	if p.mcp != nil {
		query.Set("resource", p.mcp.URL)
	}
	return p.AuthorizeURL + "?" + query.Encode()
}

type connectorTokens struct {
	Access    string  `json:"access_token"`
	Refresh   string  `json:"refresh_token"`
	Scope     *string `json:"scope"`
	TokenType string  `json:"token_type"`
	ExpiresIn int64   `json:"expires_in"`
}

func validConnectorToken(value string) bool {
	return value != "" && len(value) <= 16384 &&
		strings.IndexFunc(value, func(r rune) bool { return r < 33 || r > 126 }) < 0
}

func (p connectorProvider) exchange(ctx context.Context, client *http.Client, code, verifier, refresh string, scopes []string) (connectorTokens, []string, error) {
	form := map[string]string{"client_id": p.ClientID, "client_secret": p.secret, "grant_type": "authorization_code",
		"code": code, "code_verifier": verifier, "redirect_uri": p.RedirectURL}
	if refresh != "" {
		form = map[string]string{"client_id": p.ClientID, "client_secret": p.secret, "grant_type": "refresh_token", "refresh_token": refresh}
	}
	if p.mcp != nil {
		form["resource"] = p.mcp.URL
	}
	if p.Provider == "slack" || p.mcp != nil && p.secret == "" {
		delete(form, "client_secret")
	}
	contentType := "application/x-www-form-urlencoded"
	var body io.Reader
	if p.Provider == "notion" {
		delete(form, "client_secret")
		delete(form, "client_id")
		data, err := json.Marshal(form)
		if err != nil {
			return connectorTokens{}, nil, errConnectorToken
		}
		body = strings.NewReader(string(data))
		contentType = "application/json"
	} else {
		values := url.Values{}
		for key, val := range form {
			values.Set(key, val)
		}
		body = strings.NewReader(values.Encode())
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.TokenURL, body)
	if err != nil {
		return connectorTokens{}, nil, errConnectorToken
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Accept", "application/json")
	if p.Provider == "notion" {
		req.SetBasicAuth(p.ClientID, p.secret)
	}
	resp, err := client.Do(req)
	if err != nil {
		return connectorTokens{}, nil, errConnectorToken
	}
	defer resp.Body.Close()

	var wire struct {
		connectorTokens
		OK         bool            `json:"ok"`
		Error      string          `json:"error"`
		AuthedUser connectorTokens `json:"authed_user"`
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	if err != nil || len(raw) > 65536 || resp.StatusCode != http.StatusOK || json.Unmarshal(raw, &wire) != nil || wire.Error != "" ||
		p.Provider == "slack" && !wire.OK {
		return connectorTokens{}, nil, errConnectorToken
	}
	tokens := wire.connectorTokens
	if p.Provider == "slack" {
		if refresh == "" {
			tokens = wire.AuthedUser
		}
		if tokens.TokenType != "user" {
			return connectorTokens{}, nil, errConnectorToken
		}
	} else if tokens.TokenType != "" && !strings.EqualFold(tokens.TokenType, "Bearer") {
		return connectorTokens{}, nil, errConnectorToken
	}
	if !validConnectorToken(tokens.Access) || tokens.Refresh != "" && !validConnectorToken(tokens.Refresh) ||
		tokens.ExpiresIn < 0 || tokens.ExpiresIn > int64((366*24*time.Hour)/time.Second) {
		return connectorTokens{}, nil, errConnectorToken
	}
	granted := slices.Clone(scopes)
	if tokens.Scope != nil {
		granted, err = api.NormalizeConnectorScopes(strings.FieldsFunc(*tokens.Scope, func(r rune) bool {
			return r == ' ' || (p.Provider == "github" || p.Provider == "slack" || p.Provider == "linear") && r == ','
		}))
		if err != nil || !scopesContain(scopes, granted) {
			return connectorTokens{}, nil, errConnectorToken
		}
	}
	if p.mcp != nil && (!strings.EqualFold(tokens.TokenType, "Bearer") || !slices.Equal(scopes, granted)) {
		return connectorTokens{}, nil, errConnectorToken
	}
	return tokens, granted, nil
}

func scopesContain(allowed, required []string) bool {
	for _, scope := range required {
		if !slices.Contains(allowed, scope) {
			return false
		}
	}
	return true
}
