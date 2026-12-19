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
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/harness/tools/vault"
)

// MCPOAuthConfig pins one resource and issuer per operator-declared MCP
// service. Discovery can confirm these settings, never replace a destination.
type MCPOAuthConfig struct {
	Issuer          string   `yaml:"issuer"`
	AuthorizeURL    string   `yaml:"authorize_url"`
	TokenURL        string   `yaml:"token_url"`
	ClientID        string   `yaml:"client_id"`
	ClientSecretEnv string   `yaml:"client_secret_env"`
	RedirectURL     string   `yaml:"redirect_url"`
	Scopes          []string `yaml:"scopes"`
}

func MCPProviderID(name string) string { return "mcp." + name }

func (c Config) HasConnectorVault() bool {
	return len(c.Connectors) != 0 || slices.ContainsFunc(c.MCP, func(e MCPConfig) bool { return e.OAuth != nil })
}

func pinnedHTTPS(raw string) *url.URL {
	u := connectorURL(raw)
	if u == nil || u.Scheme != "https" || strings.ContainsAny(raw, "#\\") || strings.Contains(u.Path, "\\") {
		return nil
	}
	return u
}

func (c Config) oauthProviders(roles Roles, getenv func(string) string) (map[string]connectorProvider, error) {
	providers, err := connectorProviders(c.Connectors, roles, getenv)
	if err != nil {
		return nil, err
	}
	for _, entry := range c.MCP {
		o := entry.OAuth
		if o == nil {
			continue
		}
		id := MCPProviderID(entry.Name)
		issuer, auth, token, cb := pinnedHTTPS(o.Issuer), pinnedHTTPS(o.AuthorizeURL), pinnedHTTPS(o.TokenURL), pinnedHTTPS(o.RedirectURL)
		scopes, err := api.NormalizeConnectorScopes(o.Scopes)
		if err != nil || len(scopes) == 0 || len(strings.Join(scopes, " ")) > 4096 ||
			!entry.RequireInstall || entry.Transport != "streamable_http" || (c.ActivationTransport == nil || !c.ActivationTransport(entry)) ||
			entry.TokenEnv != "" || slices.ContainsFunc(entry.Grants, func(g MCPGrant) bool { return g.TokenEnv != "" }) ||
			providers[id].Provider != "" || pinnedHTTPS(entry.URL) == nil || issuer == nil || auth == nil || token == nil || cb == nil ||
			auth.Host != issuer.Host || token.Host != issuer.Host || cb.EscapedPath() != Path+"/"+id+"/callback" ||
			!authn.ValidLoginID(o.ClientID, 512) || o.ClientSecretEnv != "" && !api.ValidRemoteSecretRef(o.ClientSecretEnv) {
			return nil, errors.New("invalid MCP OAuth configuration")
		}
		if strings.Contains(o.ClientID, "://") {
			doc := pinnedHTTPS(o.ClientID)
			if doc == nil || doc.Host != cb.Host || len(doc.Path) <= 1 || o.ClientSecretEnv != "" {
				return nil, errors.New("invalid MCP client metadata document")
			}
		}
		row := ConnectorOAuthConfig{Provider: id, ClientID: o.ClientID, ClientSecretEnv: o.ClientSecretEnv,
			RedirectURL: o.RedirectURL, AuthorizeURL: o.AuthorizeURL, TokenURL: o.TokenURL, BaseURL: entry.URL, Scopes: scopes}
		data, _ := json.Marshal([]any{"mcp-oauth:v1", o.Issuer, row})
		p := connectorProvider{ConnectorOAuthConfig: row, mcp: &entry, binding: sha256Hex(data)}
		if roles.Harness && o.ClientSecretEnv != "" {
			p.secret = getenv(o.ClientSecretEnv)
			if !authn.ValidLoginID(p.secret, 1024) {
				return nil, errors.New("missing MCP OAuth client secret")
			}
		}
		providers[id] = p
	}
	return providers, nil
}

func (p connectorProvider) permits(owner api.Scope) bool {
	return p.mcp == nil || slices.ContainsFunc(p.mcp.Grants, func(g MCPGrant) bool {
		return g.TenantID == owner.TenantID && g.UserID == owner.UserID && len(g.Tools) != 0
	})
}

// Validate RFC 9728 and RFC 8414 / OIDC metadata before generating state.
// There are no ambient credentials, redirects or metadata-supplied URLs.
func (p connectorProvider) checkMetadata(ctx context.Context, client *http.Client) (requireIssuer bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	read := func(targets []string, value any) bool {
		for _, target := range targets {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
			if err != nil {
				return false
			}
			req.Header.Set("Accept", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				return false
			}
			raw, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
			resp.Body.Close()
			if resp.StatusCode == http.StatusNotFound {
				continue
			}
			return err == nil && resp.StatusCode == http.StatusOK && len(raw) <= 65536 && json.Unmarshal(raw, value) == nil
		}
		return false
	}
	resource := pinnedHTTPS(p.mcp.URL)
	path := "https://" + resource.Host + "/.well-known/oauth-protected-resource"
	var prm struct {
		Resource string   `json:"resource"`
		Servers  []string `json:"authorization_servers"`
	}
	if !read(slices.Compact([]string{path + resource.EscapedPath(), path}), &prm) ||
		prm.Resource != p.mcp.URL || !slices.Contains(prm.Servers, p.mcp.OAuth.Issuer) {
		return false, errConnectorToken
	}
	issuer := pinnedHTTPS(p.mcp.OAuth.Issuer)
	root := "https://" + issuer.Host
	suffix := strings.TrimSuffix(issuer.EscapedPath(), "/")
	var as struct {
		Issuer         string   `json:"issuer"`
		Authorize      string   `json:"authorization_endpoint"`
		Token          string   `json:"token_endpoint"`
		Challenges     []string `json:"code_challenge_methods_supported"`
		CIMD           bool     `json:"client_id_metadata_document_supported"`
		IssuerResponse bool     `json:"authorization_response_iss_parameter_supported"`
	}
	if !read(slices.Compact([]string{root + "/.well-known/oauth-authorization-server" + suffix,
		root + "/.well-known/openid-configuration" + suffix, root + suffix + "/.well-known/openid-configuration"}), &as) ||
		as.Issuer != p.mcp.OAuth.Issuer || as.Authorize != p.AuthorizeURL || as.Token != p.TokenURL ||
		!slices.Contains(as.Challenges, "S256") || strings.Contains(p.ClientID, "://") && !as.CIMD {
		return false, errConnectorToken
	}
	return as.IssuerResponse, nil
}

func (s *Vault) mcpTokenLease(entry MCPConfig, owner api.Scope) func(context.Context, func(context.Context, []byte) error) error {
	p := s.providers[MCPProviderID(entry.Name)]
	return func(ctx context.Context, use func(context.Context, []byte) error) error {
		caller := tools.CurrentMCPCaller(ctx)
		_, connection, ok := strings.Cut(tools.MCPBinding(ctx, entry.Name), "/")
		if !ok || !ValidID(connection) || p.binding == "" || p.BaseURL != entry.URL {
			return api.ErrForbidden
		}
		return s.leases.WithToken(ctx, vault.Request{Owner: owner, SessionID: caller.SessionID, AgentID: caller.AgentID,
			AgentVersion: caller.Version, ConnectionID: connection, Provider: p.Provider, Scopes: p.Scopes}, use)
	}
}

func (v *Vault) MCPProvider(name string) (ConnectorOAuthConfig, bool) {
	p := v.providers[MCPProviderID(name)]
	return p.ConnectorOAuthConfig, p.mcp != nil
}

func (v *Vault) MatchesMCP(name string, row Metadata) bool {
	p := v.providers[MCPProviderID(name)]
	return p.mcp != nil && p.binding != "" && row.Provider == p.Provider && row.Status == "ACTIVE" &&
		row.mcpBinding == p.binding && slices.Equal(row.Scopes, p.Scopes)
}
