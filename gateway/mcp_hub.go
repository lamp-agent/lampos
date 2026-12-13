package gateway

import (
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	extstore "github.com/lamp-agent/lampos/pkg/plugin/extension/store"
)

type mcpHubEntry struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	Category     string   `json:"category"`
	Transport    string   `json:"transport"`
	Description  string   `json:"description"`
	RequiredEnv  []string `json:"required_env"`
	Scopes       []string `json:"scopes"`
	EndpointHint string   `json:"endpoint_hint"`
	Installed    bool     `json:"installed"`
	mcpAccess
}

// A saved preference, extension package and active deployment are independent.
// No catalog response claims network availability without an actual call.
type mcpAccess struct {
	Registered      bool     `json:"registered"`
	CanActivate     bool     `json:"can_activate"`
	Status          string   `json:"status"`
	AgentIDs        []string `json:"agent_ids,omitempty"`
	OAuthProvider   string   `json:"oauth_provider,omitempty"`
	OAuthConnection string   `json:"oauth_connection_id,omitempty"`
	OAuthScopes     []string `json:"oauth_scopes,omitempty"`
}

// Only these public hints are serialized. Configured endpoints and credentials
// can differ by owner and are never copied to the catalog response.
var mcpHubCatalog = []mcpHubEntry{
	{ID: "github", Name: "GitHub", Category: "Development", Transport: "streamable_http", Description: "Work with repositories, issues, and pull requests.", RequiredEnv: []string{"GITHUB_PERSONAL_ACCESS_TOKEN"}, Scopes: []string{"repositories", "issues", "pull requests"}, EndpointHint: "https://api.githubcopilot.com/mcp/"},
	{ID: "postgres", Name: "PostgreSQL", Category: "Data", Transport: "stdio", Description: "Inspect schemas and query a PostgreSQL database.", RequiredEnv: []string{"DATABASE_URL"}, Scopes: []string{"schema", "queries"}, EndpointHint: "PostgreSQL stdio worker"},
	{ID: "notion", Name: "Notion", Category: "Productivity", Transport: "streamable_http", Description: "Find pages and work with shared Notion content.", RequiredEnv: []string{}, Scopes: []string{"pages", "blocks"}, EndpointHint: "https://mcp.notion.com/mcp"},
	{ID: "linear", Name: "Linear", Category: "Productivity", Transport: "streamable_http", Description: "Find and update issues across Linear teams.", RequiredEnv: []string{}, Scopes: []string{"issues", "projects"}, EndpointHint: "https://mcp.linear.app/mcp"},
	{ID: "slack", Name: "Slack", Category: "Communication", Transport: "stdio", Description: "Access permitted Slack channels and conversations.", RequiredEnv: []string{"SLACK_BOT_TOKEN", "SLACK_TEAM_ID"}, Scopes: []string{"channels", "messages"}, EndpointHint: "Slack stdio worker"},
	{ID: "filesystem", Name: "Filesystem", Category: "Data", Transport: "stdio", Description: "Work with files in directories shared by the worker.", RequiredEnv: []string{}, Scopes: []string{"shared directories"}, EndpointHint: "Filesystem stdio worker"},
	{ID: "playwright", Name: "Playwright", Category: "Development", Transport: "stdio", Description: "Navigate and interact with browser pages.", RequiredEnv: []string{}, Scopes: []string{"browser"}, EndpointHint: "Playwright stdio worker"},
	{ID: "fetch", Name: "Fetch", Category: "Web", Transport: "stdio", Description: "Retrieve content from permitted web destinations.", RequiredEnv: []string{}, Scopes: []string{"web content"}, EndpointHint: "Fetch stdio worker"},
	{ID: "sentry", Name: "Sentry", Category: "Development", Transport: "streamable_http", Description: "Explore application errors and diagnostic events.", RequiredEnv: []string{}, Scopes: []string{"issues", "events"}, EndpointHint: "https://mcp.sentry.dev/mcp"},
	{ID: "brave-search", Name: "Brave Search", Category: "Web", Transport: "stdio", Description: "Search the web with Brave Search.", RequiredEnv: []string{"BRAVE_API_KEY"}, Scopes: []string{"search"}, EndpointHint: "Brave Search stdio worker"},
}

type mcpInstallOptions struct {
	Activate bool     `json:"activate,omitempty"`
	Endpoint string   `json:"endpoint,omitempty"`
	AgentIDs []string `json:"agent_ids,omitempty"`
}

// Runtime determines which private deployments this owner can see. The
// gateway projects only their safe IDs, including across the split RPC.
func mcpCatalogFor(names []string) []mcpHubEntry {
	catalog := slices.Clone(mcpHubCatalog)
	slices.Sort(names)
	for _, id := range slices.Compact(names) {
		if !personalServerName.MatchString(id) || slices.ContainsFunc(mcpHubCatalog, func(e mcpHubEntry) bool { return id == e.ID }) {
			continue
		}
		catalog = append(catalog, mcpHubEntry{
			ID: id, Name: id, Transport: "streamable_http", Category: "Workspace",
			Description: "An MCP service approved for this workspace.", EndpointHint: "Deployment-managed HTTPS service",
			RequiredEnv: []string{}, Scopes: []string{"Workspace tools"},
		})
	}
	return catalog
}

func (s *service) mountMCPHub(mux *http.ServeMux) {
	if s.roles.Gateway {
		const path = agentAPIPrefix + "/mcp/catalog"
		mux.HandleFunc("GET "+path, s.authenticated(s.mcpHubHTTP))
		mux.HandleFunc("POST "+path+"/{server_id}/install", s.authenticated(s.mcpHubHTTP))
		mux.HandleFunc("DELETE "+path+"/{server_id}/install", s.authenticated(s.mcpHubHTTP))
	}
}

func (s *service) mcpHubHTTP(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	w.Header().Set("Cache-Control", "private, no-store")
	if r.URL.RawQuery != "" {
		fail(w, api.ErrInvalid)
		return
	}
	q := pluginRequest{Owner: owner, Action: "mcp.list"}
	if r.Method == http.MethodDelete {
		q.Action, q.PackageID = "mcp.remove", r.PathValue("server_id")
	}
	if r.Method == http.MethodPost {
		q.Action, q.PackageID = "mcp.install", r.PathValue("server_id")
		var options *mcpInstallOptions
		err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 8<<10), &options)
		if err == nil && options == nil || err != nil && !errors.Is(err, io.EOF) {
			fail(w, api.ErrInvalid)
			return
		}
		if options != nil {
			q.MCPInstall = *options
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()
	if limit := authorizationDeadline(ctx); !limit.IsZero() {
		var stop context.CancelFunc
		ctx, stop = context.WithDeadline(ctx, limit)
		defer stop()
	}
	out, err := s.callPlugins(ctx, q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	if q.Action == "mcp.remove" {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	servers := mcpCatalogFor(slices.Collect(maps.Keys(out.MCPAccess)))
	for i := range servers {
		servers[i].Installed = slices.Contains(out.MCPServers, servers[i].ID)
		servers[i].mcpAccess = out.MCPAccess[servers[i].ID]
		if servers[i].OAuthProvider != "" {
			servers[i].RequiredEnv = []string{}
		}
		if q.PackageID == servers[i].ID {
			writeJSON(w, http.StatusOK, servers[i])
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"servers": servers})
}

// A registration can only narrow a pre-approved deployment. User-supplied
// endpoints are never used for dialing or credential resolution.
func (s *service) localMCPHub(ctx context.Context, q pluginRequest) (pluginReply, error) {
	var out pluginReply
	if err := q.Owner.Validate(); err != nil {
		return out, err
	}
	if strings.HasPrefix(q.Owner.TenantID, "app.") {
		return out, api.ErrForbidden
	}
	role := "viewer"
	if q.Action == "mcp.install" || q.Action == "mcp.remove" {
		role = "member"
	}
	bound, err := s.checkOrgRole(ctx, q.Owner, role)
	if err != nil {
		return out, err
	}
	extensions := s.extensions
	if extensions == nil && s.db != nil {
		// A standalone Gateway can own a database without composing a harness.
		extensions = extstore.NewPostgres(s.db)
	}
	var hub extstore.MCPHub = extensions
	if hub == nil {
		if s.config.Storage.Driver == "postgres" {
			return out, errWorkbenchUnavailable
		}
		hub = &s.standaloneMCP
	}
	configured := map[string]MCPConfig{}
	var private []string
	for _, server := range s.config.MCP {
		if slices.ContainsFunc(server.Grants, func(g MCPGrant) bool {
			return g.TenantID == q.Owner.TenantID && g.UserID == q.Owner.UserID && len(g.Tools) > 0
		}) {
			configured[server.Name] = server
			if server.OAuth != nil && activationTransport(server) {
				private = append(private, server.Name)
			}
		}
	}
	catalog := mcpCatalogFor(private)
	if q.Action == "mcp.install" || q.Action == "mcp.remove" {
		index := slices.IndexFunc(catalog, func(e mcpHubEntry) bool { return e.ID == q.PackageID })
		if index < 0 {
			// Removing a deployment cannot strand the owner's saved registration.
			if q.Action != "mcp.remove" || !personalServerName.MatchString(q.PackageID) {
				return out, store.ErrNotFound
			}
		}
		if q.Action == "mcp.remove" {
			if err := hub.RemoveMCP(ctx, q.Owner, q.PackageID); err != nil {
				return out, err
			}
			if s.outboundMCP != nil {
				s.outboundMCP.remote.Revoke(q.Owner, q.PackageID)
			}
			return out, nil
		}
		if err := s.validateMCPInstall(ctx, q.Owner, catalog[index], q.MCPInstall); err != nil {
			return out, err
		}
		record := extstore.MCPRegistration{ServerID: q.PackageID, Endpoint: q.MCPInstall.Endpoint, AgentIDs: q.MCPInstall.AgentIDs}
		if q.MCPInstall.Activate {
			entry, allowed := configured[q.PackageID]
			if !allowed || !entry.RequireInstall || s.outboundMCP == nil || !activationTransport(entry) ||
				record.Endpoint != "" && record.Endpoint != entry.URL {
				return out, api.ErrForbidden
			}
			if len(record.AgentIDs) == 0 {
				record.AgentIDs = []string{api.DefaultAgentID}
			}
			slices.Sort(record.AgentIDs)
			record.Endpoint = entry.URL
			record.Generation = newUUID()
		}
		if s.db != nil && !bound {
			if _, _, err := s.repo.EnsureDot(ctx, q.Owner); err != nil {
				return out, err
			}
		}
		if err := hub.RegisterMCP(ctx, q.Owner, record); err != nil {
			return out, err
		}
	}
	records, err := hub.ListMCP(ctx, q.Owner)
	if err != nil {
		return out, err
	}
	installed := make(map[string]bool)
	saved := map[string]extstore.MCPRegistration{}
	for _, record := range records {
		saved[record.ServerID] = record
		installed[record.ServerID] = true
		private = append(private, record.ServerID)
	}
	catalog = mcpCatalogFor(private)
	for _, server := range configured {
		if !server.RequireInstall {
			installed[server.Name] = true
		}
	}
	if s.agents != nil && extensions != nil {
		defs, err := s.agents.List(ctx, q.Owner)
		if err != nil {
			return out, err
		}
		var agents, packageIDs []string
		for _, d := range defs {
			if d.OwnerUserID == q.Owner.UserID && (d.Visibility == registry.Private || d.Visibility == registry.Public) {
				agents = append(agents, d.ID)
			}
		}
		for _, entry := range mcpHubCatalog {
			packageIDs = append(packageIDs, entry.ID, "mcp."+entry.ID, "mcp-"+entry.ID)
		}
		packages, err := extensions.FindAgentPackages(ctx, q.Owner.TenantID, agents, packageIDs)
		if err != nil {
			return out, err
		}
		for _, id := range packages {
			installed[strings.TrimPrefix(strings.TrimPrefix(id, "mcp."), "mcp-")] = true
		}
	}
	out.MCPAccess = make(map[string]mcpAccess)
	var accounts []connectorMetadata
	for _, e := range catalog {
		if installed[e.ID] {
			out.MCPServers = append(out.MCPServers, e.ID)
		}
		cfg, managed := configured[e.ID]
		record, registered := saved[e.ID]
		state := mcpAccess{Registered: registered, AgentIDs: record.AgentIDs, Status: "available",
			CanActivate: cfg.RequireInstall && s.outboundMCP != nil && activationTransport(cfg)}
		switch {
		case managed && !cfg.RequireInstall:
			state.Status = "managed"
		case state.CanActivate && record.Generation != "" && record.Endpoint == cfg.URL:
			state.Status = "needs_agent"
			for _, id := range record.AgentIDs {
				if s.agents == nil {
					break
				}
				snap, err := s.agents.Resolve(ctx, q.Owner, id, 0)
				if err == nil && snap.Definition.Status == registry.Active && slices.Contains(snap.Version.ToolPolicy.AllowedMCPServers, e.ID) {
					state.Status = "policy_ready"
					break
				}
			}
		case registered:
			state.Status = "registered"
		case installed[e.ID]:
			state.Status = "extension_only"
		}
		if cfg.OAuth != nil && state.CanActivate && s.connectorVault != nil && s.connectorVault.storage != nil {
			if accounts == nil {
				accounts, err = s.connectorVault.storage.list(ctx, q.Owner)
				if err != nil {
					return out, err
				}
			}
			p := s.connectorVault.providers[mcpProviderID(cfg.Name)]
			state.OAuthProvider, state.OAuthScopes = p.Provider, p.Scopes
			current := false
			for _, row := range accounts {
				if row.Provider == p.Provider && row.Status == "ACTIVE" {
					state.OAuthConnection = row.ID
					current = p.matchesMCP(row)
				}
			}
			if !current {
				state.Status = "needs_oauth"
			}
		}
		out.MCPAccess[e.ID] = state
	}
	return out, nil
}

func (s *service) validateMCPInstall(ctx context.Context, owner api.Scope, entry mcpHubEntry, options mcpInstallOptions) error {
	if ep := options.Endpoint; ep != "" {
		u, err := url.Parse(ep)
		if err != nil || len(ep) > 2048 || u.Hostname() == "" || u.User != nil || strings.ContainsAny(ep, "?#\\") ||
			strings.Contains(u.Path, "\\") || strings.IndexFunc(u.Path, unicode.IsControl) >= 0 {
			return api.ErrInvalid
		}
		switch entry.Transport {
		case "stdio":
			if u.Scheme != "ws" && u.Scheme != "wss" {
				return api.ErrInvalid
			}
		case "streamable_http":
			if u.Scheme != "http" && u.Scheme != "https" {
				return api.ErrInvalid
			}
		}
	}
	if len(options.AgentIDs) > 32 {
		return api.ErrInvalid
	}
	seen := make(map[string]bool, len(options.AgentIDs))
	for _, id := range options.AgentIDs {
		if !api.ValidAgentID(id) || seen[id] {
			return api.ErrInvalid
		}
		seen[id] = true
		if api.IsSystemAgentID(id) {
			return api.ErrForbidden
		}
		if id == api.DefaultAgentID {
			continue
		}
		if s.agents == nil {
			return api.ErrForbidden
		}
		snap, err := s.agents.Get(ctx, owner, id, 0)
		if err != nil {
			return interopAccessError(err)
		}
		if snap.Definition.OwnerUserID != owner.UserID || snap.Definition.Visibility != registry.Private && snap.Definition.Visibility != registry.Public {
			return api.ErrForbidden
		}
	}
	return nil
}
