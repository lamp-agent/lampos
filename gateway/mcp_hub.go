package gateway

import (
	"context"
	"errors"
	"io"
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
	Endpoint string   `json:"endpoint,omitempty"`
	AgentIDs []string `json:"agent_ids,omitempty"`
}

func (s *service) mountMCPHub(mux *http.ServeMux) {
	if s.roles.Gateway {
		const path = agentAPIPrefix + "/mcp/catalog"
		mux.HandleFunc("GET "+path, s.authenticated(s.mcpHubHTTP))
		mux.HandleFunc("POST "+path+"/{server_id}/install", s.authenticated(s.mcpHubHTTP))
	}
}

func (s *service) mcpHubHTTP(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	w.Header().Set("Cache-Control", "private, no-store")
	if r.URL.RawQuery != "" {
		fail(w, api.ErrInvalid)
		return
	}
	q := pluginRequest{Owner: owner, Action: "mcp.list"}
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
	servers := slices.Clone(mcpHubCatalog)
	for i := range servers {
		servers[i].Installed = slices.Contains(out.MCPServers, servers[i].ID)
		if q.PackageID == servers[i].ID {
			writeJSON(w, http.StatusOK, servers[i])
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"servers": servers})
}

// Registers owner preferences only. Actual outbound connections still require
// a deployment-approved transport and grants from the current Agent.
func (s *service) localMCPHub(ctx context.Context, q pluginRequest) (pluginReply, error) {
	var out pluginReply
	if err := q.Owner.Validate(); err != nil {
		return out, err
	}
	if strings.HasPrefix(q.Owner.TenantID, "app.") {
		return out, api.ErrForbidden
	}
	role := "viewer"
	if q.Action == "mcp.install" {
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
	if q.Action == "mcp.install" {
		index := slices.IndexFunc(mcpHubCatalog, func(e mcpHubEntry) bool { return e.ID == q.PackageID })
		if index < 0 {
			return out, store.ErrNotFound
		}
		if err := s.validateMCPInstall(ctx, q.Owner, mcpHubCatalog[index], q.MCPInstall); err != nil {
			return out, err
		}
		if s.db != nil && !bound {
			if _, _, err := s.repo.EnsureDot(ctx, q.Owner); err != nil {
				return out, err
			}
		}
		err := hub.RegisterMCP(ctx, q.Owner, extstore.MCPRegistration{ServerID: q.PackageID, Endpoint: q.MCPInstall.Endpoint, AgentIDs: q.MCPInstall.AgentIDs})
		out.MCPServers = []string{q.PackageID}
		return out, err
	}
	records, err := hub.ListMCP(ctx, q.Owner)
	if err != nil {
		return out, err
	}
	installed := make(map[string]bool)
	for _, record := range records {
		installed[record.ServerID] = true
	}
	for _, server := range s.config.MCP {
		if slices.ContainsFunc(server.Grants, func(g MCPGrant) bool {
			return g.TenantID == q.Owner.TenantID && g.UserID == q.Owner.UserID && len(g.Tools) > 0
		}) {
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
	for _, e := range mcpHubCatalog {
		if installed[e.ID] {
			out.MCPServers = append(out.MCPServers, e.ID)
		}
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
