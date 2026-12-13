package gateway

import (
	"context"
	"regexp"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/pkg/identity"
)

var personalServerName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,19}$`)

func activationTransport(cfg MCPConfig) bool {
	for _, entry := range mcpHubCatalog {
		if entry.ID == cfg.Name {
			return entry.Transport == cfg.Transport
		}
	}
	return cfg.OAuth != nil && cfg.RequireInstall && cfg.Transport == "streamable_http" && personalServerName.MatchString(cfg.Name)
}

// Keep the immutable connection ID in the execution fence. A normal refresh
// retains it, while reauthorization (including a change of account) rotates it.
func (s *service) mcpBinding(ctx context.Context, owner api.Scope, name, generation string, rows *[]connectorMetadata) (string, error) {
	if s.connectorVault == nil {
		return generation, nil
	}
	p := s.connectorVault.providers[mcpProviderID(name)]
	if p.mcp == nil {
		return generation, nil
	}
	if *rows == nil {
		var err error
		*rows, err = s.connectorVault.storage.list(ctx, owner)
		if err != nil {
			return "", err
		}
	}
	for _, row := range *rows {
		if p.matchesMCP(row) {
			return generation + "/" + row.ID, nil
		}
	}
	return "", nil
}

func (p connectorProvider) matchesMCP(row connectorMetadata) bool {
	return p.mcp != nil && p.binding != "" && row.Provider == p.Provider && row.Status == "ACTIVE" &&
		row.mcpBinding == p.binding && slices.Equal(row.Scopes, p.Scopes)
}

func (s *service) captureMCPBindings(cfg *engine.Config) {
	if s.extensions == nil || !slices.ContainsFunc(s.config.MCP, func(entry MCPConfig) bool { return entry.RequireInstall }) {
		return
	}
	previous := cfg.CaptureConnectorBindings
	cfg.CaptureConnectorBindings = func(ctx context.Context, owner api.Scope, names []string) (map[string]string, error) {
		var bindings map[string]string
		var err error
		if previous != nil {
			bindings, err = previous(ctx, owner, names)
			if err != nil {
				return nil, err
			}
		}
		if !slices.ContainsFunc(names, func(name string) bool { return strings.HasPrefix(name, "mcp_") }) {
			return bindings, nil
		}
		records, err := s.extensions.ListMCP(ctx, owner)
		if err != nil {
			return nil, err
		}
		var rows []connectorMetadata
		for _, record := range records {
			if record.Generation != "" && slices.ContainsFunc(names, func(name string) bool { return strings.HasPrefix(name, "mcp_"+record.ServerID+"__") }) {
				value, err := s.mcpBinding(ctx, owner, record.ServerID, record.Generation, &rows)
				if err != nil {
					return nil, err
				}
				if value == "" {
					continue
				}
				if bindings == nil {
					bindings = make(map[string]string)
				}
				bindings["mcp:"+record.ServerID] = value
			}
		}
		return bindings, nil
	}
}

func (s *service) mcpMount(entry MCPConfig) func(context.Context, api.Scope, tools.MCPCaller, string) (string, error) {
	return func(ctx context.Context, owner api.Scope, caller tools.MCPCaller, alias string) (string, error) {
		// Only a leased, interactive root may use a personal installation.
		// Neither a scheduled event nor an extension can manufacture this actor.
		generation := tools.MCPBinding(ctx, entry.Name)
		if generation == "" {
			return "", nil
		}
		var required []string
		if alias != "" {
			required = []string{"tool:" + alias}
		}
		bound, actor, err := identity.BoundPersonalRun(ctx, required...)
		if err != nil || bound != owner || actor.SessionID != caller.SessionID || actor.AgentID != caller.AgentID ||
			actor.AgentVersion != caller.Version || harness.UntrustedInterop(ctx) || s.runs == nil || s.agents == nil {
			return "", nil
		}
		run, err := s.runs.GetRun(ctx, owner, actor.RunID)
		if err != nil {
			return "", err
		}
		if run.Origin != store.OriginUserTurn || run.LeaseEpoch != actor.LeaseEpoch {
			return "", nil
		}
		if err := s.guardOrgRole(ctx, owner, "member"); err != nil {
			return "", err
		}
		snap, err := registry.ResolveSession(ctx, s.agents, owner, actor.AgentID, actor.SessionID, actor.AgentVersion)
		if err != nil {
			return "", err
		}
		if snap.Definition.Status != registry.Active || snap.Definition.LatestVersion != caller.Authority ||
			!slices.Contains(snap.Version.ToolPolicy.AllowedMCPServers, entry.Name) {
			return "", nil
		}
		records, err := s.extensions.ListMCP(ctx, owner)
		if err != nil {
			return "", err
		}
		for _, record := range records {
			if record.Generation != "" && record.ServerID == entry.Name && record.Endpoint == entry.URL && slices.Contains(record.AgentIDs, caller.AgentID) {
				var rows []connectorMetadata
				current, err := s.mcpBinding(ctx, owner, entry.Name, record.Generation, &rows)
				if err != nil || current != generation {
					return "", err
				}
				return current, nil
			}
		}
		return "", nil
	}
}
