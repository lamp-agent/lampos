package gateway

import (
	"net/http"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/identity"
)

// Preserve the deployment configuration API while keeping secrets, OAuth
// grants and provider transports within the connector package.
type ConnectorOAuthConfig = connectors.ConnectorOAuthConfig
type GitHubIssueHookConfig = connectors.GitHubIssueHookConfig
type MCPConfig = connectors.MCPConfig
type MCPGrant = connectors.MCPGrant
type MCPOAuthConfig = connectors.MCPOAuthConfig
type connectorMetadata = connectors.Metadata

func (c Config) connectorConfig() connectors.Config {
	return connectors.Config{
		StorageDriver: c.Storage.Driver, SchedulerURL: c.SchedulerURL, GitHubIssueHooks: c.GitHubIssueHooks,
		Connectors: c.Connectors, ApprovalTools: c.ApprovalTools, MCP: c.MCP, ActivationTransport: activationTransport,
	}
}

func (r Roles) connectorRoles() connectors.Roles {
	return connectors.Roles{Gateway: r.Gateway, Harness: r.Harness}
}

func (c Config) hasConnectorVault() bool      { return c.connectorConfig().HasConnectorVault() }
func (c Config) supportsPulseSnapshots() bool { return c.connectorConfig().SupportsPulseSnapshots() }
func (c Config) supportsPulseSnapshotKind(kind string) bool {
	return c.connectorConfig().SupportsPulseSnapshotKind(kind)
}
func (c Config) validateConnectors(roles Roles, getenv func(string) string) error {
	return c.connectorConfig().Validate(roles.connectorRoles(), getenv)
}

func (s *service) initConnectorVault(getenv func(string) string) error {
	v, err := connectors.NewVault(s.config.connectorConfig(), s.roles.connectorRoles(), s.db, s.cache, connectors.Policy{
		GuardOrgRole: s.guardOrgRole, Mount: s.mcpMount, Runs: s.runs, Agents: s.agents,
	}, getenv)
	if err != nil {
		return err
	}
	s.connectorVault = v
	return nil
}

func (s *service) connectorHTTP() connectors.HTTP {
	h := connectors.HTTP{
		Vault: s.connectorVault, Cache: s.cache, Pulse: s.pulse, Admit: s.admit,
		Authenticated: func(next func(http.ResponseWriter, *http.Request, api.Scope)) http.HandlerFunc {
			return s.authenticated(next)
		},
		AuthorizationDeadline: authorizationDeadline, Fail: fail, WriteJSON: writeJSON, Problem: callProblem,
		RejectBody: rejectJSONBody, PulseError: pulseError, WorkbenchError: workbenchError,
	}
	if s.brain != nil && !s.roles.Harness {
		h.Runtime = s.brain.Client
	}
	return h
}

func (s *service) registerConnectorRoutes(mux *http.ServeMux) {
	if s.roles.Gateway {
		s.connectorHTTP().RegisterRoutes(mux)
	}
}

func (s *service) mountConnectorRPC(mux *http.ServeMux) {
	if s.roles.Harness {
		s.connectorHTTP().MountRPC(mux, func(r *http.Request) bool {
			return s.runtimeAuthority != nil && s.verifyBrainCaller(r, identity.Gateway)
		})
	}
}

func configuredMCP(cfg Config, base harness.ToolRegistry) (harness.ToolRegistry, error) {
	return configureMCP(cfg, base, nil)
}

func configureMCP(cfg Config, base harness.ToolRegistry, host *service) (harness.ToolRegistry, error) {
	var vault *connectors.Vault
	var mount connectors.Mount
	if host != nil {
		vault = host.connectorVault
		if host.extensions != nil {
			mount = host.mcpMount
		}
	}
	return connectors.ConfigureMCP(cfg.connectorConfig(), base, vault, mount)
}
