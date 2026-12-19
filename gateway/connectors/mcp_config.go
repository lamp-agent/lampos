package connectors

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/mcp"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

type MCPConfig struct {
	Name            string                         `yaml:"name"`
	Protocol        string                         `yaml:"protocol_version"`
	RequireInstall  bool                           `yaml:"require_install"`
	MirrorParams    bool                           `yaml:"mirror_parameter_headers"`
	Transport       string                         `yaml:"transport"`
	URL             string                         `yaml:"url"`
	TokenEnv        string                         `yaml:"token_env"`
	OAuth           *MCPOAuthConfig                `yaml:"oauth"`
	Timeout         time.Duration                  `yaml:"timeout"`
	Grants          []MCPGrant                     `yaml:"grants"`
	ToolEffects     map[string]api.SideEffectClass `yaml:"tool_effects"`
	UntrustedOutput bool                           `yaml:"untrusted_output"`
	UntrustedTools  []string                       `yaml:"untrusted_tools"`
}
type MCPGrant struct {
	TenantID string   `yaml:"tenant_id"`
	UserID   string   `yaml:"user_id"`
	Tools    []string `yaml:"tools"`
	TokenEnv string   `yaml:"token_env"`
}

type Mount func(MCPConfig) func(context.Context, api.Scope, tools.MCPCaller, string) (string, error)

func ConfigureMCP(cfg Config, base harness.ToolRegistry, v *Vault, mount Mount) (harness.ToolRegistry, error) {
	if len(cfg.MCP) == 0 {
		return base, nil
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	var servers []mcp.Server
	for _, entry := range cfg.MCP {
		u, err := url.Parse(entry.URL)
		if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" {
			return nil, errors.New("invalid MCP endpoint URL")
		}
		switch entry.Transport {
		case "streamable_http":
			if u.Scheme != "http" && u.Scheme != "https" {
				return nil, errors.New("MCP HTTP requires an HTTP(S) URL")
			}
		case "stdio":
			if u.Scheme != "wss" && u.Scheme != "ws" {
				return nil, errors.New("MCP stdio requires a WS(S) worker URL")
			}
		default:
			return nil, fmt.Errorf("unknown MCP transport %q", entry.Transport)
		}
		timeout := entry.Timeout
		if timeout == 0 {
			timeout = 20 * time.Second
		}
		server := mcp.Server{
			Name: entry.Name, Timeout: timeout, ToolEffects: entry.ToolEffects, Protocol: entry.Protocol,
			UntrustedOutput: entry.UntrustedOutput, UntrustedTools: entry.UntrustedTools,
		}
		if server.Protocol == "" {
			server.Protocol = mcp.Auto
		}
		if entry.RequireInstall {
			server.UntrustedOutput = true
			if mount == nil {
				return nil, errors.New("MCP owner activation requires an extension store")
			}
			if cfg.ActivationTransport == nil || !cfg.ActivationTransport(entry) {
				return nil, errors.New("MCP owner activation requires a matching catalog transport or a delegated HTTPS server")
			}
			server.Mounted = mount(entry)
		}
		if entry.OAuth != nil {
			if !entry.RequireInstall || !v.RuntimeEnabled() ||
				v.providers[MCPProviderID(entry.Name)].mcp == nil {
				return nil, errors.New("MCP OAuth requires a configured delegated provider")
			}
		}
		keys := map[api.Scope]string{}
		for _, g := range entry.Grants {
			owner := api.Scope{TenantID: g.TenantID, UserID: g.UserID}
			server.Grants = append(server.Grants, mcp.Grant{TenantID: g.TenantID, UserID: g.UserID, Tools: g.Tools})
			env := g.TokenEnv
			if env == "" {
				env = entry.TokenEnv
			}
			token := ""
			if env != "" {
				token = os.Getenv(env)
				if token == "" || strings.ContainsAny(token, "\r\n") {
					return nil, errors.New("missing or invalid configured MCP credential")
				}
			}
			if entry.Transport == "stdio" && token == "" {
				return nil, errors.New("MCP stdio worker requires a bearer credential")
			}
			keys[owner] = token
		}
		server.Connect = func(ctx context.Context, owner api.Scope) (mcp.Transport, error) {
			token, ok := keys[owner]
			if !ok {
				return nil, api.ErrForbidden
			}
			if entry.Transport == "streamable_http" {
				h := &mcpHTTP{url: entry.URL, token: token, client: client, mirrorParams: entry.MirrorParams}
				if entry.OAuth != nil {
					h.withToken = v.mcpTokenLease(entry, owner)
					h.client = v.MCPClient
				}
				return h, nil
			}
			headers := http.Header{}
			headers.Set("Authorization", "Bearer "+token)
			identity, _ := json.Marshal([]string{owner.TenantID, owner.UserID})
			headers.Set("X-Lamp-MCP-Owner", base64.RawURLEncoding.EncodeToString(identity))
			telemetry.InjectTrace(ctx, headers)
			conn, _, err := websocket.Dial(ctx, entry.URL, &websocket.DialOptions{HTTPClient: client, HTTPHeader: headers, Subprotocols: []string{"lamp.mcp.stdio.v1"}})
			if err != nil {
				return nil, errors.New("cannot connect to MCP stdio worker")
			}
			if conn.Subprotocol() != "lamp.mcp.stdio.v1" {
				_ = conn.CloseNow()
				return nil, errors.New("incompatible MCP stdio worker")
			}
			// The dialing deadline ends after initialization. Each exchange has
			// its own cancellation and dropping the slot interrupts blocked I/O.
			stream := websocket.NetConn(context.Background(), conn, websocket.MessageText)
			conn.SetReadLimit(mcp.MaxMessage + 1)
			return mcp.NewStdio(workerStream{ReadWriter: stream, conn: conn}), nil
		}
		servers = append(servers, server)
	}
	registry, err := mcp.NewRegistry(servers)
	if err != nil {
		return nil, err
	}
	return &MCPComposite{base: base, remote: registry}, nil
}

// Closing the tunnel interrupts both reads and writes, including when the
// remote process has already stopped responding to protocol messages.
type workerStream struct {
	io.ReadWriter
	conn *websocket.Conn
}

func (s workerStream) Close() error {
	return s.conn.CloseNow()
}

type MCPComposite struct {
	base   harness.ToolRegistry
	remote *mcp.Registry
}

func (c *MCPComposite) SideEffect(ctx context.Context, owner api.Scope, name string) (api.SideEffectClass, error) {
	if strings.HasPrefix(name, "mcp_") {
		return c.remote.SideEffect(ctx, owner, name)
	}
	return tools.EffectOf(ctx, c.base, owner, name)
}

func (c *MCPComposite) List(ctx context.Context, owner api.Scope) ([]providers.ToolDefinition, error) {
	return c.list(ctx, owner, nil, false)
}

func (c *MCPComposite) MCPGrants(owner api.Scope, servers []string) []string {
	return c.remote.MCPGrants(owner, servers)
}

func (c *MCPComposite) ListForServers(ctx context.Context, owner api.Scope, servers []string) ([]providers.ToolDefinition, error) {
	return c.list(ctx, owner, servers, true)
}

func (c *MCPComposite) list(ctx context.Context, owner api.Scope, servers []string, restricted bool) ([]providers.ToolDefinition, error) {
	var defs []providers.ToolDefinition
	if c.base != nil {
		v, err := c.base.List(ctx, owner)
		if err != nil {
			return nil, err
		}
		for _, d := range v {
			if strings.HasPrefix(d.Name, "mcp_") {
				return nil, errors.New("local tool collides with reserved MCP namespace")
			}
		}
		defs = append(defs, v...)
	}
	var v []providers.ToolDefinition
	var err error
	if restricted {
		v, err = c.remote.ListForServers(ctx, owner, servers)
	} else {
		v, err = c.remote.List(ctx, owner)
	}
	if err != nil {
		return nil, err
	}
	return append(defs, v...), nil
}

func (c *MCPComposite) Invoke(ctx context.Context, owner api.Scope, call providers.ToolCall) (json.RawMessage, error) {
	if strings.HasPrefix(call.Name, "mcp_") {
		return c.remote.Invoke(ctx, owner, call)
	}
	if c.base == nil {
		return nil, api.ErrForbidden
	}
	return c.base.Invoke(ctx, owner, call)
}

func (c *MCPComposite) Catalog(ctx context.Context, owner api.Scope) ([]tools.Descriptor, error) {
	defs, err := c.List(ctx, owner)
	if err != nil {
		return nil, err
	}
	return c.CatalogFor(ctx, owner, defs)
}

// CatalogFor derives discovery entries from the authorized schemas already
// fetched for this model step. A remote tools/list can span many pages.
func (c *MCPComposite) CatalogFor(ctx context.Context, owner api.Scope, defs []providers.ToolDefinition) ([]tools.Descriptor, error) {
	local := make(map[string]tools.Descriptor)
	if catalog, ok := c.base.(tools.Catalog); ok {
		entries, err := catalog.Catalog(ctx, owner)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name, "mcp_") {
				return nil, errors.New("local tool collides with reserved MCP namespace")
			}
			local[entry.Name] = entry
		}
	}
	entries := make([]tools.Descriptor, 0, len(defs))
	for _, def := range defs {
		entry, ok := local[def.Name]
		if !ok {
			entry = tools.Descriptor{Name: def.Name, Summary: def.Description}
		}
		effect, err := c.SideEffect(ctx, owner, def.Name)
		if err != nil {
			return nil, err
		}
		entry.SideEffectClass = effect
		entries = append(entries, entry)
	}
	return entries, ctx.Err()
}

func (c *MCPComposite) Close() { c.remote.Close() }

func (c *MCPComposite) Revoke(owner api.Scope, server string) { c.remote.Revoke(owner, server) }
