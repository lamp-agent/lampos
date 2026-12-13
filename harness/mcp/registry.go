package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/providers"
)

type Grant struct {
	TenantID string   `yaml:"tenant_id"`
	UserID   string   `yaml:"user_id"`
	Tools    []string `yaml:"tools"`
}

type Server struct {
	Name     string
	Connect  Connect
	Timeout  time.Duration
	Protocol string
	// Mounted returns the current registration generation or an empty string
	// to hide a server. It can never expand Grants.
	Mounted func(context.Context, api.Scope, tools.MCPCaller, string) (string, error)
	Grants  []Grant
	// ToolEffects uses upstream names and comes exclusively from deployment config.
	ToolEffects map[string]api.SideEffectClass
	// Output provenance comes from the deployment, never from tools/list.
	UntrustedOutput bool
	UntrustedTools  []string
}
type toolGrant struct {
	alias     string
	untrusted bool
}
type binding struct {
	server Server
	grants map[api.Scope]map[string]toolGrant // owner and upstream tool
	slots  map[api.Scope]*slot
}
type Registry struct {
	servers   []binding
	effects   map[api.Scope]map[string]api.SideEffectClass
	closed    atomic.Bool
	retained  chan struct{}
	discovery chan struct{}
}

var serverName = regexp.MustCompile("^[A-Za-z][A-Za-z0-9-]{0,19}$")
var simpleName = regexp.MustCompile("^[A-Za-z0-9_-]+$")

// Alias produces an OpenAI-compatible tool name. For long or dotted names the digest avoids lossy normalization.
func Alias(server, tool string) string {
	prefix := "mcp_" + server + "__"
	if simpleName.MatchString(tool) && len(prefix)+len(tool) <= 64 {
		return prefix + tool
	}
	sum := sha256.Sum256([]byte(tool))
	return fmt.Sprintf("%sname_%x", prefix, sum[:12])
}

func NewRegistry(servers []Server) (*Registry, error) {
	r := &Registry{effects: make(map[api.Scope]map[string]api.SideEffectClass), retained: make(chan struct{}, 32), discovery: make(chan struct{}, 8)}
	names := map[string]bool{}
	for _, s := range servers {
		if !serverName.MatchString(s.Name) || names[s.Name] || s.Connect == nil || len(s.Grants) == 0 || s.Timeout <= 0 {
			return nil, fmt.Errorf("%w: invalid MCP server configuration", api.ErrInvalid)
		}
		names[s.Name] = true
		switch s.Protocol {
		case "", Version, StatelessVersion, Auto:
		default:
			return nil, fmt.Errorf("%w: unknown MCP protocol", api.ErrInvalid)
		}
		b := binding{server: s, grants: map[api.Scope]map[string]toolGrant{}, slots: map[api.Scope]*slot{}}
		untrusted := make(map[string]bool, len(s.UntrustedTools))
		for _, name := range s.UntrustedTools {
			if untrusted[name] {
				return nil, fmt.Errorf("%w: duplicate MCP output classification", api.ErrInvalid)
			}
			untrusted[name] = true
		}
		granted := map[string]bool{}
		for _, g := range s.Grants {
			owner := api.Scope{TenantID: g.TenantID, UserID: g.UserID}
			if err := owner.Validate(); err != nil {
				return nil, err
			}
			if len(g.Tools) == 0 || b.grants[owner] != nil {
				return nil, fmt.Errorf("%w: duplicate or empty MCP grant", api.ErrInvalid)
			}
			aliases := map[string]toolGrant{}
			mapped := map[string]bool{}
			if r.effects[owner] == nil {
				r.effects[owner] = make(map[string]api.SideEffectClass)
			}
			for _, name := range g.Tools {
				alias := Alias(s.Name, name)
				if !remoteName.MatchString(name) || mapped[alias] {
					return nil, fmt.Errorf("%w: invalid or colliding tool name", api.ErrInvalid)
				}
				aliases[name] = toolGrant{alias: alias, untrusted: s.UntrustedOutput || untrusted[name]}
				mapped[alias] = true
				granted[name] = true
				effect := api.ExternalMutation
				if policy, ok := s.ToolEffects[name]; ok {
					effect = policy
				}
				r.effects[owner][alias] = effect
			}
			b.grants[owner] = aliases
			b.slots[owner] = &slot{gate: make(chan struct{}, 1)}
		}
		for name, class := range s.ToolEffects {
			if !granted[name] || (class != api.ReadOnly && class != api.ExternalMutation) {
				// Generic MCP has no protocol guarantee of persistent request
				// deduplication, including across reconnects and server restarts.
				return nil, fmt.Errorf("%w: unsupported or ungranted MCP tool effect for %s", api.ErrInvalid, name)
			}
		}
		for name := range untrusted {
			if !granted[name] {
				return nil, fmt.Errorf("%w: ungranted MCP output classification", api.ErrInvalid)
			}
		}
		r.servers = append(r.servers, b)
	}
	return r, nil
}

func (r *Registry) SideEffect(ctx context.Context, owner api.Scope, name string) (api.SideEffectClass, error) {
	if err := ctx.Err(); err != nil {
		return api.ExternalMutation, err
	}
	if err := owner.Validate(); err != nil {
		return api.ExternalMutation, err
	}
	class, ok := r.effects[owner][name]
	if !ok {
		return api.ExternalMutation, api.ErrForbidden
	}
	return class, nil
}

func (r *Registry) List(ctx context.Context, owner api.Scope) ([]providers.ToolDefinition, error) {
	return r.list(ctx, owner, nil, false)
}

// MCPGrants returns the deployment's aliases for this owner and these agent
// servers without initializing any transport or receiving untrusted schemas.
func (r *Registry) MCPGrants(owner api.Scope, servers []string) []string {
	var aliases []string
	for _, b := range r.servers {
		if slices.Contains(servers, b.server.Name) {
			for _, grant := range b.grants[owner] {
				aliases = append(aliases, grant.alias)
			}
		}
	}
	slices.Sort(aliases)
	return aliases
}

// ListForServers narrows owner discovery before opening a remote connection.
// An empty agent allowlist allows no MCP servers.
func (r *Registry) ListForServers(ctx context.Context, owner api.Scope, servers []string) ([]providers.ToolDefinition, error) {
	return r.list(ctx, owner, servers, true)
}

func (r *Registry) list(ctx context.Context, owner api.Scope, servers []string, restricted bool) ([]providers.ToolDefinition, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	var selected []binding
	for _, b := range r.servers {
		granted := b.grants[owner]
		if granted == nil || restricted && !slices.Contains(servers, b.server.Name) {
			continue
		}
		selected = append(selected, b)
	}
	out, err := r.discover(ctx, owner, selected)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(out, func(a, b providers.ToolDefinition) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out, ctx.Err()
}

func (r *Registry) Catalog(ctx context.Context, owner api.Scope) ([]tools.Descriptor, error) {
	defs, err := r.List(ctx, owner)
	if err != nil {
		return nil, err
	}
	return r.CatalogFor(ctx, owner, defs)
}

func (r *Registry) CatalogFor(ctx context.Context, owner api.Scope, defs []providers.ToolDefinition) ([]tools.Descriptor, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	result := make([]tools.Descriptor, 0, len(defs))
	for _, d := range defs {
		if effect, ok := r.effects[owner][d.Name]; ok {
			result = append(result, tools.Descriptor{Name: d.Name, Summary: d.Description, SideEffectClass: effect})
		}
	}
	return result, ctx.Err()
}

func (r *Registry) Invoke(ctx context.Context, owner api.Scope, call providers.ToolCall) (json.RawMessage, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for _, b := range r.servers {
		for remote, grant := range b.grants[owner] {
			if grant.alias != call.Name {
				continue
			}
			var result json.RawMessage
			err := r.with(ctx, b, owner, false, func(ctx context.Context, lane *slot) error {
				// A fresh session or expired catalog cannot reuse an old header
				// binding or dispatch a tool the server no longer advertises.
				defs, err := lane.catalog(ctx, b.grants[owner])
				if err != nil {
					return err
				}
				if !slices.ContainsFunc(defs, func(d providers.ToolDefinition) bool { return d.Name == call.Name }) {
					return api.ErrForbidden
				}
				if b.server.Mounted != nil {
					generation, err := b.server.Mounted(ctx, owner, lane.caller, call.Name)
					if err != nil {
						return err
					}
					if generation == "" || generation != lane.mount {
						return api.ErrForbidden
					}
				}
				result, err = lane.peer.call(ctx, remote, call.Arguments)
				return err
			})
			return result, err
		}
	}
	return nil, fmt.Errorf("%w: unknown or unauthorized MCP tool", api.ErrForbidden)
}
