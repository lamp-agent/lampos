package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/providers"
)

// ToolAndPackPlugin hosts one or more statically named tools. The host retains
// discovery grants, schema validation, approval, effect journaling and charging.
// A definition alone never grants the tool to an Agent.
type ToolAndPackPlugin interface {
	plugin.Plugin
	Tools(context.Context) ([]Definition, error)
	InvokeTool(context.Context, Invocation) (json.RawMessage, error)
}

type Definition struct {
	providers.ToolDefinition
	Effect api.SideEffectClass
}

type Invocation struct {
	Owner api.Scope
	Call  providers.ToolCall
	// Only the host's five built-in adapters can access this closure, scoped
	// to a single approved call and its current policy snapshot.
	bound func(context.Context) (json.RawMessage, error)
}

const (
	Go    = "tools.go"
	Skill = "tools.skill"
	MCP   = "tools.mcp"
	HTTP  = "tools.http_webhook"
	GRPC  = "tools.grpc_dynamic"
)

// Host adapters bind their authorized definitions per session rather than at
// process startup. A global list would leak other owners' MCP and skill grants.
type adapter struct{ plugin.Base }

func (a *adapter) Tools(context.Context) ([]Definition, error) { return nil, nil }
func (a *adapter) InvokeTool(ctx context.Context, in Invocation) (json.RawMessage, error) {
	if in.bound == nil {
		return nil, api.ErrForbidden
	}
	return in.bound(ctx)
}

func RegisterBuiltins(r *plugin.Registry) error {
	for _, id := range []string{Go, Skill, MCP, HTTP, GRPC} {
		p := &adapter{plugin.Base{Name: id, Slot: plugin.SlotToolAndPack}}
		if err := r.Register(p, nil, plugin.WithTimeout(5*time.Minute)); err != nil {
			return err
		}
	}
	return nil
}

type binding struct {
	id     string
	pack   ToolAndPackPlugin
	effect api.SideEffectClass
}

type Packs struct {
	registry    *plugin.Registry
	host        map[string]*adapter
	custom      map[string]binding
	definitions []providers.ToolDefinition
}

var toolName = regexp.MustCompile(`^[A-Za-z_][A-Za-z_0-9-]{0,63}$`)

// NewPacks snapshots plugin-owned definitions after Init and Start. Keep names
// deterministic and reject overlaps instead of dispatching by registration order.
func NewPacks(ctx context.Context, r *plugin.Registry) (*Packs, error) {
	p := &Packs{registry: r, host: make(map[string]*adapter), custom: make(map[string]binding)}
	var cache SchemaCache
	for _, desc := range r.Describe() {
		if desc.Kind != plugin.SlotToolAndPack {
			continue
		}
		raw, _ := r.LookupKind(desc.ID, plugin.SlotToolAndPack)
		pack, ok := raw.(ToolAndPackPlugin)
		if !ok {
			return nil, fmt.Errorf("%w: expected a tool pack", api.ErrInvalid)
		}
		if a, ok := pack.(*adapter); ok {
			p.host[desc.ID] = a
			continue
		}
		defs, err := plugin.Invoke(ctx, r, desc.ID, "tools", pack.Tools)
		if err != nil {
			return nil, err
		}
		if len(defs) == 0 || len(p.custom)+len(defs) > 512 {
			return nil, fmt.Errorf("%w: invalid tool pack size", api.ErrInvalid)
		}
		for _, d := range defs {
			if _, exists := p.custom[d.Name]; exists || ReservedName(d.Name) || !toolName.MatchString(d.Name) || !d.Effect.Valid() || strings.TrimSpace(d.Description) == "" || len(d.Description) > 4096 || len(d.Parameters) > 64<<10 {
				return nil, fmt.Errorf("%w: invalid or duplicate plugin tool", api.ErrInvalid)
			}
			d.Parameters = slices.Clone(d.Parameters)
			if err := cache.ValidateDefinition(d.ToolDefinition); err != nil {
				return nil, err
			}
			p.custom[d.Name] = binding{desc.ID, pack, d.Effect}
			p.definitions = append(p.definitions, d.ToolDefinition)
		}
	}
	slices.SortFunc(p.definitions, func(a, b providers.ToolDefinition) int { return strings.Compare(a.Name, b.Name) })
	return p, nil
}

func (p *Packs) Definitions() []providers.ToolDefinition {
	if p == nil {
		return nil
	}
	defs := slices.Clone(p.definitions)
	for i := range defs {
		defs[i].Parameters = slices.Clone(defs[i].Parameters)
	}
	return defs
}

func (p *Packs) Effect(name string) (api.SideEffectClass, bool) {
	if p == nil {
		return "", false
	}
	b, ok := p.custom[name]
	return b.effect, ok
}

func (p *Packs) Invoke(ctx context.Context, owner api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	b, ok := p.custom[c.Name]
	if !ok {
		return nil, api.ErrForbidden
	}
	out, err := plugin.Invoke(ctx, p.registry, b.id, "invoke", func(active context.Context) (json.RawMessage, error) {
		return b.pack.InvokeTool(active, Invocation{Owner: owner, Call: c})
	})
	if err == nil && !json.Valid(out) {
		return nil, fmt.Errorf("invalid tool plugin output")
	}
	return out, err
}

// Dispatch runs the host-owned adapter synchronously. Do not detach it from
// the writer, workspace lease or browser reporter when a deadline elapses.
func (p *Packs) Dispatch(ctx context.Context, id string, owner api.Scope, c providers.ToolCall, bound func(context.Context) (json.RawMessage, error)) (out json.RawMessage, err error) {
	if p == nil { // Engine fixtures with direct injected implementations.
		return bound(ctx)
	}
	a := p.host[id]
	if a == nil {
		return nil, api.ErrForbidden
	}
	err = p.registry.CallSync(ctx, id, "invoke", func(active context.Context) error {
		var callErr error
		out, callErr = a.InvokeTool(active, Invocation{Owner: owner, Call: c, bound: bound})
		return callErr
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// DispatchJob preserves the typed, fenced receipt across asynchronous skill
// and computer job submission and polling. The adapter may not replace it.
func (p *Packs) DispatchJob(ctx context.Context, id string, run func(context.Context) (hands.JobReceipt, error)) (receipt hands.JobReceipt, err error) {
	if p == nil {
		return run(ctx)
	}
	if p.host[id] == nil || id != Skill && id != Go {
		return receipt, api.ErrForbidden
	}
	err = p.registry.CallSync(ctx, id, "job", func(active context.Context) error {
		var callErr error
		receipt, callErr = run(active)
		return callErr
	})
	return receipt, err
}
