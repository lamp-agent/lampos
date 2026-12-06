// Package tools describes tool discovery independently of a tool's backend.
package tools

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

type Descriptor struct {
	Name, Summary   string
	AlwaysLoaded    bool
	SideEffectClass api.SideEffectClass
}

// EffectRegistry declares recovery guarantees for concrete, authorized adapters.
// Idempotent adapters deduplicate the exact key supplied in the call context.
type EffectRegistry interface {
	SideEffect(context.Context, api.Scope, string) (api.SideEffectClass, error)
}

// EffectOf uses deployment-owned metadata. Registries predating effect
// declarations have the conservative external-mutation contract.
func EffectOf(ctx context.Context, registry any, owner api.Scope, name string) (api.SideEffectClass, error) {
	if err := ctx.Err(); err != nil {
		return api.ExternalMutation, err
	}
	if err := owner.Validate(); err != nil {
		return api.ExternalMutation, err
	}
	if name == "" {
		return api.ExternalMutation, api.ErrInvalid
	}
	trusted, ok := registry.(EffectRegistry)
	if !ok {
		return api.ExternalMutation, nil
	}
	class, err := trusted.SideEffect(ctx, owner, name)
	if err != nil {
		return api.ExternalMutation, err
	}
	if !class.Valid() {
		return api.ExternalMutation, api.ErrInvalid
	}
	return class, nil
}

// ScopedCatalog reuses an authorized list already obtained by the planner.
// Remote registries can classify these tools without another tools/list RPC.
type ScopedCatalog interface {
	CatalogFor(context.Context, api.Scope, []providers.ToolDefinition) ([]Descriptor, error)
}

// Catalog is optional for ToolRegistry implementations. Authorization still
// uses the owner-scoped registry and the effective run profile at invocation.
type Catalog interface {
	Catalog(context.Context, api.Scope) ([]Descriptor, error)
}
