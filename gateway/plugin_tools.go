package gateway

import (
	"context"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/harness/tools/remote"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
)

func registerToolPlugins(r *plugin.Registry) error {
	return tools.RegisterBuiltins(r)
}

func (s *service) configureToolPlugins(ctx context.Context, options *engine.Config) error {
	packs, err := tools.NewPacks(ctx, s.plugins)
	if err != nil {
		return err
	}
	options.ToolPacks = packs
	if s.extensions != nil && s.businessTools != nil {
		options.ExtensionTools = s.resolveExtensionTools
	}
	return nil
}

// validateExtensionTools requires the deployment to grant every destination.
// A per-application package can cover a subset of its Agents. Resolve the
// intersection again for the specific Agent at execution.
func (s *service) validateExtensionTools(ctx context.Context, owner api.Scope, scope extension.Scope, bindings []extension.Tool) error {
	if len(bindings) == 0 {
		return nil
	}
	if err := scope.Validate(); err != nil {
		return err
	}
	if owner.TenantID != scope.TenantID || s.businessTools == nil {
		return api.ErrForbidden
	}
	agents := []string{scope.AgentID}
	if scope.AppID != "" {
		policy, err := s.localAppPolicy(ctx, appLookup{ID: scope.AppID})
		if err != nil {
			return err
		}
		agents = policy.Allowed
	} else if strings.HasPrefix(scope.TenantID, "app.") {
		return api.ErrForbidden
	}
	// Some private Agents can be invisible to an app administrator. Never
	// impersonate their creators. Assembly also rejects any collision after
	// independently resolving the executing participant's authority.
	names := map[string]map[string]bool{}
	for _, binding := range bindings {
		spec := binding.RemoteToolSpec
		spec.UntrustedOutput = true
		if tools.ReservedName(spec.Name) || api.ValidateRemoteToolSpec(spec) != nil {
			return api.ErrInvalid
		}
		if s.kernel.HasCompiledTool(spec.Name) {
			return api.ErrConflict
		}
		if err := remote.ValidateDescriptor(spec); err != nil {
			return err
		}
		allowed := false
		for _, agentID := range agents {
			session := harness.Session{Owner: owner, AgentID: agentID, AppID: scope.AppID}
			if !s.businessTools.Allows(session, spec) {
				continue
			}
			allowed = true
			if names[agentID] == nil {
				current, err := s.agents.Get(ctx, owner, agentID, 0)
				if err != nil && !errors.Is(err, registry.ErrNotFound) {
					return err
				}
				names[agentID] = map[string]bool{}
				for _, other := range current.Version.RemoteTools {
					names[agentID][other.Name] = true
				}
			}
			if names[agentID][spec.Name] {
				return api.ErrConflict
			}
		}
		if !allowed {
			return api.ErrForbidden
		}
	}
	return nil
}

func (s *service) checkPublishedToolNames(ctx context.Context, owner api.Scope, agent string, specs []api.RemoteToolSpec) error {
	if len(specs) == 0 {
		return nil
	}
	var active []tools.RuntimeTool
	if s.extensions != nil {
		var err error
		active, err = s.resolveExtensionTools(ctx, owner, agent)
		if err != nil {
			return err
		}
	}
	for _, spec := range specs {
		if s.kernel.HasCompiledTool(spec.Name) {
			return api.ErrConflict
		}
		for _, tool := range active {
			if tool.Name == spec.Name {
				return api.ErrConflict
			}
		}
	}
	return nil
}

func (s *service) resolveExtensionTools(ctx context.Context, owner api.Scope, agent string) ([]tools.RuntimeTool, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	if err := s.authorizeAppAgent(ctx, owner, agent); err != nil {
		return nil, err
	}
	scope := extension.Scope{TenantID: owner.TenantID, AgentID: agent}
	if appID, ok := strings.CutPrefix(owner.TenantID, "app."); ok {
		scope.AgentID, scope.AppID = "", appID
	}
	packages, err := s.extensions.List(ctx, scope)
	if err != nil {
		return nil, err
	}
	session := harness.Session{Owner: owner, AgentID: agent, AppID: scope.AppID}
	var out []tools.RuntimeTool
	for _, manifest := range packages {
		for _, tool := range manifest.Tools {
			tool.UntrustedOutput = true
			if s.businessTools.Allows(session, tool.RemoteToolSpec) {
				out = append(out, tools.RuntimeTool{Package: manifest.ID, Version: manifest.Version, Tool: tool})
			}
		}
	}
	return out, nil
}
