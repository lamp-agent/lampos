package engine

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
	"github.com/lamp-agent/lampos/providers"
)

// HasCompiledTool lets publication reject a colliding remote name before a
// new blueprint or installed package can affect an active session.
func (h *DynamicHarness) HasCompiledTool(name string) bool {
	if h == nil {
		return false
	}
	_, exists := h.cfg.ToolPacks.Effect(name)
	return exists
}

func (h *DynamicHarness) attachExtensionTools(ctx context.Context, owner api.Scope, p *HarnessProfile) error {
	// Platform specialists run their published tool set. Per-application
	// extension packages belong to the invoking business Agent.
	if api.IsSystemAgentID(p.AgentID) || h.cfg.ExtensionTools == nil {
		return nil
	}
	bindings, err := h.cfg.ExtensionTools(ctx, owner, p.AgentID)
	if err != nil {
		return err
	}
	p.extensionBindings = make(map[string]tools.RuntimeTool, len(bindings))
	for _, t := range bindings {
		if tools.ReservedName(t.Name) || api.ValidateRemoteToolSpec(t.RemoteToolSpec) != nil {
			return api.ErrInvalid
		}
		if _, ok := p.remoteTools[t.Name]; ok {
			return api.ErrConflict
		}
		if _, ok := h.cfg.ToolPacks.Effect(t.Name); ok {
			return api.ErrConflict
		}
		// Manifest authors cannot promote an external response to trusted
		// evidence. This also applies to a transformed response.
		spec := t.RemoteToolSpec
		spec.UntrustedOutput = true
		p.remoteTools[t.Name] = spec
		p.ToolNames = append(p.ToolNames, t.Name)
		p.extensionBindings[t.Name] = t
	}
	return nil
}

// Fingerprint the bindings a saved proposal could execute. Code Mode may
// call any offered tool. An unrelated install need not interrupt a long run.
func (p HarnessProfile) extensionDigest(calls []providers.ToolCall, offered []string) (string, error) {
	if len(p.extensionBindings) == 0 || len(calls) == 0 {
		return "", nil
	}
	selected := map[string]tools.RuntimeTool{}
	for _, call := range calls {
		if call.Name == "run_tool_script" {
			for _, name := range offered {
				if b, ok := p.extensionBindings[name]; ok {
					selected[name] = b
				}
			}
		} else if b, ok := p.extensionBindings[call.Name]; ok {
			selected[call.Name] = b
		}
	}
	bindings := make([]tools.RuntimeTool, 0, len(selected))
	for _, b := range selected {
		bindings = append(bindings, b)
	}
	return tools.RuntimeDigest(bindings)
}

func (h *DynamicHarness) checkExtensionTool(ctx context.Context, owner api.Scope, p HarnessProfile, name string) error {
	prior, ok := p.extensionBindings[name]
	if !ok {
		return nil
	}
	current, err := h.cfg.ExtensionTools(ctx, owner, p.AgentID)
	if err != nil {
		return errors.Join(api.ErrToolNotDispatched, err)
	}
	var selected []tools.RuntimeTool
	for _, binding := range current {
		if binding.Name == name {
			selected = append(selected, binding)
		}
	}
	want, err := tools.RuntimeDigest([]tools.RuntimeTool{prior})
	if err != nil {
		return err
	}
	got, err := tools.RuntimeDigest(selected)
	if err != nil || got != want {
		return api.ErrForbidden
	}
	return nil
}

func (h *DynamicHarness) invokeBusinessTool(ctx context.Context, s harness.Session, p HarnessProfile, c providers.ToolCall, spec api.RemoteToolSpec, key string) (json.RawMessage, error) {
	if err := h.checkExtensionTool(ctx, s.Owner, p, c.Name); err != nil {
		return nil, err
	}
	transform := p.extensionBindings[c.Name].Transform
	raw, err := h.cfg.BusinessTools.Invoke(ctx, s, spec, json.RawMessage(c.Arguments), key)
	if err != nil || transform == "" {
		return raw, err
	}
	// Never transform arguments after schema validation, IFC or human review.
	result, err := extension.Transform(ctx, transform, raw)
	if err != nil {
		// The operation already ran. In particular do not propagate ErrInvalid,
		// which would invite an automatic retry of an external mutation.
		return nil, errors.New("remote tool completed but its result transform failed")
	}
	return result, nil
}
