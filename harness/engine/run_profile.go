package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

// PrewarmProfile honors delegated restrictions and the current publication.
// It does not claim work, initialize a turn, or open a provider.
func (h *DynamicHarness) PrewarmProfile(ctx context.Context, session harness.Session) (HarnessProfile, bool, error) {
	p, _, err := h.sessionProfile(ctx, session, RunOverrides{SkillNames: []string{}})
	operator := p.archetype == registry.TaskSpecialist && (p.AgentID == "computer-operator" || slices.ContainsFunc(p.ToolNames, hands.PersonalTool))
	return p, operator, err
}

// A continuation inherits the original, immutable delegation ceiling.
func (h *DynamicHarness) sessionProfile(ctx context.Context, s harness.Session, overrides RunOverrides) (HarnessProfile, json.RawMessage, error) {
	if s.Kind != harness.Task || s.ParentSessionID == "" {
		p, err := h.ResolveExecutionSpec(ctx, s, overrides)
		return p, nil, err
	}
	if h.middleware != nil {
		if err := h.middleware.Validate(overrides.DisabledMiddleware); err != nil {
			return HarnessProfile{}, nil, err
		}
	}
	persisted := json.RawMessage(s.DelegationCeiling)
	if h.cfg.Agents != nil && len(persisted) == 0 {
		return HarnessProfile{}, nil, api.ErrUnauthorizedForAgent
	}
	var source RunInput
	if h.cfg.Durable != nil {
		initial, err := h.cfg.Durable.GetRun(ctx, s.Owner, dispatchID("delegated-run", s.ID))
		if err == nil {
			if initial.Owner != s.Owner || initial.SessionID != s.ID || initial.DotID != s.DotID || initial.ParentSessionID != s.ParentSessionID {
				return HarnessProfile{}, nil, api.ErrForbidden
			}
			if err = json.Unmarshal(initial.Input, &source); err != nil {
				return HarnessProfile{}, nil, err
			}
		} else if !errors.Is(err, store.ErrNotFound) {
			return HarnessProfile{}, nil, err
		}
	}
	var ceiling RunOverrides
	if len(persisted) > 0 {
		if err := json.Unmarshal(persisted, &ceiling); err != nil {
			return HarnessProfile{}, nil, err
		}
	}
	current, err := h.ResolveExecutionSpec(ctx, s, RunOverrides{})
	if err != nil {
		return HarnessProfile{}, nil, err
	}
	// A publication can remove tools or lower limits. New turns on this
	// session use the intersection with the saved grant, including empty lists.
	if ceiling.ToolNames != nil {
		ceiling.ToolNames = intersection(current.ToolNames, ceiling.ToolNames)
	}
	if ceiling.SkillNames != nil {
		ceiling.SkillNames = intersection(current.SkillNames, ceiling.SkillNames)
	}
	if ceiling.ComputerAccess != nil {
		on := *ceiling.ComputerAccess && current.ComputerAccess
		ceiling.ComputerAccess = &on
	}
	if ceiling.CodeModeEnabled != nil {
		on := *ceiling.CodeModeEnabled && current.CodeModeEnabled
		ceiling.CodeModeEnabled = &on
	}
	for _, cap := range []struct {
		value *int
		max   int
	}{
		{ceiling.MaxRecentTurns, current.MaxRecentTurns}, {ceiling.MaxContextTokens, current.MaxContextTokens},
		{ceiling.MaxSteps, current.MaxSteps}, {ceiling.MaxToolConcurrency, current.MaxToolConcurrency},
	} {
		if cap.value != nil {
			*cap.value = min(*cap.value, cap.max)
		}
	}
	for _, v := range []struct {
		value *int64
		limit int64
	}{
		{ceiling.MaxRunTokens, current.QuotaLimits.MaxRunTokens}, {ceiling.MaxRunSteps, current.QuotaLimits.MaxRunSteps},
		{ceiling.MaxRunToolCalls, current.QuotaLimits.MaxRunToolCalls},
	} {
		if v.value != nil {
			*v.value = tighter(*v.value, v.limit)
		}
	}
	base, err := narrowAgent(current, ceiling)
	if err != nil {
		return HarnessProfile{}, nil, err
	}
	if ceiling.Model != "" {
		base.AllowedModels = nil
	}
	if ceiling.ModelRole != "" {
		base.AllowedModelRoles = nil
	}
	p, err := narrowAgent(base, overrides)
	// The original delegation already contains an explicit capability ceiling.
	// Its effective intersections bound any subsequent specialist handoff.
	p.requestLimits = RunOverrides{ToolNames: p.ToolNames, SkillNames: p.SkillNames, ComputerAccess: &p.ComputerAccess, CodeModeEnabled: &p.CodeModeEnabled}
	if ceiling.MaxRunTokens != nil || overrides.MaxRunTokens != nil {
		p.requestLimits.MaxRunTokens = &p.QuotaLimits.MaxRunTokens
	}
	if ceiling.MaxRunSteps != nil || overrides.MaxRunSteps != nil {
		p.requestLimits.MaxRunSteps = &p.QuotaLimits.MaxRunSteps
	}
	if ceiling.MaxRunToolCalls != nil || overrides.MaxRunToolCalls != nil {
		p.requestLimits.MaxRunToolCalls = &p.QuotaLimits.MaxRunToolCalls
	}
	if ceiling.MaxRecentTurns != nil || overrides.MaxRecentTurns != nil {
		p.requestLimits.MaxRecentTurns = &p.MaxRecentTurns
	}
	if ceiling.MaxContextTokens != nil || overrides.MaxContextTokens != nil {
		p.requestLimits.MaxContextTokens = &p.MaxContextTokens
	}
	if ceiling.MaxSteps != nil || overrides.MaxSteps != nil {
		p.requestLimits.MaxSteps = &p.MaxSteps
	}
	if ceiling.MaxToolConcurrency != nil || overrides.MaxToolConcurrency != nil {
		p.requestLimits.MaxToolConcurrency = &p.MaxToolConcurrency
	}
	return p, source.ParentGrant, err
}
