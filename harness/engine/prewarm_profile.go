package engine

import (
	"context"
	"slices"

	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
)

// PrewarmProfile honors delegated restrictions and the current publication.
// It does not claim work, initialize a turn, or open a provider.
func (h *DynamicHarness) PrewarmProfile(ctx context.Context, session harness.Session) (HarnessProfile, bool, error) {
	p, _, err := h.sessionProfile(ctx, session, RunOverrides{SkillNames: []string{}})
	operator := p.archetype == registry.TaskSpecialist && (p.AgentID == "computer-operator" || slices.ContainsFunc(p.ToolNames, hands.PersonalTool))
	return p, operator, err
}
