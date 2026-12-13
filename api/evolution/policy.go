package evolution

import (
	"fmt"
	"math"
	"slices"

	"github.com/lamp-agent/lampos/api"
)

// Normalized supplies limits for an omitted setting. A zero tolerance on
// regression, token growth or latency growth remains a strict zero budget.
func (p Policy) Normalized() (Policy, error) {
	if !p.Enabled {
		if p.Mode != "" && p.Mode != Disabled {
			return Policy{}, api.ErrInvalid
		}
		return Policy{Mode: Disabled}, nil
	}
	if p.Mode != SuggestOnly && p.Mode != AutoCanary {
		return Policy{}, fmt.Errorf("%w: evolution mode", api.ErrInvalid)
	}
	if p.CanaryTrafficPct == 0 {
		p.CanaryTrafficPct = 10
	}
	if p.MinCanaryRuns == 0 {
		p.MinCanaryRuns = 20
	}
	if p.SignalThreshold == 0 {
		p.SignalThreshold = 3
	}
	if p.CandidateCount == 0 {
		p.CandidateCount = 2
	}
	if p.MaxPromptGrowthPct == 0 {
		p.MaxPromptGrowthPct = 15
	}
	if p.MinTargetedGain == 0 {
		p.MinTargetedGain = .01
	}
	if len(p.AllowedTargets) == 0 || len(p.AllowedTargets) > 3 ||
		p.CanaryTrafficPct < 1 || p.CanaryTrafficPct > 99 ||
		p.MinCanaryRuns < 1 || p.MinCanaryRuns > 1_000_000 ||
		p.MaxCanaryDays < 0 || p.MaxCanaryDays > 365 ||
		p.SignalThreshold < 1 || p.SignalThreshold > 64 ||
		p.CandidateCount < 2 || p.CandidateCount > 3 || p.MaxGenerations < 0 || p.MaxGenerations > 3 {
		return Policy{}, fmt.Errorf("%w: evolution policy limit", api.ErrInvalid)
	}
	p.AllowedTargets = slices.Clone(p.AllowedTargets)
	slices.Sort(p.AllowedTargets)
	for i, target := range p.AllowedTargets {
		if (target != Prompt && target != SkillCrystallization && target != HarnessTuning) || (i > 0 && p.AllowedTargets[i-1] == target) {
			return Policy{}, fmt.Errorf("%w: mutation target", api.ErrInvalid)
		}
	}
	for _, item := range []struct{ value, max float64 }{
		{p.MaxPromptGrowthPct, 100}, {p.MinTargetedGain, 1}, {p.MaxAnchorDrop, 1},
		{p.MaxTokenGrowthPct, 1000}, {p.MaxLatencyGrowthPct, 1000}, {p.MaxFrictionRateDelta, 1},
	} {
		if math.IsNaN(item.value) || math.IsInf(item.value, 0) || item.value < 0 || item.value > item.max {
			return Policy{}, fmt.Errorf("%w: evolution budget", api.ErrInvalid)
		}
	}
	return p, nil
}

// GenerationLimit preserves the original one-generation budget when omitted.
func (p Policy) GenerationLimit() int { return max(1, p.MaxGenerations) }
