// Package rollout makes a decision from disjoint sets of terminal run receipts.
package rollout

import (
	"fmt"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

type Cohort struct{ Runs, FrictionRuns, FailedRuns int64 }

func (c Cohort) valid() bool {
	return c.Runs >= 0 && c.FrictionRuns >= 0 && c.FailedRuns >= 0 && c.FrictionRuns <= c.Runs && c.FailedRuns <= c.Runs
}

// Decision is computed for one active rollout since its admission time. Each
// distinct terminal run contributes at most once to each numerator. Empty or
// as yet incomparable cohorts stay under observation.
func Decision(policy wire.Policy, active, canary Cohort) (string, error) {
	return DecisionWithBriefings(policy, active, canary, nil, true)
}

// A gate compares one outcome over its own eligible population. An optional
// population can veto a rollout, but need not establish non-inferiority.
type rateGate struct {
	required       bool
	active, canary binomial
}

func chatGates(active, canary Cohort, required bool) ([]rateGate, error) {
	if !active.valid() || !canary.valid() {
		return nil, fmt.Errorf("%w: inconsistent rollout counts", api.ErrInvalid)
	}
	return []rateGate{
		{required, binomial{active.FrictionRuns, active.Runs}, binomial{canary.FrictionRuns, canary.Runs}},
		{required, binomial{active.FailedRuns, active.Runs}, binomial{canary.FailedRuns, canary.Runs}},
	}, nil
}

func decideRates(policy wire.Policy, gates []rateGate, pending bool) (string, error) {
	p, err := policy.Normalized()
	if err != nil {
		return "", err
	}
	if !p.Enabled {
		return wire.RolledBack, nil
	}
	ready := !pending
	for _, gate := range gates {
		state := gate.decision(p)
		if state == wire.RolledBack {
			return state, nil
		}
		if gate.required && state != wire.Promoted {
			ready = false
		}
	}
	if ready {
		return wire.Promoted, nil
	}
	return wire.CanaryActive, nil
}

func (g rateGate) decision(p wire.Policy) string {
	if g.active.runs == 0 || g.canary.runs == 0 {
		return wire.CanaryActive
	}
	if p.StatisticalGate {
		return statisticalDecision(p, g.active, g.canary)
	}
	delta := g.canary.rate() - g.active.rate()
	const epsilon = 1e-12
	if delta > p.MaxFrictionRateDelta+epsilon {
		return wire.RolledBack
	}
	if g.canary.runs >= int64(p.MinCanaryRuns) && g.active.runs >= int64(p.MinCanaryRuns) && delta <= epsilon {
		return wire.Promoted
	}
	return wire.CanaryActive
}
