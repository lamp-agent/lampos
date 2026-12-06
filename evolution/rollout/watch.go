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
	p, err := policy.Normalized()
	if err != nil {
		return "", err
	}
	if !active.valid() || !canary.valid() {
		return "", fmt.Errorf("%w: inconsistent rollout counts", api.ErrInvalid)
	}
	if !p.Enabled {
		return wire.RolledBack, nil
	}
	if active.Runs == 0 || canary.Runs == 0 {
		return wire.CanaryActive, nil
	}
	if p.StatisticalGate {
		return statisticalDecision(p, active, canary), nil
	}
	frictionDelta := float64(canary.FrictionRuns)/float64(canary.Runs) - float64(active.FrictionRuns)/float64(active.Runs)
	failureDelta := float64(canary.FailedRuns)/float64(canary.Runs) - float64(active.FailedRuns)/float64(active.Runs)
	const epsilon = 1e-12
	if frictionDelta > p.MaxFrictionRateDelta+epsilon || failureDelta > p.MaxFrictionRateDelta+epsilon {
		return wire.RolledBack, nil
	}
	if canary.Runs >= int64(p.MinCanaryRuns) && active.Runs >= int64(p.MinCanaryRuns) && frictionDelta <= epsilon && failureDelta <= epsilon {
		return wire.Promoted, nil
	}
	return wire.CanaryActive, nil
}
