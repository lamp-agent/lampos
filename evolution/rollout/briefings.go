package rollout

import (
	"math"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

// Separate the two human-labelled populations from execution health. For
// example, a high volume of correctly quiet events cannot hide a missed alert.
// Do not let an unreviewed success improve even the execution failure rate.
type briefingMetrics struct {
	health, publish, suppress binomial
}

func briefingCounts(b wire.BriefingCohort) (briefingMetrics, error) {
	var m briefingMetrics
	for _, n := range [...]int64{b.Failed, b.TruePositives, b.FalseNegatives, b.TrueNegatives, b.FalsePositives} {
		if n < 0 || n > math.MaxInt64-m.health.runs {
			return briefingMetrics{}, api.ErrInvalid
		}
		m.health.runs += n
	}
	if b.Pending < 0 || b.Pending > math.MaxInt64-m.health.runs {
		return briefingMetrics{}, api.ErrInvalid
	}
	m.health.events = b.Failed
	m.publish = binomial{b.FalseNegatives, b.TruePositives + b.FalseNegatives}
	m.suppress = binomial{b.FalsePositives, b.TrueNegatives + b.FalsePositives}
	return m, nil
}

// DecisionWithBriefings uses the same rollback boundaries as ordinary chat.
// A suite without chat cases needs no minimum chat population. Existing
// adverse evidence in any observed population still has veto power.
func DecisionWithBriefings(policy wire.Policy, active, canary Cohort, b *wire.BriefingTrial, requireChat bool) (string, error) {
	gates, err := chatGates(active, canary, b == nil || requireChat)
	if err != nil {
		return "", err
	}
	if b == nil {
		return decideRates(policy, gates, false)
	}
	if !b.RequiresPublish && !b.RequiresSuppress {
		return "", api.ErrInvalid
	}
	base, err := briefingCounts(b.Baseline)
	if err != nil {
		return "", err
	}
	candidate, err := briefingCounts(b.Candidate)
	if err != nil {
		return "", err
	}
	// Only these three rates exist. Testing an extra 0-vs-0 metric per
	// population would make a strict zero margin impossible to establish.
	gates = append(gates,
		rateGate{true, base.health, candidate.health},
		rateGate{b.RequiresPublish, base.publish, candidate.publish},
		rateGate{b.RequiresSuppress, base.suppress, candidate.suppress},
	)
	return decideRates(policy, gates, b.Baseline.Pending > 0 || b.Candidate.Pending > 0)
}
