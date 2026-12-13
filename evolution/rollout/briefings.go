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
	v, err := (Conversations{Baseline: active, Candidate: canary}).Decide(policy, b, requireChat)
	return v.Status, err
}

// Decide evaluates each observed reason alongside overall friction, execution
// health and briefing decisions. Pending work can block promotion, not rollback.
func (t Conversations) Decide(policy wire.Policy, b *wire.BriefingTrial, requireChat bool) (Verdict, error) {
	gates, err := t.gates(b == nil || requireChat)
	if err != nil {
		return Verdict{}, err
	}
	if b == nil {
		return decideRates(policy, gates, t.Pending)
	}
	if !b.RequiresPublish && !b.RequiresSuppress {
		return Verdict{}, api.ErrInvalid
	}
	base, err := briefingCounts(b.Baseline)
	if err != nil {
		return Verdict{}, err
	}
	candidate, err := briefingCounts(b.Candidate)
	if err != nil {
		return Verdict{}, err
	}
	// Only these three rates exist. Testing an extra 0-vs-0 metric per
	// population would make a strict zero margin impossible to establish.
	gates = append(gates,
		rateGate{required: true, active: base.health, canary: candidate.health},
		rateGate{required: b.RequiresPublish, active: base.publish, canary: candidate.publish},
		rateGate{required: b.RequiresSuppress, active: base.suppress, canary: candidate.suppress},
	)
	return decideRates(policy, gates, t.Pending || b.Baseline.Pending > 0 || b.Candidate.Pending > 0)
}
