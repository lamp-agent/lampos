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
	health, publish, suppress, content binomial
	unreviewedContent                  bool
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
	// Keep unreviewed copies out of the rate. Count by subtraction to
	// reject malformed aggregates even at the edge of the int64 range.
	if b.ContentCorrect < 0 || b.ContentIncorrect < 0 || b.ContentCorrect > b.TruePositives ||
		b.ContentIncorrect > b.TruePositives-b.ContentCorrect {
		return briefingMetrics{}, api.ErrInvalid
	}
	m.content = binomial{b.ContentIncorrect, b.ContentCorrect + b.ContentIncorrect}
	m.unreviewedContent = m.content.runs < b.TruePositives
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
	var insufficient bool
	if outcomes := t.Outcomes; outcomes != nil {
		gate, err := businessGate(*outcomes)
		if err != nil {
			return Verdict{}, err
		}
		// An unsafe external effect takes priority over ordinary friction.
		gates = append([]rateGate{gate}, gates...)
		// A tie between two arms that never completed a task autonomously
		// cannot establish that the candidate is suitable for release.
		insufficient = outcomes.Candidate.Succeeded == 0
		t.Pending = t.Pending || outcomes.Baseline.Pending > 0 || outcomes.Candidate.Pending > 0
	}
	if b == nil {
		return t.decideRates(policy, gates, insufficient)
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
	// The three original populations include misses and false alarms.
	// Neither is evidence about the quality of an expected publication.
	gates = append(gates,
		rateGate{required: true, active: base.health, canary: candidate.health},
		rateGate{required: b.RequiresPublish, active: base.publish, canary: candidate.publish},
		rateGate{required: b.RequiresSuppress, active: base.suppress, canary: candidate.suppress},
	)
	// Each reviewed publication contributes to the body denominator once.
	// Zero observed errors can still have a wide confidence interval.
	// At a strict zero margin a tie cannot establish an improvement, so
	// retain the clean-sample minimum for that special case.
	t.Pending = t.Pending || b.Baseline.Pending > 0 || b.Candidate.Pending > 0 ||
		base.unreviewedContent || candidate.unreviewedContent
	compareClean := b.RequiresPublish && policy.StatisticalGate && policy.MaxFrictionRateDelta > 0
	if compareClean || base.content.events > 0 || candidate.content.events > 0 {
		gates = append(gates, rateGate{required: true, active: base.content, canary: candidate.content, content: true})
	} else if b.RequiresPublish {
		p, err := policy.Normalized()
		if err != nil {
			return Verdict{}, err
		}
		insufficient = insufficient || candidate.content.runs < int64(p.MinCanaryRuns)
	}
	return t.decideRates(policy, gates, insufficient)
}
