// Package rollout makes a decision from disjoint sets of terminal run receipts.
package rollout

import (
	"fmt"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

type Cohort struct{ Runs, FrictionRuns, FailedRuns int64 }

// Conversations is one snapshot of both arms and the projection backlog.
// Only business campaigns attach categorized votes.
type Conversations struct {
	Baseline, Candidate Cohort
	Feedback            *wire.ConversationFeedbackTrial
	Outcomes            *wire.BusinessOutcomeTrial
	Pending             bool
}

type Verdict struct {
	Status             string
	CloseEnrollment    bool
	Regression         api.FeedbackReason
	ContentRegression  bool
	BusinessRegression string
}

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
	reason         api.FeedbackReason
	content        bool
	business       string
	veto           bool
}

func (t Conversations) gates(required bool) ([]rateGate, error) {
	active, canary := t.Baseline, t.Candidate
	if !active.valid() || !canary.valid() {
		return nil, fmt.Errorf("%w: inconsistent rollout counts", api.ErrInvalid)
	}
	var gates []rateGate
	if f := t.Feedback; f != nil {
		// Every explicit vote is already a friction run. Check the disjoint
		// buckets by subtraction to avoid overflowing a malformed total.
		a, c := f.Baseline, f.Candidate
		leftA, leftC := active.FrictionRuns, canary.FrictionRuns
		for _, pair := range [...]struct {
			reason          api.FeedbackReason
			base, candidate int64
		}{
			{api.FeedbackIncorrectAnswer, a.IncorrectAnswer, c.IncorrectAnswer},
			{api.FeedbackWrongTool, a.WrongTool, c.WrongTool},
			{api.FeedbackMissedContext, a.MissedContext, c.MissedContext},
			{api.FeedbackIncompleteTask, a.IncompleteTask, c.IncompleteTask},
			{api.FeedbackSlowResponse, a.SlowResponse, c.SlowResponse},
			{"", a.Unclassified, c.Unclassified},
		} {
			if pair.base < 0 || pair.candidate < 0 || pair.base > leftA || pair.candidate > leftC {
				return nil, fmt.Errorf("%w: inconsistent canary feedback", api.ErrInvalid)
			}
			leftA -= pair.base
			leftC -= pair.candidate
			// Missing labels are not a behavior. A category never observed in
			// either arm cannot require statistical evidence of improvement.
			if pair.reason == "" || pair.base == 0 && pair.candidate == 0 {
				continue
			}
			gates = append(gates, rateGate{required: required, reason: pair.reason,
				active: binomial{pair.base, active.Runs}, canary: binomial{pair.candidate, canary.Runs}})
		}
	}
	return append(gates,
		rateGate{required: required, active: binomial{active.FrictionRuns, active.Runs}, canary: binomial{canary.FrictionRuns, canary.Runs}},
		rateGate{required: required, active: binomial{active.FailedRuns, active.Runs}, canary: binomial{canary.FailedRuns, canary.Runs}},
	), nil
}

// Decide only from measured populations. Pending runs, reviews and projections
// cannot improve a rate. When they are the only blocker on a state-checked
// business trial, freeze admissions and keep evaluating the whole cohort.
func (t Conversations) decideRates(policy wire.Policy, gates []rateGate, insufficient bool) (Verdict, error) {
	p, err := policy.Normalized()
	if err != nil {
		return Verdict{}, err
	}
	if !p.Enabled {
		return Verdict{Status: wire.RolledBack}, nil
	}
	ready := !insufficient
	for _, gate := range gates {
		state := gate.decision(p)
		if state == wire.RolledBack {
			return Verdict{Status: state, Regression: gate.reason, ContentRegression: gate.content, BusinessRegression: gate.business}, nil
		}
		if gate.required && state != wire.Promoted {
			ready = false
		}
	}
	if ready && t.Pending {
		return Verdict{Status: wire.CanaryActive, CloseEnrollment: t.Outcomes != nil}, nil
	}
	if ready {
		return Verdict{Status: wire.Promoted}, nil
	}
	return Verdict{Status: wire.CanaryActive}, nil
}

func (g rateGate) decision(p wire.Policy) string {
	if g.veto {
		return wire.RolledBack
	}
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
