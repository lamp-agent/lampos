package arena

import (
	"strings"

	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

const chatChecks = evo.RequireWrongTool | evo.RequireIncorrectAnswer | evo.RequireMissedContext | evo.RequireIncompleteTask

// FeedbackGap contains only the unmet categories. It deliberately carries no
// example, actor, customer input or grade from the hidden partition.
type FeedbackGap evo.FeedbackGate

func (FeedbackGap) Error() string { return "business feedback not reproduced in training" }

// An exact grade has just one outcome. A trajectory can fail even if the
// answer was correct, so only use its independently scored final criterion.
func (c trialChecks) recordAnswer(grader, id string, trial int, status eval.TrialStatus, passed bool, criteria map[string]float64) bool {
	if passed != (status == eval.TrialPassed) {
		return false
	}
	switch grader {
	case "exact":
		score := 0.0
		if passed {
			score = 1
		}
		criteria = map[string]float64{"outcome": score}
	case "trajectory":
	default:
		return false
	}
	return c.Answers.record(id, trial, status, criteria, "outcome")
}

// The set of required observations comes from the locked suite. Never
// reinterpret a legacy aggregate failure as a measured final-answer failure.
func (c trialChecks) validAnswers(expected map[string]string, failed map[string]uint8) bool {
	if !c.Answers.complete(checkResults(expected), failed) {
		return false
	}
	for id, grader := range expected {
		results := c.Answers[id]
		switch grader {
		case "exact":
			for i := range trials {
				if (results[i] == 'F') != (failed[id]&(1<<(i+1)) != 0) {
					return false
				}
			}
		case "trajectory":
			if schema, ok := c.Schemas[id]; ok && schema != results {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// A multi-turn miss is a reproducible behavioral proxy, never proof of a
// specific memory failure. Step budget alone says nothing about correctness.
func (p trialPlan) observedFailures(id string, r receipt) (got evo.FeedbackGate) {
	c, ok := p.creator[id]
	if !ok {
		return 0
	}
	if c.EventPayload != "" {
		if !strings.Contains(r.Events[id], "F") {
			return 0
		}
		if c.ExpectSuppressed {
			return evo.RequireUnwantedAlert
		}
		return evo.RequireMissedAlert
	}
	if strings.Contains(r.Fixtures[id], "F") {
		got |= evo.RequireWrongTool | evo.RequireIncompleteTask
	}
	if strings.Contains(r.Schemas[id], "F") {
		got |= evo.RequireIncompleteTask
	}
	if strings.Contains(r.Answers[id], "F") {
		got |= evo.RequireIncorrectAnswer
		if len(c.Followups) != 0 {
			got |= evo.RequireMissedContext
		}
	}
	for _, check := range c.TurnChecks {
		if strings.Contains(r.Turns[check.Turn][id], "F") {
			got |= evo.RequireIncompleteTask
			if check.Turn > 1 {
				got |= evo.RequireMissedContext
			}
		}
	}
	return got
}

func (p trialPlan) unreproduced(required evo.FeedbackGate, base receipt) FeedbackGap {
	for _, item := range p.targeted {
		if required == 0 {
			break
		}
		required &^= p.observedFailures(item.ID, base)
	}
	return FeedbackGap(required)
}

// Decision, fixture, schema and intermediate-turn checks already require
// perfect candidates. Additionally require an all-trials repair on the same
// training case for each reported chat category. A new answer regression
// within the requested category vetoes a gain elsewhere.
func (p trialPlan) unrepaired(required evo.FeedbackGate, pair comparison) FeedbackGap {
	missing := required & chatChecks
	if missing == 0 {
		return 0
	}
	failed := make(map[string]bool, len(pair.Candidate.Issues))
	for _, issue := range pair.Candidate.Issues {
		failed[issue.Case] = true
	}
	var regressed evo.FeedbackGate
	for id := range p.answers {
		base, candidate := pair.Baseline.Answers[id], pair.Candidate.Answers[id]
		if !failed[id] && len(candidate) == trials && strings.Count(candidate, "P") == trials {
			missing &^= p.observedFailures(id, pair.Baseline)
		}
		if strings.Count(candidate, "F") > strings.Count(base, "F") {
			regressed |= evo.RequireIncorrectAnswer
			if len(p.creator[id].Followups) > 0 {
				regressed |= evo.RequireMissedContext
			}
		}
	}
	return FeedbackGap(missing | (regressed & required))
}
