package arena

import (
	"encoding/json"
	"math"
	"strings"

	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

// TrainingDelta contains only measurements from the targeted matrix. Its
// case keys are local join keys for the worker, never provider input.
type TrainingDelta struct {
	K, Cases                        int
	BaselinePass, CandidatePass     float64
	BaselineTokens, CandidateTokens int64
	BaselineP95MS, CandidateP95MS   float64
	Failures                        map[string][2]int         `json:"-"`
	ToolCallFailures                map[string][2]int         `json:"-"`
	ToolOrderFailures               map[string][2]int         `json:"-"`
	BusinessStateFailures           map[string][2]int         `json:"-"`
	BusinessEffectsFailures         map[string][2]int         `json:"-"`
	EventDecisionFailures           map[string][2]int         `json:"-"`
	BriefingContentFailures         map[string][2]int         `json:"-"`
	FinalAnswerFailures             map[string][2]int         `json:"-"`
	JSONSchemaFailures              map[string][2]int         `json:"-"`
	TurnFailures                    map[string]map[int][2]int `json:"-"`
	missedRequiredCheck             bool
}

// Zero is a valid result for either cost or pass rate. Distinguish it from
// an omitted measurement in an incomplete or older checkpoint.
type trainingReceipt struct {
	Dataset   string       `json:"dataset_sha256"`
	Trials    int          `json:"trials"`
	K         int          `json:"k"`
	PassAll   *float64     `json:"pass_hat_k"`
	Tokens    *int64       `json:"tokens"`
	LatencyMS float64      `json:"p95_elapsed_ms"`
	Issues    []trialIssue `json:"nonpassing_trials"`
	trialChecks
}

func creatorTrainingID(id string) bool {
	digest, ok := strings.CutPrefix(id, "suite-")
	return ok && len(digest) == 64 && strings.Trim(digest, "0123456789abcdef") == ""
}

// New business comparisons measure the final answer for every ordinary
// creator case. Personal cases sharing the matrix have no such measurement.
// Only the frozen suite can validate the full set of passing case IDs.
func (r trainingReceipt) answerCoverage(cases int, failures map[string][2]int) bool {
	if r.Answers == nil {
		return true // Older campaigns have no independent answer receipts.
	}
	observed := len(r.Answers) + len(r.Events)
	if len(r.Answers) == 0 || observed > cases {
		return false
	}
	for id := range r.Answers {
		if !creatorTrainingID(id) || r.Events[id] != "" {
			return false
		}
	}
	for id, result := range r.Schemas {
		if r.Events[id] == "" && r.Answers[id] != result {
			return false
		}
	}
	for id := range r.Fixtures {
		if r.Answers[id] == "" {
			return false
		}
	}
	for _, rows := range r.Turns {
		for id := range rows {
			if r.Answers[id] == "" {
				return false
			}
		}
	}
	for id := range failures {
		if r.Answers[id] != "" || r.Events[id] != "" {
			continue
		}
		observed++
		if strings.HasPrefix(id, "suite-") || observed > cases {
			return false
		}
	}
	return true
}

// TrainingComparison deliberately ignores the combined verdict, reasons,
// holdout and fixed controls. A partial run must not look like a cheap fix.
func TrainingComparison(score evo.Scorecard) (TrainingDelta, bool) {
	var ev struct {
		// These two flags depend exclusively on visible training cases.
		// Never consult the overall verdict or hidden checks for ranking.
		AgentSuite struct {
			FeedbackGate evo.FeedbackGate `json:"briefing_gate"`
			Unreproduced FeedbackGap      `json:"unreproduced"`
			Unrepaired   FeedbackGap      `json:"unrepaired"`
		} `json:"agent_suite"`
		Targeted struct {
			Baseline  trainingReceipt `json:"baseline"`
			Candidate trainingReceipt `json:"candidate"`
		} `json:"targeted"`
	}
	if json.Unmarshal(score.Evidence, &ev) != nil || !validFeedbackGate(ev.AgentSuite.FeedbackGate) {
		return TrainingDelta{}, false
	}
	b, c := ev.Targeted.Baseline, ev.Targeted.Candidate
	checkContent := ev.AgentSuite.FeedbackGate&evo.RequireIncorrectBriefing != 0
	if b.Dataset == "" || b.Dataset != c.Dataset || b.Trials != c.Trials || b.Trials <= 0 || b.Trials%trials != 0 ||
		b.Tokens == nil || c.Tokens == nil || b.PassAll == nil || c.PassAll == nil {
		return TrainingDelta{}, false
	}
	d := TrainingDelta{
		K: trials, Cases: b.Trials / trials,
		BaselinePass: *b.PassAll, CandidatePass: *c.PassAll,
		BaselineTokens: *b.Tokens, CandidateTokens: *c.Tokens,
		BaselineP95MS: b.LatencyMS, CandidateP95MS: c.LatencyMS,
		Failures: make(map[string][2]int),
		// Final answers contribute to the task score. Only explicitly
		// required checks can remove a measurement from the training front.
		missedRequiredCheck: ev.AgentSuite.Unreproduced != 0 || ev.AgentSuite.Unrepaired != 0 ||
			!c.trialChecks.complete(b.trialChecks, nil),
	}
	for side, r := range []trainingReceipt{b, c} {
		if r.K != trials || r.LatencyMS <= 0 || *r.Tokens < 0 || *r.PassAll < 0 || *r.PassAll > 1 || len(r.Issues) > r.Trials {
			return TrainingDelta{}, false
		}
		seen := make(map[string]uint8, len(r.Issues))
		passed := d.Cases
		for _, issue := range r.Issues {
			if issue.Status != eval.TrialFailed || issue.Case == "" || issue.Trial < 1 || issue.Trial > trials || seen[issue.Case]&(1<<issue.Trial) != 0 {
				return TrainingDelta{}, false
			}
			seen[issue.Case] |= 1 << issue.Trial
			counts := d.Failures[issue.Case]
			if counts[side] == 0 {
				passed--
			}
			counts[side]++
			d.Failures[issue.Case] = counts
		}
		if len(r.Fixtures)+len(r.Events) > d.Cases || len(r.Schemas) > d.Cases || !r.trialChecks.complete(b.trialChecks, seen) ||
			!r.Answers.complete(b.Answers, seen) || !r.answerCoverage(d.Cases, d.Failures) || !r.completeContent(checkContent, seen) ||
			len(d.Failures) > d.Cases || math.Abs(*r.PassAll-float64(passed)/float64(d.Cases)) > 1e-12 {
			return TrainingDelta{}, false
		}
	}
	// Both arms have complete check matrices. Keep only paired counts on
	// failed training examples, including measured zeroes when a different
	// requirement failed. Never expose the direction of an event decision.
	paired := func(base, candidate checkResults) map[string][2]int {
		if len(base) == 0 {
			return nil
		}
		counts := make(map[string][2]int)
		for id, before := range base {
			if _, failed := d.Failures[id]; failed {
				counts[id] = [2]int{strings.Count(before, "F"), strings.Count(candidate[id], "F")}
			}
		}
		return counts
	}
	d.ToolCallFailures = paired(b.Fixtures, c.Fixtures)
	d.ToolOrderFailures = paired(b.ToolOrder, c.ToolOrder)
	d.BusinessStateFailures = paired(b.BusinessState, c.BusinessState)
	d.BusinessEffectsFailures = paired(b.BusinessEffects, c.BusinessEffects)
	d.EventDecisionFailures = paired(b.Events, c.Events)
	d.BriefingContentFailures = paired(b.BriefingContent, c.BriefingContent)
	d.FinalAnswerFailures = paired(b.Answers, c.Answers)
	d.JSONSchemaFailures = paired(b.Schemas, c.Schemas)
	// Only an expected publication can carry a schema. Keep this private
	// detail out of synthesis and report its body mismatch exactly once.
	for id := range d.BriefingContentFailures {
		delete(d.JSONSchemaFailures, id)
	}
	if len(b.Turns) > 0 {
		d.TurnFailures = make(map[string]map[int][2]int)
		for turn, rows := range b.Turns {
			if len(rows) > d.Cases {
				return TrainingDelta{}, false
			}
			for id, counts := range paired(rows, c.Turns[turn]) {
				if d.TurnFailures[id] == nil {
					d.TurnFailures[id] = make(map[int][2]int)
				}
				d.TurnFailures[id][turn] = counts
			}
		}
	}
	return d, true
}
