package arena

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

func TestTurnChecksRequireConsistentCompleteEvidence(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   eval.TrialStatus
		criteria map[string]float64
		valid    bool
	}{
		{"pass", eval.TrialPassed, map[string]float64{"turn_checks": 1, "turn_check_2": 1}, true},
		{"miss", eval.TrialFailed, map[string]float64{"turn_checks": 0, "turn_check_2": 0}, true},
		{"missing aggregate", eval.TrialPassed, map[string]float64{"turn_check_2": 1}, false},
		{"missing detail", eval.TrialPassed, map[string]float64{"turn_checks": 1}, false},
		{"inconsistent", eval.TrialFailed, map[string]float64{"turn_checks": 1, "turn_check_2": 0}, false},
		{"fraction", eval.TrialFailed, map[string]float64{"turn_checks": 0, "turn_check_2": 0.5}, false},
		{"wrong turn", eval.TrialPassed, map[string]float64{"turn_checks": 1, "turn_check_1": 1}, false},
		{"extra turn", eval.TrialPassed, map[string]float64{"turn_checks": 1, "turn_check_2": 1, "turn_check_3": 1}, false},
		{"false pass", eval.TrialPassed, map[string]float64{"turn_checks": 0, "turn_check_2": 0}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checks := trialChecks{Turns: map[int]checkResults{2: {"case": ""}}, Fixtures: checkResults{"case": ""}}
			tc.criteria["fixture_calls"] = 1
			if checks.record("case", 1, tc.status, tc.criteria) != tc.valid {
				t.Fatal("incorrect acceptance of intermediate checks")
			}
		})
	}
}

func turnEngine(miss string) *Engine {
	return New(func(_ context.Context, _ api.Scope, target eval.AgentTarget, _ json.RawMessage) (eval.EpisodeDriver, error) {
		d := controlDriver(target, "")
		return episodeFunc(func(ctx context.Context, job eval.EpisodeRequest) (eval.EpisodeResult, error) {
			r, err := d.RunEpisode(ctx, job)
			if !strings.HasPrefix(job.CaseID, "suite-") {
				return r, err
			}
			if strings.Contains(string(job.Input), "private-") || strings.Contains(string(job.Input), "turn_checks") || !strings.Contains(string(job.Input), "capture_turns") {
				return r, api.ErrInvalid
			}
			r.IntermediateAnswers = []string{"private-first", "unjudged", "private-third"}
			if target.AgentVersion == 1 || job.CaseID == miss && job.Trial == 2 {
				r.IntermediateAnswers[2] = "private-miss"
			}
			return r, err
		}), nil
	})
}

func TestTurnChecksAreMandatoryAndDoNotRevealHoldouts(t *testing.T) {
	ctx, q := t.Context(), suiteRequest(t)
	for i := range q.AgentSuite.Cases {
		c := &q.AgentSuite.Cases[i]
		c.Answer = "pass"
		c.MustPass = false
		c.Followups = []string{"stage two", "stage three", "final"}
		c.TurnChecks = []evo.AgentTurnCheck{{Turn: 1, Answer: "private-first"}, {Turn: 3, Answer: "private-third"}}
	}
	normalize := func(rows []evo.AgentSuiteCase) *evo.AgentSuite {
		t.Helper()
		s, err := (evo.AgentSuiteInput{OperationID: "checks", Cases: rows}).Normalized()
		if err != nil {
			t.Fatal(err)
		}
		return &s
	}
	q.AgentSuite = normalize(q.AgentSuite.Cases)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil {
		t.Fatal(err)
	}
	hidden := plan.holdout[0].ID
	for _, miss := range []string{plan.targeted[0].ID, hidden} {
		score, err := turnEngine(miss).Evaluate(ctx, q)
		if err != nil || score.Verdict != evo.Rejected || !strings.Contains(score.Reason, "required intermediate answers") || score.TargetedCandidate <= score.TargetedBaseline {
			t.Fatal("aggregate gain masked failed intermediate turn", err, score.Reason)
		}
		delta, ok := TrainingComparison(score)
		if !ok || delta.TurnFailures[hidden] != nil {
			t.Fatal("lost training comparison or leaked holdout")
		}
		front := TrainingFeedback([]evo.Candidate{{Ordinal: 1, Version: q.CandidateVersion, Score: &score}})
		if miss == hidden {
			if HasPassingHoldout(score) || len(front) != 1 {
				t.Fatal("holdout influenced training or failed to veto")
			}
		} else if len(front) != 0 || len(delta.TurnFailures[miss]) != 2 || delta.TurnFailures[miss][3] != [2]int{3, 1} {
			t.Fatal("incorrect sparse turn counts")
		}
	}
	e := turnEngine("")
	hints, err := e.TrainingFailures(ctx, q)
	if err != nil || len(hints) != 3 {
		t.Fatal("missing training examples", err)
	}
	s, err := e.Evaluate(ctx, q)
	if err != nil || !VerifyAgentSuite(ctx, q, s) {
		t.Fatal("valid score rejected", err, s.Reason)
	}
	raw, _ := json.Marshal([]any{hints, s})
	if strings.Contains(string(raw), "private-") || strings.Contains(string(raw), plan.creator[hidden].Prompt) || !strings.Contains(string(raw), "Turn 3 failed 3/3") {
		t.Fatal("incorrect training or receipt projection")
	}
	var ev evidence
	if err := json.Unmarshal(s.Evidence, &ev); err != nil {
		t.Fatal(err)
	}
	// Changing only the hidden intermediate oracle preserves its split. A new
	// suite digest pasted over old trial receipts cannot revive the old result.
	other := q
	rows := append([]evo.AgentSuiteCase{}, q.AgentSuite.Cases...)
	for i := range rows {
		if rows[i].ID == plan.creator[hidden].ID {
			rows[i].TurnChecks = append([]evo.AgentTurnCheck{}, rows[i].TurnChecks...)
			rows[i].TurnChecks[1].Answer = "private-substitute"
		}
	}
	other.AgentSuite = normalize(rows)
	next, err := prepareTrials(ctx, other, false)
	if err != nil || next.holdout[0].ID != hidden || other.AgentSuite.Digest == q.AgentSuite.Digest {
		t.Fatal("partition or digest", err)
	}
	ev.AgentSuite.Digest = other.AgentSuite.Digest
	rebound := s
	rebound.Evidence, _ = json.Marshal(ev)
	if VerifyAgentSuite(ctx, other, rebound) || e.RestoreBaseline(ctx, &other, []evo.Candidate{{Version: q.CandidateVersion, Score: &rebound}}) == nil {
		t.Fatal("reused prior oracle receipt")
	}
	ev.AgentSuite.Digest = q.AgentSuite.Digest
	delete(ev.Targeted.Baseline.Turns, 3)
	s.Evidence, _ = json.Marshal(ev)
	if _, ok := TrainingComparison(s); ok || VerifyAgentSuite(ctx, q, s) || e.RestoreBaseline(ctx, &q, []evo.Candidate{{Version: q.CandidateVersion, Score: &s}}) == nil {
		t.Fatal("restored or trained from an incomplete turn matrix")
	}
}
