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

func TestFeedbackUsesIndependentTrainingChecks(t *testing.T) {
	ctx, q := t.Context(), fixtureRequest(t)
	engine := fixtureEngine("", false)
	q.FeedbackGate = chatChecks | evo.RequireMissedAlert
	// A baseline that called the wrong tool got the final answer right.
	missing := FeedbackGap(evo.RequireIncorrectAnswer | evo.RequireMissedContext | evo.RequireMissedAlert)
	if rows, err := engine.TrainingFailures(ctx, q); err != missing || len(rows) != 0 {
		t.Fatal("tool failures were used as other evidence", err)
	}
	q.FeedbackGate = evo.RequireWrongTool | evo.RequireIncompleteTask
	rows, err := engine.TrainingFailures(ctx, q)
	if err != nil || len(rows) != 3 {
		t.Fatal("missing training set", err)
	}
	for _, row := range rows {
		if !strings.Contains(string(row), "Final answer mismatched in 0/3") || strings.Contains(string(row), "sealed-label") {
			t.Fatal("missing independent count or exposed answer")
		}
	}
	score, err := engine.Evaluate(ctx, q)
	if err != nil || !VerifyAgentSuite(ctx, q, score) {
		t.Fatal("verified repairs rejected", err, score.Reason)
	}
	manual := q
	manual.FeedbackGate = 0
	if VerifyAgentSuite(ctx, manual, score) {
		t.Fatal("v2 was downgraded on approval")
	}
	legacy, err := engine.Evaluate(ctx, manual)
	if err != nil || !VerifyAgentSuite(ctx, manual, legacy) || strings.Contains(string(legacy.Evidence), "final_answers") {
		t.Fatal("manual replay reused v2 controls", err)
	}
	var ev evidence
	if json.Unmarshal(score.Evidence, &ev) != nil || len(ev.Targeted.Baseline.Answers) != 3 ||
		len(ev.Holdout.Baseline.Answers) != 0 || len(ev.Anchor.Candidate.Answers) != 0 {
		t.Fatal("wrong answer receipt membership")
	}
	restore := func(card evo.Scorecard) error {
		return engine.RestoreBaseline(ctx, &q, []evo.Candidate{{Version: q.CandidateVersion, Score: &card}})
	}
	if restore(score) != nil || len(q.BaselineProof) == 0 {
		t.Fatal("valid v2 baseline was not reusable")
	}
	ev.Targeted.Baseline.Answers = nil
	score.Evidence, _ = json.Marshal(ev)
	if restore(score) == nil || len(q.BaselineProof) != 0 || VerifyAgentSuite(ctx, q, score) {
		t.Fatal("accepted incomplete v2 baseline")
	}
}

func TestFeedbackRefusesUnrelatedGainsAndRegression(t *testing.T) {
	ctx, q := t.Context(), suiteRequest(t)
	for i := range q.AgentSuite.Cases {
		c := &q.AgentSuite.Cases[i]
		c.MustPass, c.Answer, c.MaxSteps = false, "pass", 1
		c.Followups = []string{"Use the order from above"}
	}
	s, err := (evo.AgentSuiteInput{OperationID: "checks", Cases: q.AgentSuite.Cases}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	q.AgentSuite, q.FeedbackGate = &s, evo.RequireMissedContext|evo.RequireIncorrectAnswer
	plan, err := prepareTrials(ctx, q, false)
	if err != nil {
		t.Fatal(err)
	}
	problem, other := plan.targeted[0].ID, plan.targeted[1].ID
	for _, mode := range []string{"unrelated", "partial", "regression", "fixed"} {
		t.Run(mode, func(t *testing.T) {
			engine := New(func(_ context.Context, _ api.Scope, target eval.AgentTarget, _ json.RawMessage) (eval.EpisodeDriver, error) {
				d := controlDriver(target, "")
				return episodeFunc(func(ctx context.Context, job eval.EpisodeRequest) (eval.EpisodeResult, error) {
					r, err := d.RunEpisode(ctx, job)
					if _, ok := plan.creator[job.CaseID]; !ok {
						return r, err
					}
					// Only the problem has a wrong final answer. Every other
					// baseline case failed the step budget alone.
					first := target.AgentVersion == q.BaselineVersion
					focus := job.CaseID == problem
					if first && focus || !first && (mode == "unrelated" && focus || mode == "regression" && job.CaseID == other && job.Trial == 2) {
						r.Output = json.RawMessage(`"wrong"`)
					}
					if first && !focus || !first && mode == "partial" && focus && job.Trial == 3 {
						r.Trace = nil
					} else {
						r.Trace = []eval.Observation{{Type: eval.ModelStepEvent, Data: json.RawMessage(`{"step":1}`)}}
					}
					return r, err
				}), nil
			})
			if rows, err := engine.TrainingFailures(ctx, q); err != nil || len(rows) != 3 {
				t.Fatal("incorrect baseline", err)
			}
			score, err := engine.Evaluate(ctx, q)
			if err != nil || score.TargetedCandidate <= score.TargetedBaseline {
				t.Fatal("expected measured gain", err, score.Reason)
			}
			if mode == "fixed" {
				if !VerifyAgentSuite(ctx, q, score) {
					t.Fatal("full repair rejected", score.Reason)
				}
				return
			}
			var ev evidence
			if json.Unmarshal(score.Evidence, &ev) != nil || score.Verdict != evo.Rejected ||
				ev.AgentSuite.Unreproduced != 0 || ev.AgentSuite.Unrepaired != FeedbackGap(q.FeedbackGate) ||
				!VerifyRejectedSubject(q, score) || !strings.Contains(score.Reason, "not repaired") {
				t.Fatal("wrong decision on a partial repair", score.Reason)
			}
			peers := []evo.Candidate{{Ordinal: 1, Version: q.CandidateVersion, Score: &score}}
			replay := q
			if _, ok := TrainingComparison(score); !ok || len(TrainingFeedback(peers)) != 0 ||
				engine.RestoreBaseline(ctx, &replay, peers) != nil {
				t.Fatal("an unresolved attempt should be diagnostic only")
			}
			ev.Failures, ev.AgentSuite.Unrepaired = nil, 0
			score.Evidence, _ = json.Marshal(ev)
			if engine.RestoreBaseline(ctx, &replay, peers) == nil || len(replay.BaselineProof) != 0 {
				t.Fatal("next generation trusted a rejected score with a forged repair")
			}
			score.Verdict, score.Reason = evo.Passed, ""
			if VerifyAgentSuite(ctx, q, score) {
				t.Fatal("rollout trusted a claimed repair over measured failures")
			}
		})
	}
}

func TestFeedbackEvidenceBoundaries(t *testing.T) {
	p := trialPlan{
		creator: map[string]evo.AgentSuiteCase{
			"choice": {EventPayload: "{}", ExpectSuppressed: true},
			"first":  {Followups: []string{"continue"}, TurnChecks: []evo.AgentTurnCheck{{Turn: 1}}},
			"later":  {Followups: []string{"continue", "finish"}, TurnChecks: []evo.AgentTurnCheck{{Turn: 2}}},
			"hidden": {},
		},
		targeted: suite{{ID: "choice"}, {ID: "first"}, {ID: "later"}, {ID: "personal"}},
	}
	r := receipt{trialChecks: trialChecks{
		Answers:  checkResults{"first": "PPP", "later": "PPP", "hidden": "FFF", "personal": "FFF"},
		Events:   checkResults{"choice": "PFP"},
		Fixtures: checkResults{"personal": "FFF", "hidden": "FFF"},
		Turns:    map[int]checkResults{1: {"first": "PFP"}, 2: {"later": "PPP"}},
	}}
	required := chatChecks | evo.RequireUnwantedAlert | evo.RequireMissedAlert
	want := evo.RequireIncorrectAnswer | evo.RequireWrongTool | evo.RequireMissedAlert | evo.RequireMissedContext
	if gap := p.unreproduced(required, r); gap != FeedbackGap(want) {
		t.Fatal("first turn, personal evidence or holdout used to reproduce feedback", uint8(gap))
	}
	r.Turns[2]["later"] = "FPP"
	if gap := p.unreproduced(required, r); gap != FeedbackGap(want&^evo.RequireMissedContext) {
		t.Fatal("missed intermediate context check", uint8(gap))
	}
}

func TestFeedbackFinalAnswerChecksFailClosed(t *testing.T) {
	c := trialChecks{Answers: checkResults{"answer": ""}}
	if c.recordAnswer("trajectory", "answer", 1, eval.TrialFailed, false, nil) ||
		c.recordAnswer("trajectory", "answer", 1, eval.TrialFailed, false, map[string]float64{"outcome": 0.5}) ||
		c.recordAnswer("exact", "answer", 1, eval.TrialPassed, false, nil) {
		t.Fatal("incomplete grade counted as a failure")
	}
	c.Answers["answer"] = "PPP"
	bad := map[string]uint8{"answer": 1 << 2}
	if c.validAnswers(map[string]string{"answer": "exact"}, bad) || c.validAnswers(nil, bad) ||
		!c.validAnswers(map[string]string{"answer": "trajectory"}, bad) {
		t.Fatal("answer checks did not distinguish exact and trajectory")
	}
	c.Schemas = checkResults{"answer": "PFP"}
	if c.validAnswers(map[string]string{"answer": "trajectory"}, bad) {
		t.Fatal("incompatible schema and answer receipts")
	}
}

func TestBriefingRepairUsesOnlyMatchingTrainingFailures(t *testing.T) {
	p := trialPlan{
		creator: map[string]evo.AgentSuiteCase{
			"miss":   {EventPayload: "{}"},
			"other":  {EventPayload: "{}"},
			"excess": {EventPayload: "{}", ExpectSuppressed: true},
			"hidden": {EventPayload: "{}"},
		},
		targeted: suite{{ID: "miss"}, {ID: "other"}, {ID: "excess"}},
	}
	var pair comparison
	pair.Baseline.Events = checkResults{"miss": "PPF", "other": "PPP", "excess": "FPF", "hidden": "FFF"}
	pair.Candidate.Events = checkResults{"miss": "PPP", "other": "PPP", "excess": "PPP", "hidden": "PPP"}
	pair.Candidate.Issues = []trialIssue{{Case: "miss", Trial: 2}, {Case: "excess", Trial: 1}}
	gate := briefingChecks | evo.RequireBriefingRepair
	if p.unrepaired(gate, pair) != FeedbackGap(briefingChecks) || p.unrepaired(briefingChecks, pair) != 0 {
		t.Fatal("an unrelated or hidden gain counted as a v3 repair, or changed legacy behavior")
	}
	pair.Baseline.Events["other"] = "FPP"
	if p.unrepaired(gate, pair) != FeedbackGap(evo.RequireUnwantedAlert) {
		t.Fatal("one complete repair must suffice for its direction only")
	}
}
