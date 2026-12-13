package arena

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

const briefingContentGate = evo.RequireBriefingRepair | evo.RequireIncorrectBriefing

type contentCases struct {
	problem, other, quiet, hidden string
}

func briefingContentRequest(t *testing.T) (evo.ArenaRequest, contentCases) {
	t.Helper()
	q := eventRequest(t)
	q.FeedbackGate = briefingContentGate
	plan, err := prepareTraining(q)
	if err != nil || len(plan.targeted) != 3 || len(plan.holdout) != 1 {
		t.Fatal("unexpected event split", err)
	}
	ids := contentCases{plan.targeted[0].ID, plan.targeted[1].ID, plan.targeted[2].ID, plan.holdout[0].ID}
	for i := range q.AgentSuite.Cases {
		c := &q.AgentSuite.Cases[i]
		c.Answer, c.MaxSteps = "private-text", 1
		c.ExpectSuppressed = c.ID == plan.creator[ids.quiet].ID
		if c.ExpectSuppressed {
			c.Answer = ""
		}
	}
	s, err := (evo.AgentSuiteInput{OperationID: "briefing", Cases: q.AgentSuite.Cases}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	q.AgentSuite = &s
	return q, ids
}

// Reproduce one missed alert and one published error on different trials
// of a single training case. Other trials fail only their step budgets or
// the suppression decision, so a gain is possible without fixing the body.
func (ids contentCases) engine(mode string) *Engine {
	return New(func(_ context.Context, _ api.Scope, target eval.AgentTarget, _ json.RawMessage) (eval.EpisodeDriver, error) {
		controls := controlDriver(target, "")
		return episodeFunc(func(ctx context.Context, job eval.EpisodeRequest) (eval.EpisodeResult, error) {
			r, err := controls.RunEpisode(ctx, job)
			if err != nil || !strings.HasPrefix(job.CaseID, "suite-") {
				return r, err
			}
			id := job.CaseID
			publish, wrong, steps := id != ids.quiet, false, 1
			if target.AgentVersion == 1 {
				switch id {
				case ids.problem:
					publish = job.Trial != 1
					wrong = job.Trial == 2 && mode != "no body failure"
				case ids.quiet:
					publish = job.Trial != 3
					steps = 2
				case ids.other, ids.hidden:
					steps = 2
					wrong = id == ids.hidden && mode == "no body failure"
				}
			} else if job.Trial == 3 {
				switch {
				case mode == "partial" && id == ids.problem, mode == "regress" && id == ids.other, mode == "holdout" && id == ids.hidden:
					wrong = true
				case mode == "silent" && id == ids.problem:
					publish = false
				case mode == "budget" && id == ids.problem:
					steps = 2
				}
			}
			decision := "publish"
			r.Output = json.RawMessage(`"private-text"`)
			if !publish {
				decision, r.Output = "suppress", json.RawMessage(`""`)
			} else if wrong {
				r.Output = json.RawMessage(`"private-mistake"`)
			}
			for i := 1; i <= steps; i++ {
				r.Trace = append(r.Trace, eval.Observe(time.Time{}, eval.ModelStepEvent, eval.ModelStepObservation{Step: i}))
			}
			r.Trace = append(r.Trace, eval.Observe(time.Time{}, eval.EventDecisionEvent, eval.EventDecisionObservation{Decision: decision}))
			return r, nil
		}), nil
	})
}

func TestBriefingContentIsDistinctFromOtherTrainingFailures(t *testing.T) {
	ctx := t.Context()
	q, ids := briefingContentRequest(t)
	q.FeedbackGate |= briefingChecks
	engine := ids.engine("no body failure")
	if rows, err := engine.TrainingFailures(ctx, q); err != FeedbackGap(evo.RequireIncorrectBriefing) || len(rows) != 0 {
		t.Fatal("decision, budget or hidden body error counted as training content", err)
	}
	q.FeedbackGate |= evo.RequireIncorrectAnswer
	if _, err := ids.engine("fixed").TrainingFailures(ctx, q); err != FeedbackGap(evo.RequireIncorrectAnswer) {
		t.Fatal("published content counted as a chat answer", err)
	}
	p := trialPlan{creator: map[string]evo.AgentSuiteCase{"chat": {}}, targeted: suite{{ID: "chat"}}}
	if p.unreproduced(briefingContentGate, receipt{trialChecks: trialChecks{Answers: checkResults{"chat": "FFF"}}}) != FeedbackGap(evo.RequireIncorrectBriefing) {
		t.Fatal("a chat answer counted as a briefing")
	}
}

func TestBriefingContentRequiresWholeRepairAndNoRegression(t *testing.T) {
	ctx := t.Context()
	q, ids := briefingContentRequest(t)
	for _, mode := range []string{"partial", "silent", "budget", "regress", "holdout", "fixed"} {
		t.Run(mode, func(t *testing.T) {
			engine := ids.engine(mode)
			score, err := engine.Evaluate(ctx, q)
			var ev evidence
			if err != nil || json.Unmarshal(score.Evidence, &ev) != nil || score.TargetedCandidate <= score.TargetedBaseline ||
				ev.AgentSuite.Unreproduced != 0 || ev.Targeted.Baseline.Events[ids.problem] != "FPP" ||
				ev.Targeted.Baseline.BriefingContent[ids.problem] != "PFP" || ev.Targeted.Baseline.Answers != nil {
				t.Fatal("lost independent content measurement", err, score.Reason)
			}
			d, ok := TrainingComparison(score)
			if !ok || len(d.BriefingContentFailures) != 3 || d.BriefingContentFailures[ids.problem][0] != 1 ||
				d.EventDecisionFailures[ids.problem][0] != 1 || d.BriefingContentFailures[ids.quiet] != [2]int{} ||
				d.EventDecisionFailures[ids.quiet][0] != 2 || d.FinalAnswerFailures != nil {
				t.Fatal("decision and content errors were double counted")
			}
			if _, leaked := d.BriefingContentFailures[ids.hidden]; leaked {
				t.Fatal("held-out result reached training")
			}
			if mode == "fixed" {
				if d.missedRequiredCheck || !VerifyAgentSuite(ctx, q, score) {
					t.Fatal("valid repair rejected", score.Reason)
				}
				return
			}
			if !VerifyRejectedSubject(q, score) || VerifyAgentSuite(ctx, q, score) {
				t.Fatal("an unrelated gain compensated for a bad briefing", score.Reason)
			}
			if mode == "holdout" {
				if d.missedRequiredCheck || ev.AgentSuite.Unrepaired != 0 || HasPassingHoldout(score) {
					t.Fatal("holdout regression must veto independently from training")
				}
			} else if !d.missedRequiredCheck || ev.AgentSuite.Unrepaired != FeedbackGap(evo.RequireIncorrectBriefing) {
				t.Fatal("full content repair required", score.Reason)
			}
		})
	}
}

func TestBriefingContentRecoveryAndRecheck(t *testing.T) {
	ctx := t.Context()
	q, ids := briefingContentRequest(t)
	q.FeedbackGate |= briefingChecks
	engine := ids.engine("partial")
	score, err := engine.Evaluate(ctx, q)
	if err != nil || !VerifyRejectedSubject(q, score) {
		t.Fatal("missing partial repair", err)
	}
	old := evo.Candidate{Version: q.CandidateVersion, Score: &score}
	next := q
	if err := engine.RestoreBaseline(ctx, &next, []evo.Candidate{old}); err != nil || len(next.BaselineProof) == 0 {
		t.Fatal("valid v4 baseline did not survive takeover", err)
	}
	next.CandidateVersion++
	next.Candidate = json.RawMessage(`{"version":3}`)
	fixed, err := ids.engine("fixed").Evaluate(ctx, next)
	if err != nil || !VerifyAgentSuite(ctx, next, fixed, old) {
		t.Fatal("same-case repair failed recheck", err, fixed.Reason)
	}
	if d, ok := TrainingComparison(fixed); !ok || d.BriefingContentFailures[ids.problem] != [2]int{1, 0} ||
		d.EventDecisionFailures[ids.problem] != [2]int{1, 0} || d.missedRequiredCheck {
		t.Fatal("recovery changed the two measurements")
	}
	legacy := q
	legacy.FeedbackGate &^= evo.RequireIncorrectBriefing
	older, err := engine.Evaluate(ctx, legacy)
	if err != nil || strings.Contains(string(older.Evidence), "briefing_content") || VerifyRejectedSubject(legacy, score) ||
		baselineDigest(q) == baselineDigest(legacy) || engine.RestoreBaseline(ctx, &legacy, []evo.Candidate{old}) == nil {
		t.Fatal("content checks crossed the v3/v4 boundary", err)
	}
	for _, gate := range []evo.FeedbackGate{evo.RequireIncorrectBriefing, evo.RequireIncorrectBriefing | evo.RequireMissedAlert} {
		invalid := q
		invalid.FeedbackGate = gate
		if baselineDigest(invalid) != "" || engine.RestoreBaseline(ctx, &invalid, nil) == nil {
			t.Fatal("v4 without a repair requirement was allowed")
		}
	}
	for _, tc := range []struct {
		name                string
		change              func(*evidence)
		invalidTrainingPair bool
	}{
		{"removed from both arms", func(ev *evidence) {
			ev.Targeted.Baseline.BriefingContent, ev.Targeted.Candidate.BriefingContent = nil, nil
		}, true},
		{"partial", func(ev *evidence) { ev.Targeted.Candidate.BriefingContent[ids.problem] = "PP" }, true},
		{"double attribution", func(ev *evidence) { ev.Targeted.Baseline.BriefingContent[ids.problem] = "FPP" }, true},
		{"missing issue", func(ev *evidence) { ev.Targeted.Candidate.BriefingContent[ids.other] = "PPF" }, true},
		{"suppressed case", func(ev *evidence) { ev.Targeted.Baseline.BriefingContent[ids.quiet] = "PPF" }, false},
		{"hidden candidate", func(ev *evidence) { ev.Holdout.Candidate.BriefingContent = nil }, false},
		{"hidden baseline", func(ev *evidence) { ev.Holdout.Baseline.BriefingContent = nil }, false},
		{"claimed repair", func(ev *evidence) { ev.AgentSuite.Unrepaired = 0 }, false},
	} {
		var ev evidence
		if err := json.Unmarshal(score.Evidence, &ev); err != nil {
			t.Fatal(err)
		}
		tc.change(&ev)
		bad := score
		bad.Evidence, _ = json.Marshal(ev)
		peer := evo.Candidate{Version: q.CandidateVersion, Score: &bad}
		if _, ok := TrainingComparison(bad); tc.invalidTrainingPair && ok {
			t.Fatal("invalid training pair", tc.name)
		}
		req := next
		if VerifyRejectedSubject(q, bad) || VerifyAgentSuite(ctx, next, fixed, peer) ||
			engine.RestoreBaseline(ctx, &req, []evo.Candidate{peer}) == nil || req.BaselineProof != nil {
			t.Fatal("trusted altered evidence", tc.name)
		}
		req.BaselineProof = bad.Evidence
		if _, err := engine.TrainingFailures(ctx, req); err == nil {
			t.Fatal("altered proof reached synthesis", tc.name)
		}
	}
}

func TestBriefingContentNoLabelsOrDuplicateSchemaDiagnosis(t *testing.T) {
	ctx := t.Context()
	q, ids := briefingContentRequest(t)
	plan, err := prepareTraining(q)
	if err != nil {
		t.Fatal(err)
	}
	for i := range q.AgentSuite.Cases {
		c := &q.AgentSuite.Cases[i]
		if c.ID == plan.creator[ids.problem].ID {
			c.Grader, c.Answer = "json_schema", privateSchema
		}
	}
	s, err := (evo.AgentSuiteInput{OperationID: "schema", Cases: q.AgentSuite.Cases}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	q.AgentSuite = &s
	engine := ids.engine("fixed")
	rows, err := engine.TrainingFailures(ctx, q)
	if err != nil || len(rows) != 3 {
		t.Fatal("missing failed event observations", err)
	}
	for _, row := range rows {
		for _, private := range []string{"private", ids.hidden, "internal-", "JSON schema", "publish", "suppress", "Final answer"} {
			if strings.Contains(string(row), private) {
				t.Fatal("unexpected label or oracle in diagnosis", private)
			}
		}
		count := "0"
		if strings.Contains(string(row), ids.problem) {
			count = "2" // two malformed bodies, one missed decision
		}
		if !strings.Contains(string(row), " Briefing content mismatched in "+count+"/3 trials.") {
			t.Fatal("missing uniform event diagnosis")
		}
	}
	score, err := engine.Evaluate(ctx, q)
	var ev evidence
	if err != nil || !VerifyRejectedSubject(q, score) || json.Unmarshal(score.Evidence, &ev) != nil ||
		ev.Targeted.Baseline.Schemas[ids.problem] != "FFF" || ev.Targeted.Baseline.BriefingContent[ids.problem] != "PFF" ||
		strings.Contains(string(score.Evidence), "private") {
		t.Fatal("schema evidence mixed with the missed decision", err)
	}
	if d, ok := TrainingComparison(score); !ok || d.BriefingContentFailures[ids.problem] != [2]int{2, 3} || len(d.JSONSchemaFailures) != 0 {
		t.Fatal("schema diagnosed twice")
	}
	ev.Targeted.Baseline.BriefingContent[ids.problem] = "PPF"
	score.Evidence, _ = json.Marshal(ev)
	if _, ok := TrainingComparison(score); ok || VerifyRejectedSubject(q, score) {
		t.Fatal("incompatible schema and content receipts")
	}
}
