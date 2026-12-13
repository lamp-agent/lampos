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

const privateSchema = `{"type":"object","properties":{"private_field":{"type":"string"}},"required":["private_field"],"additionalProperties":false}`

func TestSchemaObservationsRequireAnIndependentBinaryCriterion(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   eval.TrialStatus
		criteria map[string]float64
		want     string
	}{
		{"matched", eval.TrialPassed, map[string]float64{"json_schema": 1, "outcome": 1}, "P"},
		{"miss", eval.TrialFailed, map[string]float64{"json_schema": 0, "outcome": 0}, "F"},
		{"another check failed", eval.TrialFailed, map[string]float64{"json_schema": 1, "outcome": 1}, "P"},
		{"only outcome", eval.TrialPassed, map[string]float64{"outcome": 1}, ""},
		{"only schema", eval.TrialPassed, map[string]float64{"json_schema": 1}, ""},
		{"missing zero outcome", eval.TrialFailed, map[string]float64{"json_schema": 0}, ""},
		{"contradictory pass", eval.TrialFailed, map[string]float64{"json_schema": 1, "outcome": 0}, ""},
		{"contradictory miss", eval.TrialFailed, map[string]float64{"json_schema": 0, "outcome": 1}, ""},
		{"false pass", eval.TrialPassed, map[string]float64{"json_schema": 0, "outcome": 0}, ""},
		{"fraction", eval.TrialFailed, map[string]float64{"json_schema": 0.5, "outcome": 0.5}, ""},
		{"incomplete", "", map[string]float64{"json_schema": 1, "outcome": 1}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checks := trialChecks{Schemas: checkResults{"case": ""}}
			if checks.record("case", 2, tc.status, tc.criteria) ||
				checks.record("case", 1, tc.status, tc.criteria) != (tc.want != "") || checks.Schemas["case"] != tc.want {
				t.Fatal("invalid schema observation accepted or wrong ordinal")
			}
		})
	}
	if (trialChecks{}).record("case", 1, eval.TrialPassed, map[string]float64{"json_schema": 1, "outcome": 1}) {
		t.Fatal("accepted unsolicited schema evidence")
	}
	oracle, _ := json.Marshal(map[string]any{"invariants": map[string]any{"json_schema": privateSchema, "fixture_calls": 1}})
	checks, err := requiredChecks(suite{{ID: "case", Category: "harvested", Grader: "trajectory",
		Input: json.RawMessage(`{"tool_fixtures":[{"turn":1,"name":"orders","arguments":"{}","result":"{}"}]}`), Expected: oracle}})
	if err != nil || !checks.record("case", 1, eval.TrialFailed, map[string]float64{"fixture_calls": 0, "json_schema": 1, "outcome": 1}) ||
		!checks.record("case", 2, eval.TrialFailed, map[string]float64{"fixture_calls": 1, "json_schema": 0, "outcome": 0}) ||
		checks.Schemas["case"] != "PF" || checks.Fixtures["case"] != "FP" {
		t.Fatal("tool evidence displaced schema evidence", err)
	}
	for _, raw := range []string{`null`, `{}`, `"{}"`, `""`} {
		_, err := requiredChecks(suite{{ID: "case", Category: "harvested", Grader: "trajectory", Input: json.RawMessage(`{}`),
			Expected: json.RawMessage(`{"invariants":{"json_schema":` + raw + `}}`)}})
		if err == nil {
			t.Fatal("invalid schema silently removed from required checks")
		}
	}
}

func schemaRequest(t *testing.T, intermediate bool) evo.ArenaRequest {
	t.Helper()
	q := suiteRequest(t)
	for i := range q.AgentSuite.Cases {
		c := &q.AgentSuite.Cases[i]
		c.Grader, c.Answer, c.Correction, c.MustPass = "json_schema", privateSchema, "", false
		if intermediate {
			c.Followups = []string{"final answer"}
			c.TurnChecks = []evo.AgentTurnCheck{{Turn: 1, Grader: "json_schema", Answer: privateSchema}}
		}
	}
	s, err := (evo.AgentSuiteInput{OperationID: "schemas", Cases: q.AgentSuite.Cases}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	q.AgentSuite = &s
	return q
}

// Drive the real Arena, trajectory grader and controls. Only the Agent's
// response is synthetic. In a multi-turn episode only the first answer varies.
func schemaEngine(miss string) *Engine {
	return New(func(_ context.Context, _ api.Scope, target eval.AgentTarget, _ json.RawMessage) (eval.EpisodeDriver, error) {
		d := controlDriver(target, "")
		return episodeFunc(func(ctx context.Context, job eval.EpisodeRequest) (eval.EpisodeResult, error) {
			r, err := d.RunEpisode(ctx, job)
			if !strings.HasPrefix(job.CaseID, "suite-") {
				return r, err
			}
			if strings.Contains(string(job.Input), "private_field") || strings.Contains(string(job.Input), "json_schema") {
				return r, api.ErrInvalid
			}
			const valid = `{"private_field":"good"}`
			answer := valid
			if target.AgentVersion == 1 || job.CaseID == miss && job.Trial == 2 {
				answer = `{"private_field":0}`
			}
			if strings.Contains(string(job.Input), "capture_turns") {
				r.IntermediateAnswers = []string{answer}
				answer = valid
			}
			r.Output, _ = json.Marshal(answer)
			return r, err
		}), nil
	})
}

func TestJSONSchemaVetoAndPrivateTrainingFeedback(t *testing.T) {
	ctx, q := t.Context(), schemaRequest(t, false)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil {
		t.Fatal(err)
	}
	target, hidden := plan.targeted[0].ID, plan.holdout[0].ID
	for _, miss := range []string{target, hidden} {
		score, err := schemaEngine(miss).Evaluate(ctx, q)
		if err != nil || score.Verdict != evo.Rejected || !strings.Contains(score.Reason, "required JSON schemas not matched") ||
			score.TargetedCandidate <= score.TargetedBaseline {
			t.Fatal("aggregate gain hid a single schema miss", err, score.Reason)
		}
		d, ok := TrainingComparison(score)
		if !ok || len(d.JSONSchemaFailures) != len(plan.targeted) {
			t.Fatal("lost per-sample schema counts")
		}
		if _, leaked := d.JSONSchemaFailures[hidden]; leaked {
			t.Fatal("held-out results reached feedback")
		}
		front := TrainingFeedback([]evo.Candidate{{Ordinal: 1, Version: q.CandidateVersion, Score: &score}})
		if miss == hidden {
			if HasPassingHoldout(score) || len(front) != 1 || d.JSONSchemaFailures[target] != [2]int{3, 0} {
				t.Fatal("holdout must veto rollout without changing training")
			}
		} else if len(front) != 0 || d.JSONSchemaFailures[target] != [2]int{3, 1} {
			t.Fatal("wrong targeted schema counts or eligible parent")
		}
		var ev evidence
		if err := json.Unmarshal(score.Evidence, &ev); err != nil {
			t.Fatal(err)
		}
		ev.Failures = nil
		score.Verdict, score.Reason = evo.Passed, ""
		score.Evidence, _ = json.Marshal(ev)
		if VerifyAgentSuite(ctx, q, score) {
			t.Fatal("forged verdict overrode a required schema")
		}
	}
	e := schemaEngine("")
	hints, err := e.TrainingFailures(ctx, q)
	if err != nil || len(hints) != len(plan.targeted) {
		t.Fatal("missing diagnoses", err)
	}
	score, err := e.Evaluate(ctx, q)
	if err != nil || !VerifyAgentSuite(ctx, q, score) {
		t.Fatal("valid schema receipt rejected", err, score.Reason)
	}
	raw, _ := json.Marshal([]any{hints, score})
	if strings.Contains(string(raw), "private_field") || strings.Contains(string(raw), plan.creator[hidden].Prompt) ||
		!strings.Contains(string(raw), "Final JSON schema mismatched in 3/3") || !strings.Contains(string(raw), "json_schema_checks") {
		t.Fatal("missing schema feedback or leaked oracle")
	}
}

func TestJSONSchemaEvidenceOnTakeover(t *testing.T) {
	ctx, q := t.Context(), schemaRequest(t, false)
	e := schemaEngine("")
	score, err := e.Evaluate(ctx, q)
	if err != nil || !VerifyAgentSuite(ctx, q, score) {
		t.Fatal(err, score.Reason)
	}
	restore := func(q evo.ArenaRequest, s evo.Scorecard) bool {
		return e.RestoreBaseline(ctx, &q, []evo.Candidate{{Version: q.CandidateVersion, Score: &s}}) == nil && len(q.BaselineProof) > 0
	}
	if !restore(q, score) {
		t.Fatal("complete schema receipts not restored")
	}
	plan, err := prepareTrials(ctx, q, false)
	if err != nil {
		t.Fatal(err)
	}
	id, hidden := plan.targeted[0].ID, plan.holdout[0].ID
	for _, tc := range []struct {
		name                     string
		edit                     func(*evidence)
		badBaseline, badTraining bool
	}{
		{"baseline missing", func(ev *evidence) { ev.Targeted.Baseline.Schemas = nil }, true, true},
		{"candidate missing", func(ev *evidence) { ev.Targeted.Candidate.Schemas = nil }, false, true},
		{"short", func(ev *evidence) { ev.Targeted.Candidate.Schemas[id] = "PP" }, false, true},
		{"invalid mark", func(ev *evidence) { ev.Targeted.Baseline.Schemas[id] = "FF?" }, true, true},
		{"unreported miss", func(ev *evidence) { ev.Targeted.Candidate.Schemas[id] = "PFP" }, false, true},
		{"wrong split", func(ev *evidence) { ev.Targeted.Baseline.Schemas[hidden] = "PPP" }, true, true},
		{"holdout missing", func(ev *evidence) { ev.Holdout.Candidate.Schemas = nil }, false, false},
		{"both holdouts missing", func(ev *evidence) { ev.Holdout.Candidate.Schemas, ev.Holdout.Baseline.Schemas = nil, nil }, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ev evidence
			if err := json.Unmarshal(score.Evidence, &ev); err != nil {
				t.Fatal(err)
			}
			tc.edit(&ev)
			bad := score
			bad.Evidence, _ = json.Marshal(ev)
			_, validTraining := TrainingComparison(bad)
			if VerifyAgentSuite(ctx, q, bad) || tc.badBaseline && restore(q, bad) || validTraining == tc.badTraining {
				t.Fatal("authoritative matrix not enforced or holdout used in training")
			}
		})
	}
	// A changed holdout oracle preserves the split. Relabelling the suite
	// digest cannot bind the old measured dataset to this new requirement.
	rows := append([]evo.AgentSuiteCase(nil), q.AgentSuite.Cases...)
	for i := range rows {
		if rows[i].ID == plan.creator[hidden].ID {
			rows[i].Answer = strings.ReplaceAll(rows[i].Answer, "private_field", "different_field")
		}
	}
	suite, err := (evo.AgentSuiteInput{OperationID: "revised", Cases: rows}).Normalized()
	if err != nil || suite.Digest == q.AgentSuite.Digest {
		t.Fatal("changed schema not bound to suite digest", err)
	}
	var ev evidence
	if err := json.Unmarshal(score.Evidence, &ev); err != nil {
		t.Fatal(err)
	}
	q.AgentSuite, ev.AgentSuite.Digest = &suite, suite.Digest
	score.Evidence, _ = json.Marshal(ev)
	if VerifyAgentSuite(ctx, q, score) || restore(q, score) {
		t.Fatal("reused receipts against a changed hidden schema")
	}
}

func TestIntermediateAndFinalJSONSchemaFailuresAreIndependent(t *testing.T) {
	ctx, q := t.Context(), schemaRequest(t, true)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil {
		t.Fatal(err)
	}
	id := plan.targeted[0].ID
	e := schemaEngine(id)
	hints, err := e.TrainingFailures(ctx, q)
	if err != nil || len(hints) == 0 || !strings.Contains(string(hints[0]), "Turn 1 failed 3/3") ||
		!strings.Contains(string(hints[0]), "Final JSON schema mismatched in 0/3") || strings.Contains(string(hints[0]), "private_field") {
		t.Fatal("wrong training diagnosis", err)
	}
	score, err := e.Evaluate(ctx, q)
	d, ok := TrainingComparison(score)
	final, measured := d.JSONSchemaFailures[id]
	if err != nil || !ok || !measured || score.Verdict != evo.Rejected || final != [2]int{0, 0} ||
		d.TurnFailures[id][1] != [2]int{3, 1} || !strings.Contains(score.Reason, "required intermediate answers") ||
		strings.Contains(score.Reason, "required JSON schemas") {
		t.Fatal("mixed intermediate and final schema evidence", err, score.Reason)
	}
}

func TestTakeoverRequiresExplicitZeroMeasurements(t *testing.T) {
	ctx, q := t.Context(), schemaRequest(t, false)
	bind := schemaEngine("").bind
	e := New(func(ctx context.Context, owner api.Scope, target eval.AgentTarget, bp json.RawMessage) (eval.EpisodeDriver, error) {
		d, err := bind(ctx, owner, target, bp)
		if err != nil {
			return nil, err
		}
		return episodeFunc(func(ctx context.Context, job eval.EpisodeRequest) (eval.EpisodeResult, error) {
			r, err := d.RunEpisode(ctx, job)
			r.Metrics.PromptTokens, r.Metrics.CompletionTokens = new(int64), new(int64)
			return r, err
		}), nil
	})
	score, err := e.Evaluate(ctx, q)
	if err != nil || score.TargetedBaseline != 0 || score.CandidateTokens != 0 || !VerifyAgentSuite(ctx, q, score) {
		t.Fatal("zero-usage trials with all-failing baseline must be valid", err, score.Reason)
	}
	siblings := []evo.Candidate{{Version: q.CandidateVersion, Score: &score}}
	if err := e.RestoreBaseline(ctx, &q, siblings); err != nil || len(q.BaselineProof) == 0 {
		t.Fatal("explicit zero baseline was discarded", err)
	}
	for _, field := range []string{"tokens", "pass_hat_k"} {
		for _, group := range []string{"targeted", "holdout"} {
			for _, edit := range []string{"omit", "null"} {
				t.Run(group+"/"+field+"/"+edit, func(t *testing.T) {
					var raw map[string]any
					if err := json.Unmarshal(score.Evidence, &raw); err != nil {
						t.Fatal(err)
					}
					base := raw[group].(map[string]any)["baseline"].(map[string]any)
					if base[field] != float64(0) {
						t.Fatal("expected explicit zero baseline measurement")
					}
					if edit == "omit" {
						delete(base, field)
					} else {
						base[field] = nil
					}
					bad, resumed := score, q
					bad.Evidence, _ = json.Marshal(raw)
					rows := []evo.Candidate{{Version: q.CandidateVersion, Score: &bad}}
					restoreErr := e.RestoreBaseline(ctx, &resumed, rows)
					if VerifyAgentSuite(ctx, q, bad) || restoreErr == nil || resumed.BaselineProof != nil {
						t.Fatal("incomplete baseline authorized rollout or restored after takeover")
					}
				})
			}
		}
	}
}
