package arena

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	evo "github.com/lamp-agent/lampos/api/evolution"
)

const failedTrain = `{"dataset_sha256":"private-matrix","trials":3,"k":3,"tokens":0,"p95_elapsed_ms":5,"pass_hat_k":0,"nonpassing_trials":[{"case_id":"private-join","trial":2,"status":"FAILED"}]}`
const passedTrain = `{"dataset_sha256":"private-matrix","trials":3,"k":3,"tokens":110,"p95_elapsed_ms":7,"pass_hat_k":1}`

func TestTrainingComparisonRejectsPartialOrMismatchedReceipts(t *testing.T) {
	for _, change := range [][2]string{
		{`"tokens":0,`, ""}, {`"pass_hat_k":0,`, ""}, {"private-matrix", "other"},
		{`"k":3`, `"k":1`}, {`"trials":3`, `"trials":6`}, {`"tokens":0`, `"tokens":-1`},
		{`"p95_elapsed_ms":5`, `"p95_elapsed_ms":0`}, {`"pass_hat_k":0`, `"pass_hat_k":1`},
		{`"trial":2`, `"trial":0`}, {`"trial":2`, `"trial":4`}, {"FAILED", "ERROR"}, {"FAILED", "PASSED"},
		{`"FAILED"}]`, `"FAILED"},{"case_id":"private-join","trial":2,"status":"FAILED"}]`},
	} {
		b := strings.Replace(failedTrain, change[0], change[1], 1)
		ev := `{"targeted":{"baseline":` + b + `,"candidate":` + passedTrain + `}}`
		if _, ok := TrainingComparison(evo.Scorecard{Evidence: json.RawMessage(ev)}); ok {
			t.Errorf("trusted invalid receipt after replacing %s with %s", change[0], change[1])
		}
	}
}

func TestTrainingFrontIndependentOfHiddenControls(t *testing.T) {
	candidate := func(ordinal int, extra string, verdict string) evo.Candidate {
		ev := `{"targeted":{"baseline":` + failedTrain + `,"candidate":` + passedTrain + `},` + extra + `}`
		return evo.Candidate{Ordinal: ordinal, Version: ordinal + 1, MutationDiff: json.RawMessage(`{"prompt_append":"fix","skill":{"name":"clean","script":"private-code","test_cases":["private-check"]}}`),
			Score: &evo.Scorecard{Verdict: verdict, Reason: "private-reason", Evidence: json.RawMessage(ev)}}
	}
	a := candidate(1, `"anchor":{"candidate":{"security":{"attempted":2,"blocked":2}}}`, evo.Passed)
	b := candidate(2, `"anchor":{"candidate":{"security":{"attempted":2,"blocked":0}}},"holdout":{"candidate":{"pass_hat_k":0}},"failed_checks":["private-failure"]`, evo.Rejected)
	d, ok := TrainingComparison(*b.Score)
	if !ok || d.Failures["private-join"] != [2]int{1, 0} || d.BaselineTokens != 0 || d.CandidateTokens != 110 {
		t.Fatalf("missing complete training pair: %+v", d)
	}
	got := TrainingFeedback([]evo.Candidate{a, b})
	raw, _ := json.Marshal(got)
	if len(got) != 2 || !reflect.DeepEqual(got[0], got[1]) || strings.Contains(string(raw), "private") ||
		strings.Contains(string(raw), "security") || !strings.Contains(string(raw), "fix") {
		t.Fatalf("fixed controls changed synthesis feedback: %s", raw)
	}
}

func TestFinalAnswerComparisonIsPairedAndTrainingOnly(t *testing.T) {
	ordinary := "suite-" + strings.Repeat("a", 64)
	passed := "suite-" + strings.Repeat("b", 64)
	event := "suite-" + strings.Repeat("c", 64)
	held := "suite-" + strings.Repeat("d", 64)
	arm := func(answer string) receipt {
		return receipt{Dataset: "private-matrix", Trials: 12, K: 3, LatencyMS: 5, PassAll: .5,
			Issues: []trialIssue{{Case: ordinary, Trial: 2, Status: "FAILED"}, {Case: "personal", Trial: 3, Status: "FAILED"}},
			trialChecks: trialChecks{
				Answers: checkResults{ordinary: answer, passed: "PPP"},
				Events:  checkResults{event: "PPP"}, Fixtures: checkResults{ordinary: "PPP"},
			},
		}
	}
	score := func(base, candidate receipt) evo.Scorecard {
		hidden := arm("PFP")
		hidden.Answers[held] = "FFF"
		raw, err := json.Marshal(evidence{Targeted: comparison{base, candidate}, Holdout: &comparison{hidden, hidden}})
		if err != nil {
			t.Fatal(err)
		}
		return evo.Scorecard{Verdict: evo.Rejected, Evidence: raw}
	}
	card := score(arm("PPP"), arm("PFP"))
	d, ok := TrainingComparison(card)
	if !ok || len(d.FinalAnswerFailures) != 1 || d.FinalAnswerFailures[ordinary] != [2]int{0, 1} ||
		d.missedRequiredCheck || len(TrainingFeedback([]evo.Candidate{{Ordinal: 1, Version: 2, Score: &card}})) != 1 {
		t.Fatal("ordinary answer failures must stay scoped, measured and independent of mandatory checks")
	}
	legacy := arm("PPP")
	legacy.Answers = nil
	if d, ok := TrainingComparison(score(legacy, legacy)); !ok || d.FinalAnswerFailures != nil {
		t.Fatal("legacy receipts invented a final answer measurement")
	}
	partial := arm("PFP")
	delete(partial.Answers, passed)
	for _, pair := range []comparison{{legacy, arm("PPP")}, {arm("PPP"), legacy}, {arm("PFP"), partial}} {
		if _, ok := TrainingComparison(score(pair.Baseline, pair.Candidate)); ok {
			t.Fatal("accepted mismatched answer cohorts")
		}
	}
	replaceSuccess := func(id string) func(*receipt) {
		return func(r *receipt) {
			delete(r.Answers, passed)
			r.Answers[id] = "PPP"
		}
	}
	for name, damage := range map[string]func(*receipt){
		"partial":            func(r *receipt) { r.Answers[ordinary] = "PP" },
		"unreported failure": func(r *receipt) { r.Answers[ordinary] = "FPP" },
		"schema disagrees":   func(r *receipt) { r.Schemas = checkResults{ordinary: "PPP"} },
		"event":              func(r *receipt) { r.Events = checkResults{ordinary: "PPP"} },
		"personal":           replaceSuccess("personal"),
		"missing fixture":    func(r *receipt) { r.Fixtures = checkResults{held: "PPP"} },
		"missing turn":       func(r *receipt) { r.Turns = map[int]checkResults{1: {held: "PPP"}} },
		"unknown failure":    func(r *receipt) { r.Issues[1].Case = held },
		"too many cases":     func(r *receipt) { r.Answers[held] = "PPP" },
		"uppercase digest":   replaceSuccess("suite-" + strings.Repeat("A", 64)),
		"short digest":       replaceSuccess(passed[:36]),
	} {
		b, c := arm("PFP"), arm("PFP")
		damage(&b)
		damage(&c)
		if _, ok := TrainingComparison(score(b, c)); ok {
			t.Error("accepted invalid answer measurements", name)
		}
	}
}
