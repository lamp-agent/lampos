package pipeline

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

func TestWorkerRequiresExactBriefingContentGate(t *testing.T) {
	suite := normalizedSuite(t, []wire.AgentSuiteCase{
		{ID: "a", Prompt: "Notify", EventPayload: `{"level":1}`, Answer: "Check"},
		{ID: "b", Prompt: "Notify", EventPayload: `{"level":2}`, Answer: "Urgent"},
	})
	reasons := map[string]int{"incorrect_briefing": 1, "incorrect_answer": 1, "false_negative": 1}
	want := wire.RequireIncorrectBriefing | wire.RequireBriefingRepair | wire.RequireMissedAlert | wire.RequireIncorrectAnswer
	for _, gate := range []wire.FeedbackGate{0, wire.ReviewedDecisions(reasons), wire.FeedbackRequirements(reasons),
		wire.FeedbackRepairs(reasons), want &^ wire.RequireBriefingRepair, want &^ wire.RequireIncorrectAnswer, want} {
		l := wire.Lease{Owner: api.Scope{TenantID: "tenant", UserID: "creator"}, Baseline: json.RawMessage(`{"version":1}`), AgentSuite: suite,
			Campaign: wire.Campaign{ID: "campaign", AgentID: "editor", BaselineVersion: 1, AgentSuite: &suite.AgentSuiteRef,
				BusinessFeedbackCount: 3, BusinessFeedbackReasons: reasons, FeedbackGate: gate,
				Policy: wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}}}}
		seen := false
		w := Worker{Store: &checkpointStore{}, Arena: trainingJudge{failures: func(q wire.ArenaRequest) []json.RawMessage {
			if q.FeedbackGate != want {
				t.Fatal("downgraded checks before baseline evaluation", q.FeedbackGate)
			}
			seen = true
			return nil
		}}}
		err := w.process(t.Context(), l)
		code := "invalid_business_feedback"
		if gate == want {
			code = "no_verified_target_cases"
		}
		if seen != (gate == want) || err == nil || !strings.Contains(err.Error(), code) {
			t.Fatal("unexpected training admission", gate, err)
		}
	}
}

func TestIterationBriefingContentUsesOnlyVisibleTrainingFailures(t *testing.T) {
	const base = `{"dataset_sha256":"private-set","trials":9,"k":3,"tokens":60,"p95_elapsed_ms":5,"pass_hat_k":0,
		"nonpassing_trials":[{"case_id":"private-body","trial":1,"status":"FAILED"},
			{"case_id":"private-body","trial":2,"status":"FAILED"},
			{"case_id":"private-alert","trial":1,"status":"FAILED"},
			{"case_id":"private-outside","trial":3,"status":"FAILED"}],
		"event_decision":{"private-body":"PFP","private-alert":"FPP","private-outside":"PPP"},
		"briefing_content":{"private-body":"FPP","private-alert":"PPP","private-outside":"PPF"}}`
	after := strings.Replace(base, `"private-body":"FPP"`, `"private-body":"PPP"`, 1)
	score := wire.Scorecard{Verdict: wire.Rejected, Reason: "private-reason", Evidence: json.RawMessage(
		`{"agent_suite":{"briefing_gate":192},"targeted":{"baseline":` + base + `,"candidate":` + after +
			`},"holdout":{"briefing_content":{"private-body":"FFF"}}}`)}
	out := iterationFeedback([]wire.Candidate{{Ordinal: 1, Version: 2, Score: &score}}, []string{"private-body", "private-alert"})
	if len(out) != 1 || out[0].Measurement == nil || len(out[0].Measurement.Samples) != 2 {
		t.Fatal("lost training event measurements")
	}
	rows := out[0].Measurement.Samples
	if rows[0].BriefingContentFailures == nil || *rows[0].BriefingContentFailures != [2]int{1, 0} ||
		rows[0].EventDecisionFailures == nil || *rows[0].EventDecisionFailures != [2]int{1, 1} ||
		rows[1].BriefingContentFailures == nil || *rows[1].BriefingContentFailures != [2]int{} {
		t.Fatal("mixed publication decisions and content failures")
	}
	raw, err := json.Marshal(out)
	if err != nil || strings.Contains(string(raw), "private-") || strings.Contains(string(raw), "briefing_gate") ||
		strings.Contains(string(raw), "final_answer_failures") || strings.Count(string(raw), "briefing_content_failures") != 2 {
		t.Fatal("exposed private, unrelated or unmeasured information")
	}
}
