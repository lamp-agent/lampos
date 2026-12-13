package evolution

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestAgentSuiteNormalizationAndDigest(t *testing.T) {
	in := AgentSuiteInput{OperationID: "publish", ExpectedVersion: 4, Cases: []AgentSuiteCase{{ID: "task", Prompt: "请列出需要审核的文件", Answer: "review.md", MustPass: true}}}
	s, err := in.Normalized()
	if err != nil || s.Validate() != nil || s.Version != 5 || s.CaseCount != 1 || s.Cases[0].Priority != 1 || s.Cases[0].Grader != "exact" || len(s.Digest) != 64 {
		t.Fatal("normalization", s, err)
	}
	in.Cases[0].Grader, in.Cases[0].Priority = "exact", 1
	in.OperationID = "retry"
	again, err := in.Normalized()
	if err != nil || again.Digest != s.Digest {
		t.Fatal("same grading semantics changed digest")
	}
	raw, err := json.Marshal(Lease{AgentSuite: &s, Campaign: Campaign{AgentSuite: &s.AgentSuiteRef}})
	if err != nil || strings.Contains(string(raw), "review.md") || !strings.Contains(string(raw), s.Digest) {
		t.Fatal("lease exposed private cases or lost public pin", err)
	}
	s.Cases[0].MustPass = false
	if _, err := s.TargetedCases(); err == nil {
		t.Fatal("altered grading constraints were accepted")
	}
}

func TestCreatorSuiteMetadataAndFrozenFeedbackCount(t *testing.T) {
	in := AgentSuiteInput{OperationID: "v1", Cases: []AgentSuiteCase{
		{ID: "a", Prompt: "Review order", Followups: []string{"Which day?"}, Answer: "private-oracle"},
		{ID: "b", Prompt: " REVIEW    ORDER ", Followups: []string{"Which DAY?"}, Answer: "another-oracle"},
	}}
	for _, item := range []struct {
		change     string
		diagnostic bool
		feedback   int
	}{
		{"Which DAY?", true, 0}, {"Which city?", false, 12},
	} {
		in.Cases[1].Followups[0] = item.change
		suite, err := in.Normalized()
		if err != nil || suite.DiagnosticOnly != item.diagnostic || suite.HasIndependentHoldout() == item.diagnostic {
			t.Fatal("inconsistent holdout partition", err)
		}
		raw, err := json.Marshal(Campaign{AgentSuite: &suite.AgentSuiteRef, BusinessFeedbackCount: item.feedback})
		var view struct {
			Feedback *int `json:"business_feedback_count"`
			Suite    struct {
				Diagnostic *bool `json:"diagnostic_only"`
			} `json:"agent_suite"`
		}
		if err != nil || json.Unmarshal(raw, &view) != nil || view.Feedback == nil || *view.Feedback != item.feedback ||
			view.Suite.Diagnostic == nil || *view.Suite.Diagnostic != item.diagnostic || strings.Contains(string(raw), "oracle") {
			t.Fatal("missing or private creator fields", err)
		}
	}
}

func TestAgentSuiteRejectsAmbiguousOrUnsafeCases(t *testing.T) {
	row := AgentSuiteCase{ID: "test", Prompt: "prompt", Answer: "answer"}
	for _, mutate := range []func(*AgentSuiteInput){
		func(in *AgentSuiteInput) { in.OperationID = " " },
		func(in *AgentSuiteInput) { in.ExpectedVersion = -1 },
		func(in *AgentSuiteInput) { in.Cases = nil },
		func(in *AgentSuiteInput) { in.Cases = append(in.Cases, row) },
		func(in *AgentSuiteInput) { in.Cases[0].ID = "hidden case" },
		func(in *AgentSuiteInput) { in.Cases[0].Grader = "script" },
		func(in *AgentSuiteInput) { in.Cases[0].Grader = "rubric" },
		func(in *AgentSuiteInput) { in.Cases[0].Grader = "json_equal" },
		func(in *AgentSuiteInput) { in.Cases[0].MaxSteps = 129 },
		func(in *AgentSuiteInput) { in.Cases[0].Priority = 6 },
		func(in *AgentSuiteInput) { in.Cases[0].Correction = strings.Repeat("x", 1025) },
		func(in *AgentSuiteInput) { in.Cases[0].Followups = []string{"ok", " "} },
		func(in *AgentSuiteInput) { in.Cases[0].Followups = []string{"1", "2", "3", "4"} },
		func(in *AgentSuiteInput) { in.Cases[0].Followups = []string{strings.Repeat("字", 342)} },
		func(in *AgentSuiteInput) { in.Cases[0].Answer = "\x00" },
		func(in *AgentSuiteInput) { in.Cases[0].Prompt = strings.Repeat("字", 1400) },
		func(in *AgentSuiteInput) {
			for i := range MaxAgentSuiteCases {
				in.Cases = append(in.Cases, AgentSuiteCase{ID: fmt.Sprint(i), Prompt: "q", Answer: "a"})
			}
		},
	} {
		in := AgentSuiteInput{OperationID: "publish", Cases: []AgentSuiteCase{row}}
		mutate(&in)
		if _, err := in.Normalized(); err == nil {
			t.Fatal("invalid suite accepted", in)
		}
	}
}

func TestSuitePinsOnlyTheUserFollowupsInTrialInput(t *testing.T) {
	in := AgentSuiteInput{OperationID: "test", Cases: []AgentSuiteCase{{ID: "shipping", Prompt: "Parcel #7", Followups: []string{"What changed?", "When?"}, Answer: "private-answer", Correction: "training-only"}}}
	suite, err := in.Normalized()
	if err != nil {
		t.Fatal(err)
	}
	in.Cases[0].Followups[0] = "new"
	changed, err := in.Normalized()
	if err != nil || changed.Digest == suite.Digest {
		t.Fatal("unbound followups")
	}
	raw, err := suite.TargetedCases()
	if err != nil {
		t.Fatal(err)
	}
	var envelope struct {
		Input json.RawMessage `json:"input"`
	}
	if json.Unmarshal(raw[0], &envelope) != nil || string(envelope.Input) != `{"followups":["What changed?","When?"],"prompt":"Parcel #7","scenario":"harvested"}` {
		t.Fatalf("unexpected trial context %s", envelope.Input)
	}
}

func TestSuitePublicationRequiresUniqueExactFieldNames(t *testing.T) {
	const request = `{"operation_id":"publish","expected_version":0,"cases":[{"id":"a","prompt":"Q","answer":"{\"A\":0,\"a\":1}","grader":"json_equal","must_pass":true,"max_steps":2}]}`
	var parsed AgentSuiteInput
	if err := json.Unmarshal([]byte(request), &parsed); err != nil {
		t.Fatal(err)
	}
	if _, err := parsed.Normalized(); err != nil {
		t.Fatal("case-sensitive JSON answer keys must remain distinct", err)
	}
	for _, pair := range [][2]string{
		{`"operation_id"`, `"Operation_ID"`},
		{`"expected_version"`, `"expected_version":3,"expected_version"`},
		{`"cases"`, `"cases":[],"cases"`},
		{`"prompt"`, `"PROMPT"`},
		{`"must_pass":true`, `"must_pass":true,"must_pass":false`},
		{`"must_pass":true`, `"must_pass":true,"MuSt_Pass":false`},
		{`"must_pass":true`, `"must_pass":true,"mu\u017ft_pass":false`},
		{`"max_steps":2`, `"max_steps":2,"\u006dax_steps":0`},
	} {
		raw := strings.Replace(request, pair[0], pair[1], 1)
		if !json.Valid([]byte(raw)) || json.Unmarshal([]byte(raw), &parsed) == nil {
			t.Errorf("ambiguous grading request accepted: %s", raw)
		}
	}
}

func TestSuiteJSONEqualRejectsAmbiguousOracles(t *testing.T) {
	for _, invalid := range []string{
		`{"count":0,"count":1}`,
		`[{"x":1,"\u0078":2}]`,
		`"\ud800"`,
		strings.Repeat("[", 33) + "0" + strings.Repeat("]", 33),
	} {
		for _, middle := range []bool{false, true} {
			row := AgentSuiteCase{ID: "q", Prompt: "Q", Grader: "json_equal", Answer: invalid}
			if middle {
				row.Answer = `{"ok":true}`
				row.Followups = []string{"confirm"}
				row.TurnChecks = []AgentTurnCheck{{Turn: 1, Grader: "json_equal", Answer: invalid}}
			}
			in := AgentSuiteInput{OperationID: "publish", Cases: []AgentSuiteCase{row}}
			if _, err := in.Normalized(); err == nil {
				t.Errorf("published ambiguous JSON oracle (middle=%t): %s", middle, invalid)
			}
		}
	}
}

func TestEqualJSONNumbersRequiresBoundedNumberTokens(t *testing.T) {
	for _, n := range []json.Number{"", " 1", "1e1 ", "01", "+1", "NaN", "1e", `"1"`, "null", json.Number(strings.Repeat("9", 4097))} {
		if EqualJSONNumbers(n, n) || EqualJSONNumbers("1", n) || EqualJSONNumbers(n, "1") {
			t.Errorf("invalid decimal token of length %d accepted", len(n))
		}
	}
}
