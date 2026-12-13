package evolution

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func turnCheckPublication() AgentSuiteInput {
	return AgentSuiteInput{OperationID: "publish", Cases: []AgentSuiteCase{{
		ID: "delivery", Prompt: "Find order 42.", Followups: []string{"What changed?", "What day?", "Confirm."},
		TurnChecks: []AgentTurnCheck{
			{Turn: 1, Answer: "private intermediate"},
			{Turn: 2, Answer: "private.*literal", Grader: "contains"},
			{Turn: 3, Answer: `{"private":9007199254740993}`, Grader: "json_equal"},
		},
		Answer: "private final", Correction: "private hint",
	}}}
}

func TestAgentTurnCheckValidation(t *testing.T) {
	for _, change := range []func(*AgentSuiteCase){
		func(c *AgentSuiteCase) { c.TurnChecks = []AgentTurnCheck{} },
		func(c *AgentSuiteCase) { c.TurnChecks[0].Turn = 0 },
		func(c *AgentSuiteCase) { c.TurnChecks[1].Turn = 1 },
		func(c *AgentSuiteCase) { c.TurnChecks[2].Turn = 4 },
		func(c *AgentSuiteCase) { c.TurnChecks = []AgentTurnCheck{c.TurnChecks[2], c.TurnChecks[0]} },
		func(c *AgentSuiteCase) { c.TurnChecks = append(c.TurnChecks, AgentTurnCheck{Turn: 4, Answer: "x"}) },
		func(c *AgentSuiteCase) { c.Followups = nil; c.TurnChecks = c.TurnChecks[:1] },
		func(c *AgentSuiteCase) { c.Followups = c.Followups[:1]; c.TurnChecks = c.TurnChecks[1:2] },
		func(c *AgentSuiteCase) { c.TurnChecks[0].Grader = "judge" },
		func(c *AgentSuiteCase) { c.TurnChecks[0].Answer = " \n" },
		func(c *AgentSuiteCase) { c.TurnChecks[0].Answer = "bad\x00answer" },
		func(c *AgentSuiteCase) { c.TurnChecks[0].Answer = "bad\xffanswer" },
		func(c *AgentSuiteCase) { c.TurnChecks[0].Answer = strings.Repeat("字", 1366) },
		func(c *AgentSuiteCase) { c.TurnChecks[1].Answer = strings.Repeat(".", 2049) },
		func(c *AgentSuiteCase) { c.TurnChecks[2].Answer = `{"bad":` },
	} {
		in := turnCheckPublication()
		change(&in.Cases[0])
		if _, err := in.Normalized(); err == nil {
			t.Fatal("invalid intermediate assertion was accepted")
		}
	}
	in := turnCheckPublication()
	in.Cases[0].TurnChecks = []AgentTurnCheck{{Turn: 1, Answer: strings.Repeat("a", 4096)}, {Turn: 3, Answer: strings.Repeat(".", 2048), Grader: "contains"}}
	if _, err := in.Normalized(); err != nil {
		t.Fatal("a sparse subset of intermediate replies is allowed", err)
	}
}

func TestAgentTurnCheckWireAndDigest(t *testing.T) {
	for _, value := range []string{
		`[]`, `null`, `{}`, `[null]`,
		`[{"turn":1,"answer":"one"}],"turn_checks":[{"turn":2,"answer":"two"}]`,
		`[{"turn":1,"answer":"one","answer":"two"}]`,
		`[{"turn":1,"\u0074urn":2,"answer":"one"}]`,
		`[{"turn":1.5,"answer":"one"}]`, `[{"turn":1,"answer":null}]`,
		`[{"turn":1,"answer":"a","grader":null}]`,
		`[{"turn":1,"answer":"a","grader":"exact","grader":"contains"}]`,
		`[{"turn":1,"answer":"a","unknown":true}]`,
		`[{"turn":1,"answer":"\ud800"}]`,
	} {
		raw := `{"operation_id":"publish","expected_version":0,"cases":[{"id":"q","prompt":"Q","answer":"A","followups":["more","again"],"turn_checks":` + value + `}]}`
		var request AgentSuiteInput
		if json.Unmarshal([]byte(raw), &request) == nil {
			t.Fatalf("ambiguous wire assertion accepted: %s", value)
		}
	}
	in := turnCheckPublication()
	request, _ := json.Marshal(in)
	var parsed AgentSuiteInput
	if err := json.Unmarshal(request, &parsed); err != nil {
		t.Fatal(err)
	}
	s, err := parsed.Normalized()
	if err != nil || len(s.Cases[0].TurnChecks) != 3 || s.Cases[0].TurnChecks[0].Grader != "exact" ||
		parsed.Cases[0].TurnChecks[0].Grader != "" {
		t.Fatal("publication failed or modified the input", err)
	}
	parsed.Cases[0].TurnChecks[0].Grader = "exact"
	if replay, err := parsed.Normalized(); err != nil || replay.Digest != s.Digest {
		t.Fatal("equivalent grading changed the digest")
	}
	parsed.Cases[0].TurnChecks[0].Answer = "replacement"
	if changed, err := parsed.Normalized(); err != nil || changed.Digest == s.Digest || s.Validate() != nil {
		t.Fatal("digest did not bind the assertion or mutable input escaped")
	}
	s.Cases[0].TurnChecks[1].Turn = 3
	if _, err := s.TargetedCases(); err == nil {
		t.Fatal("accepted a tampered assertion")
	}
	// A suite with tools but no intermediate checks predates this field.
	legacy := `[{"id":"q","prompt":"Q","followups":["then"],"tool_calls":[{"turn":1,"name":"lookup","arguments":"{}","result":"{}"}],"answer":"A","grader":"exact","priority":1}]`
	var rows []AgentSuiteCase
	if json.Unmarshal([]byte(legacy), &rows) != nil {
		t.Fatal("legacy fixture")
	}
	old, err := (AgentSuiteInput{OperationID: "publish", Cases: rows}).Normalized()
	if err != nil || old.Digest != fmt.Sprintf("%x", sha256.Sum256([]byte(legacy))) {
		t.Fatal("legacy suite digest changed", err)
	}
	raw, err := old.TargetedCases()
	if err != nil || strings.Contains(string(raw[0]), "capture_turns") || strings.Contains(string(raw[0]), "turn_checks") {
		t.Fatal("legacy suite gained a new capture requirement")
	}
}

func TestAgentTurnCheckPrivateTrajectory(t *testing.T) {
	for _, withTools := range []bool{false, true} {
		in := turnCheckPublication()
		if withTools {
			in.Cases[0].ToolCalls = []AgentToolFixture{orderToolFixture()}
			in.Cases[0].MaxSteps = 16
		}
		duplicate := in.Cases[0]
		duplicate.ID, duplicate.TurnChecks = "duplicate", nil
		in.Cases = append(in.Cases, duplicate)
		s, err := in.Normalized()
		if err != nil || !s.DiagnosticOnly || s.HasIndependentHoldout() {
			t.Fatal("intermediate expectations manufactured a holdout", err)
		}
		want := slices.Clone(s.Cases[0].TurnChecks)
		// An omitted default in the loaded row must still compile identically.
		s.Cases[0].TurnChecks[0].Grader = ""
		raw, err := s.TargetedCases()
		if err != nil {
			t.Fatal(err)
		}
		var trial struct {
			Grader   string          `json:"grader"`
			Input    json.RawMessage `json:"input"`
			Expected struct {
				Answer     string `json:"answer"`
				Invariants struct {
					Checks []AgentTurnCheck `json:"turn_checks"`
					Count  int              `json:"fixture_calls"`
					Steps  int              `json:"max_steps"`
				} `json:"invariants"`
			} `json:"expected"`
		}
		if json.Unmarshal(raw[0], &trial) != nil || trial.Grader != "trajectory" ||
			trial.Expected.Answer != in.Cases[0].Answer || !slices.Equal(trial.Expected.Invariants.Checks, want) ||
			trial.Expected.Invariants.Count != len(in.Cases[0].ToolCalls) || trial.Expected.Invariants.Steps != in.Cases[0].MaxSteps ||
			strings.Contains(string(trial.Input), "private") || strings.Contains(string(trial.Input), "turn_checks") {
			t.Fatal("incorrect or unsafe trajectory")
		}
		var baseline struct {
			Input json.RawMessage `json:"input"`
		}
		if json.Unmarshal(raw[1], &baseline) != nil || strings.Contains(string(raw[1]), "capture_turns") ||
			strings.Replace(string(trial.Input), `"capture_turns":true,`, "", 1) != string(baseline.Input) {
			t.Fatal("capture flag must be the only change to trial input")
		}
		view, _ := json.Marshal(Lease{AgentSuite: &s, Campaign: Campaign{AgentSuite: &s.AgentSuiteRef}})
		if strings.Contains(string(view), "private") || strings.Contains(string(view), "turn_checks") {
			t.Fatal("public campaign exposed intermediate answer keys")
		}
	}
}

func TestTurnReportAndTrainingSummary(t *testing.T) {
	raw, _ := json.Marshal(AgentEvalCaseResult{CheckedTurns: []int{1, 3}, FailedTurns: []int{3}})
	if !strings.Contains(string(raw), `"checked_turns":[1,3]`) || !strings.Contains(string(raw), `"failed_turns":[3]`) {
		t.Fatal("incorrect check summary")
	}
	raw, _ = json.Marshal(AgentEvalCaseResult{})
	if strings.Contains(string(raw), "_turns") {
		t.Fatal("legacy report contains synthetic turn checks")
	}
	raw, _ = json.Marshal(TrainingSample{Index: 1, Before: 2, After: 1, TurnFailures: map[int][2]int{3: {2, 1}}})
	if !strings.Contains(string(raw), `"turn_failures":{"3":[2,1]}`) {
		t.Fatal("missing training counts")
	}
}
