package evolution

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestSyntheticEventNormalizationAndConversationIdentity(t *testing.T) {
	const raw = ` { "z":[{"n":1.00000000000001,"id":9007199254740993}], "a":"<empty>" }`
	const want = `{"a":"<empty>","z":[{"id":9007199254740993,"n":1.00000000000001}]}`
	limit := `{"a":"` + strings.Repeat("x", 4088) + `"}`
	if got, err := CanonicalEventPayload(limit); err != nil || got != limit {
		t.Fatal("rejected 4096 byte payload", err)
	}
	for _, v := range []string{"", "1", "null", "[]", `{"a":{"x":1,"\u0078":2}}`, `{"a":"\ud800"}`, `{} {}`, limit + " ", `{"a":` + strings.Repeat("[", 32) + "1" + strings.Repeat("]", 32) + "}"} {
		if _, err := CanonicalEventPayload(v); err == nil {
			t.Fatalf("accepted invalid event of %d bytes", len(v))
		}
	}
	a := AgentSuiteCase{ID: "quiet", Prompt: "  Assess alert ", EventPayload: raw, ExpectSuppressed: true}
	b := AgentSuiteCase{ID: "loud", Prompt: "assess   ALERT", EventPayload: want, Answer: "Private", Grader: "contains"}
	in := AgentSuiteInput{OperationID: "events", Cases: []AgentSuiteCase{a, b}}
	s, err := in.Normalized()
	if err != nil || !s.DiagnosticOnly || s.Cases[0].EventPayload != want || s.Cases[0].Grader != "exact" || a.ConversationKey() != b.ConversationKey() {
		t.Fatal("key order or oracle split one event into two conversations", err)
	}
	in.Cases[0].EventPayload = want
	same, err := in.Normalized()
	if err != nil || same.Digest != s.Digest {
		t.Fatal("key order changed version digest", err)
	}
	if (AgentSuiteCase{Prompt: a.Prompt, Followups: []string{want}}).ConversationKey() == a.ConversationKey() {
		t.Fatal("event collided with text follow-up")
	}
	s.Cases[1].EventPayload = strings.Replace(want, "9007199254740993", "9007199254740992", 1)
	if s.Validate() == nil || !s.HasIndependentHoldout() {
		t.Fatal("change to exact integer failed to invalidate pin")
	}
}

func TestSyntheticEventPublicationContract(t *testing.T) {
	const quiet = `"event_payload":"{}","expect_suppressed":true,"answer":""`
	for _, tc := range []struct {
		fields string
		ok     bool
	}{
		{quiet, true},
		{quiet + `,"grader":"exact"`, true},
		{`"event_payload":"{}","answer":"notification"`, true},
		{`"followups":[],"answer":"text"`, true},
		{`"event_payload":"","answer":"text"`, false},
		{`"event_payload":null,"answer":"text"`, false},
		{`"event_payload":"{}","expect_suppressed":true`, false},
		{`"event_payload":"{}","expect_suppressed":true,"answer":null`, false},
		{`"event_payload":"{}","expect_suppressed":true,"answer":" "`, false},
		{`"event_payload":"{}","answer":""`, false},
		{`"expect_suppressed":true,"answer":""`, false},
		{quiet + `,"followups":[]`, false},
		{quiet + `,"followups":["other"]`, false},
		{quiet + `,"tool_calls":[{"turn":1,"name":"lookup","arguments":"{}","result":"{}"}]`, false},
		{quiet + `,"turn_checks":[{"turn":1,"answer":"other"}]`, false},
		{quiet + `,"grader":"contains"`, false},
		{quiet + `,"grader":null`, false},
		{quiet + `,"event_payload":"{}"`, false},
		{quiet + `,"expect_suppressed":null`, false},
		{quiet + `,"answer":"new"`, false},
	} {
		var in AgentSuiteInput
		err := json.Unmarshal([]byte(`{"operation_id":"events","expected_version":0,"cases":[{"id":"one","prompt":"Alert?",`+tc.fields+`}]}`), &in)
		if err == nil {
			_, err = in.Normalized()
		}
		if (err == nil) != tc.ok {
			t.Fatalf("fields %s: %v", tc.fields, err)
		}
	}
}

func TestSyntheticEventsCompileOnlyMeasuredAssertions(t *testing.T) {
	cases := []AgentSuiteCase{
		{ID: "quiet", Prompt: "Alert?", EventPayload: `{"ok":true}`, ExpectSuppressed: true, MaxSteps: 3},
		{ID: "send", Prompt: "Alert?", EventPayload: `{"ok":false}`, Answer: "notice", Correction: "only owner"},
		{ID: "part", Prompt: "Alert?", EventPayload: `{"a":false}`, Answer: "A.*", Grader: "contains"},
		{ID: "json", Prompt: "Alert?", EventPayload: `{"a":true}`, Answer: `{"x":1}`, Grader: "json_equal"},
	}
	s, err := (AgentSuiteInput{OperationID: "compile", Cases: cases}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := s.TargetedCases()
	if err != nil || len(rows) != len(cases) {
		t.Fatal("compile", err)
	}
	for i, raw := range rows {
		var c struct {
			Input    map[string]string
			Expected map[string]json.RawMessage
			Grader   string
		}
		if json.Unmarshal(raw, &c) != nil || c.Grader != "trajectory" || len(c.Input) != 3 || c.Input["scenario"] != "harvested" || c.Input["prompt"] != cases[i].Prompt || c.Input["event_payload"] != cases[i].EventPayload {
			t.Fatalf("unexpected trial input for case %d", i)
		}
		var check struct {
			Decision string `json:"event_decision"`
			MaxSteps int    `json:"max_steps"`
		}
		if json.Unmarshal(c.Expected["invariants"], &check) != nil || !ValidEventDecision(check.Decision) || cases[i].ExpectSuppressed != (check.Decision == "suppress") || check.MaxSteps != cases[i].MaxSteps {
			t.Fatal("wrong event assertion", i)
		}
		switch i {
		case 0:
			if len(c.Expected) != 1 {
				t.Fatal("suppression carried a text oracle")
			}
		case 1:
			if string(c.Expected["answer"]) != `"notice"` {
				t.Fatal("missing text oracle")
			}
		case 2:
			if string(c.Expected["pattern"]) != `"A\\.\\*"` {
				t.Fatal("missing literal pattern")
			}
		case 3:
			if string(c.Expected["answer"]) != `{"x":1}` || string(c.Expected["parse_json"]) != "true" {
				t.Fatal("missing structured answer")
			}
		}
	}
	if ValidEventDecision("") || ValidEventDecision("SUPPRESS") || ValidEventDecision("unknown") {
		t.Fatal("accepted unmeasured decision")
	}
}
