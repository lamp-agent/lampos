package evolution

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func orderToolFixture() AgentToolFixture {
	return AgentToolFixture{Turn: 1, Name: "order_status", Arguments: `{"id":9007199254740993,"batch":[1,true,null]}`, Result: `{"ok":true}`}
}

func TestFixtureCallExactDecimalAndStructure(t *testing.T) {
	f := orderToolFixture()
	if !f.Matches(1, f.Name, ` { "batch":[1.0000,true,null], "id": 90071992547409930e-1 } `) ||
		f.Matches(2, f.Name, f.Arguments) || f.Matches(1, "order_Status", f.Arguments) {
		t.Fatal("wrong turn, tool or exact object comparison")
	}
	for _, other := range []string{
		`{"id":9007199254740992,"batch":[1,true,null]}`,
		`{"id":9007199254740993,"batch":[1.00000000000000001,true,null]}`,
		`{"id":9007199254740993,"batch":[1,true,null],"x":null}`,
		`{"id":9007199254740993,"batch":[true,1,null]}`,
		`{"id":9007199254740993,"batch":["1",true,null]}`,
		`{"id":1,"id":9007199254740993,"batch":[1,true,null]}`,
		`{"id":9007199254740993}`,
	} {
		if f.Matches(1, f.Name, other) {
			t.Fatalf("matched a different or ambiguous call: %s", other)
		}
	}
	for _, pair := range [][2]string{
		{`{"n":-0.0e+65}`, `{"n":0}`},
		{`{"n":-0.0012300}`, `{"n":-123E-005}`},
		{`{"n":1e1000000000000000000000}`, `{"n":10e999999999999999999999}`},
		{`{"\ud83d\ude80":"\u0000","a":"\\udbbb"}`, `{"a":"\\udbbb","🚀":"\u0000"}`},
		{`{"x":[{"a":0},{"a":"\"}:"}],"b":{"a":0}}`, `{"b":{"a":0},"x":[{"a":0},{"a":"\u0022}:"}]}`},
	} {
		f.Arguments = pair[0]
		if !f.Matches(1, f.Name, pair[1]) {
			t.Errorf("equivalent values: %q", pair)
		}
	}
}

func TestFixtureValidationBoundaries(t *testing.T) {
	f := orderToolFixture()
	nested := func(depth int) string {
		return `{"a":` + strings.Repeat("[", depth-1) + "true" + strings.Repeat("]", depth-1) + "}"
	}
	limit := f
	limit.Name = "_" + strings.Repeat("a", 63)
	limit.Arguments = `{"a":"` + strings.Repeat("a", 4096-8) + `"}`
	limit.Result = `{"s":"` + strings.Repeat("b", 8192-8) + `"}`
	deep := f
	deep.Arguments = nested(32)
	if ValidateToolFixtures(nil, 1) != nil || ValidateToolFixtures([]AgentToolFixture{limit, deep}, 1) != nil {
		t.Fatal("rejected valid boundary fixture")
	}
	for _, raw := range []string{
		"", `1`, `true`, `null`, `[]`, `"abc"`, `{}{}`, `{a:2}`, `{"x":01}`,
		`{"x":null,"x":1}`, `{"a":[{"k":"a","\u006b":"b"}]}`, `{"x":NaN}`,
		`{"":{},"":true}`, `{"a":1, "b":{"a":2}, "a":3}`, `{"\ud83d\ude80":true, "🚀":false}`,
		`{"s":"\udfff"}`, `{"s":"\ud801"}`, `{"\ud801\ud800":1}`, `{"x":"\udc00\udc00"}`,
		"{\"bad\":\"\xff\"}", nested(33),
	} {
		badArgs, badResult := f, f
		badArgs.Arguments, badResult.Result = raw, raw
		if ValidateToolFixtures([]AgentToolFixture{badArgs}, 1) == nil || ValidateToolFixtures([]AgentToolFixture{badResult}, 1) == nil {
			t.Fatalf("accepted malformed inner JSON %q", raw)
		}
	}
	for _, mutate := range []func(*AgentToolFixture){
		func(row *AgentToolFixture) { row.Turn = 0 },
		func(row *AgentToolFixture) { row.Turn = 2 },
		func(row *AgentToolFixture) { row.Name = "1tool" },
		func(row *AgentToolFixture) { row.Name = "foo.bar" },
		func(row *AgentToolFixture) { row.Name = limit.Name + "x" },
		func(row *AgentToolFixture) { row.Arguments = limit.Arguments + " " },
		func(row *AgentToolFixture) { row.Result = limit.Result + " " },
	} {
		row := f
		mutate(&row)
		if ValidateToolFixtures([]AgentToolFixture{row}, 1) == nil {
			t.Fatal("accepted invalid turn, name or size")
		}
	}
	maxCalls := make([]AgentToolFixture, 8)
	for i := range maxCalls {
		maxCalls[i] = f
		maxCalls[i].Turn = i/2 + 1
		maxCalls[i].Arguments = fmt.Sprintf(`{"v":%d}`, 1-i%2)
	}
	dup := f
	dup.Arguments = `{"batch":[1,true,null],"id":9007199254740993.0}`
	dup.Result = `{"alternative":true}`
	if ValidateToolFixtures(maxCalls, 4) != nil ||
		ValidateToolFixtures(append(slices.Clone(maxCalls), maxCalls[7]), 4) == nil ||
		ValidateToolFixtures([]AgentToolFixture{maxCalls[2], maxCalls[1]}, 4) == nil ||
		ValidateToolFixtures([]AgentToolFixture{f, dup}, 1) == nil ||
		ValidateToolFixtures([]AgentToolFixture{}, 1) == nil ||
		ValidateToolFixtures(nil, 5) == nil || ValidateToolFixtures(nil, 0) == nil {
		t.Fatal("ordering, cardinality or duplicate validation failed")
	}
}

func FuzzFixtureMatching(f *testing.F) {
	for _, seed := range []string{
		`{"a":[true,null,{}],"b":"\ud83d\ude80"}`, `{"x":"\\u0041"}`,
		`{"a":1e99,"b":-1.230e-5}`, `{"a":"\udfff"}`, `{"a":1,"a":2}`,
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		fixture := orderToolFixture()
		fixture.Arguments = raw
		valid := ValidateToolFixtures([]AgentToolFixture{fixture}, 1) == nil
		if fixture.Matches(1, fixture.Name, raw) != valid {
			t.Fatal("validation and runtime comparison disagree")
		}
		if valid {
			decoder := json.NewDecoder(strings.NewReader(raw))
			decoder.UseNumber()
			var object map[string]any
			if decoder.Decode(&object) != nil || object == nil {
				t.Fatal("accepted a non-object")
			}
			sorted, err := json.Marshal(object)
			if err != nil || len(sorted) <= 4096 && !fixture.Matches(1, fixture.Name, string(sorted)) {
				t.Fatal("object reordering changed matching")
			}
		}
	})
}

func TestToolFixtureWireAndLegacySuiteDigest(t *testing.T) {
	legacy := `[{"id":"q","prompt":"Q","answer":"A","grader":"exact","priority":1}]`
	input := AgentSuiteInput{OperationID: "publish", Cases: []AgentSuiteCase{{ID: "q", Prompt: "Q", Answer: "A"}}}
	suite, err := input.Normalized()
	if err != nil || suite.Digest != fmt.Sprintf("%x", sha256.Sum256([]byte(legacy))) {
		t.Fatal("tool-free suites must retain the original digest")
	}
	f := orderToolFixture()
	raw, _ := json.Marshal(f)
	for _, suffix := range []string{
		`"tool_calls":null`,
		`"expect_no_tool_calls":false`,
		`"expect_no_tool_calls":null`,
		`"expect_no_tool_calls":"true"`,
		`"expect_no_tool_calls":true,"EXPECT_NO_TOOL_CALLS":false`,
		`"expect_no_tool_calls":true,"expect_no_tool_calls":true`,
		`"expect_no_tool_calls":true,"tool_calls":[` + string(raw) + `]`,
		`"expect_no_tool_calls":true,"event_payload":"{}"`,
		`"tool_calls":[]`,
		`"tool_calls":[` + string(raw) + `],"tool_calls":[` + string(raw) + `]`,
		`"tool_calls":[{"name":"b",` + string(raw[1:]) + `]`,
		`"tool_calls":[{"NAME":"b",` + string(raw[1:]) + `]`,
		`"tool_calls":[{"turn":1,"name":"a","arguments":"{}"}]`,
		`"tool_calls":[{"extra":true,` + string(raw[1:]) + `]`,
		`"tool_calls":[` + string(raw) + `],"typo":3`,
	} {
		var publication AgentSuiteInput
		if json.Unmarshal([]byte(`{"operation_id":"publish","expected_version":0,"cases":[{"id":"q","prompt":"Q","answer":"A",`+suffix+"}]}"), &publication) == nil {
			t.Fatalf("accepted ambiguous JSON: %s", suffix)
		}
	}
	input.Cases[0].ToolCalls = []AgentToolFixture{f}
	next, err := input.Normalized()
	if err != nil || next.Digest == suite.Digest {
		t.Fatal("fixture missing from suite digest", err)
	}
	published, _ := json.Marshal(input)
	var request AgentSuiteInput
	if json.Unmarshal(published, &request) != nil || len(request.Cases) != 1 || !slices.Equal(request.Cases[0].ToolCalls, []AgentToolFixture{f}) {
		t.Fatal("fixture missing from the publication request")
	}
	input.Cases[0].ToolCalls[0].Result = `{"ok":false}`
	if next.Validate() != nil {
		t.Fatal("normalized fixtures retained mutable input")
	}
	if changed, err := input.Normalized(); err != nil || changed.Digest == next.Digest {
		t.Fatal("tool response missing from suite digest", err)
	}
	// JSONB preserves the inner strings, but reorders the outer object keys.
	var stored AgentSuite
	b, _ := json.Marshal(next)
	var unordered map[string]any
	if json.Unmarshal(b, &unordered) != nil {
		t.Fatal("invalid suite")
	}
	b, _ = json.Marshal(unordered)
	if json.Unmarshal(b, &stored) != nil || stored.Validate() != nil || !slices.Equal(stored.Cases[0].ToolCalls, []AgentToolFixture{f}) {
		t.Fatal("fixture order or precision lost on round trip")
	}
	input.Cases = append(input.Cases, AgentSuiteCase{ID: "q2", Prompt: "q", Answer: "different"})
	if duplicate, err := input.Normalized(); err != nil || !duplicate.DiagnosticOnly {
		t.Fatal("tool expectation manufactured an independent holdout")
	}
}

func TestToolRestraintPublication(t *testing.T) {
	var in AgentSuiteInput
	if err := json.Unmarshal([]byte(`{"operation_id":"x","expected_version":0,"cases":[
		{"id":"a","prompt":"Policy?","answer":"private-answer","expect_no_tool_calls":true},
		{"id":"b","prompt":" POLICY? ","answer":"ok"}]}`), &in); err != nil {
		t.Fatal(err)
	}
	s, err := in.Normalized()
	if err != nil || !s.HasToolFixtures() || !s.DiagnosticOnly || !s.Cases[0].ExpectNoToolCalls || s.Cases[1].ChecksTools() {
		t.Fatal("lost assertion or used it to manufacture a holdout", err)
	}
	rows, err := s.TargetedCases()
	if err != nil || len(rows) != 2 {
		t.Fatal(err)
	}
	var trial struct {
		Input    map[string]json.RawMessage
		Expected struct{ Invariants map[string]json.RawMessage }
		Grader   string
	}
	if json.Unmarshal(rows[0], &trial) != nil || trial.Grader != "trajectory" || len(trial.Input) != 3 ||
		string(trial.Input["offer_tools"]) != "true" || string(trial.Expected.Invariants["fixture_calls"]) != "0" ||
		strings.Contains(string(rows[1]), "offer_tools") || strings.Contains(string(rows[1]), "fixture_calls") {
		t.Fatal("restraint must compile into separate catalog and judge instructions")
	}
	in.Cases[0].ExpectNoToolCalls = false
	if plain, err := in.Normalized(); err != nil || plain.Digest == s.Digest || plain.HasToolFixtures() {
		t.Fatal("omission changed into a tool check or lost the suite identity")
	}
	s.Cases[0].ExpectNoToolCalls = false
	if s.Validate() == nil {
		t.Fatal("deleted tool assertion accepted against frozen digest")
	}
	for _, c := range []AgentSuiteCase{
		{ExpectNoToolCalls: true, ToolCalls: []AgentToolFixture{orderToolFixture()}},
		{ExpectNoToolCalls: true, ToolCalls: []AgentToolFixture{}},
		{ExpectNoToolCalls: true, EventPayload: `{"n":1}`},
	} {
		c.ID, c.Prompt, c.Answer = "a", "Policy?", "ok"
		in.Cases[0] = c
		if _, err := in.Normalized(); err == nil {
			t.Fatal("accepted conflicting direct publication")
		}
	}
}

func TestToolRestraintCounterRoundTrip(t *testing.T) {
	zero := 0
	body, err := json.Marshal([]AgentEvalCaseResult{{ToolCallsExpected: &zero}, {}})
	var rows []AgentEvalCaseResult
	if err != nil || json.Unmarshal(body, &rows) != nil || len(rows) != 2 || rows[0].ToolCallsExpected == nil ||
		*rows[0].ToolCallsExpected != 0 || rows[1].ToolCallsExpected != nil {
		t.Fatal("measured zero and unmeasured case no longer distinguishable")
	}
}

func TestToolFixtureTrajectoryAndReport(t *testing.T) {
	for _, grader := range []string{"exact", "contains", "json_equal"} {
		for _, steps := range []int{0, 16} {
			f := orderToolFixture()
			second := f
			second.Turn = 2
			row := AgentSuiteCase{ID: "q", Prompt: "Q", Followups: []string{"then?"}, ToolCalls: []AgentToolFixture{f, second}, Grader: grader, Answer: `{"a":1}`, Correction: "private", MaxSteps: steps}
			s, err := (AgentSuiteInput{OperationID: "x", Cases: []AgentSuiteCase{row}}).Normalized()
			if err != nil {
				t.Fatal(err)
			}
			trials, err := s.TargetedCases()
			if err != nil {
				t.Fatal(err)
			}
			var trial struct {
				Grader string `json:"grader"`
				Input  struct {
					Tools []AgentToolFixture `json:"tool_fixtures"`
				} `json:"input"`
				Expected struct {
					Answer     json.RawMessage `json:"answer"`
					Pattern    string          `json:"pattern"`
					ParseJSON  bool            `json:"parse_json"`
					Invariants map[string]int  `json:"invariants"`
				} `json:"expected"`
			}
			if json.Unmarshal(trials[0], &trial) != nil || trial.Grader != "trajectory" ||
				!slices.Equal(trial.Input.Tools, row.ToolCalls) || trial.Expected.Invariants["fixture_calls"] != 2 ||
				trial.Expected.Invariants["max_steps"] != steps || strings.Contains(string(trials[0]), "private") ||
				(steps == 0 && strings.Contains(string(trials[0]), "max_steps")) ||
				(grader == "contains") != (trial.Expected.Pattern != "") ||
				(grader == "json_equal") != trial.Expected.ParseJSON ||
				(grader == "json_equal" && string(trial.Expected.Answer) != row.Answer) ||
				(grader == "exact" && string(trial.Expected.Answer) != `"{\"a\":1}"`) {
				t.Fatalf("incorrect trajectory envelope: %s", trials[0])
			}
		}
	}
	expected := 2
	raw, _ := json.Marshal(AgentEvalCaseResult{ToolCallsExpected: &expected, ToolCallsObserved: 3, ToolCallsMatched: 1})
	var counts map[string]any
	if json.Unmarshal(raw, &counts) != nil || counts["tool_calls_expected"] != 2.0 || counts["tool_calls_observed"] != 3.0 || counts["tool_calls_matched"] != 1.0 {
		t.Fatal("missing report counters")
	}
	if raw, _ := json.Marshal(AgentEvalCaseResult{}); strings.Contains(string(raw), "tool_calls_") {
		t.Fatal("legacy reports gained synthetic fixture counts")
	}
}

func TestToolFixtureAggregateSize(t *testing.T) {
	input := AgentSuiteInput{OperationID: "publish"}
	for i := range 16 {
		row := AgentSuiteCase{ID: fmt.Sprintf("t%d", i), Prompt: "Q", Answer: "A"}
		for j := range 8 {
			f := orderToolFixture()
			f.Name += fmt.Sprint(j)
			f.Result = `{"v":"` + strings.Repeat("a", 8000) + `"}`
			row.ToolCalls = append(row.ToolCalls, f)
		}
		input.Cases = append(input.Cases, row)
	}
	if _, err := input.Normalized(); err == nil {
		t.Fatal("accepted over 900 KiB of serialized suite cases")
	}
	input.Cases = input.Cases[:14]
	if _, err := input.Normalized(); err != nil {
		t.Fatal("rejected valid large suite", err)
	}
}

// Cover both ordinary object payloads and many JSON numbers near the suite
// limit, including the publication wire decode rather than just the matcher.
func BenchmarkToolFixturePublication(b *testing.B) {
	for _, payload := range []struct{ name, value string }{
		{"text", `{"v":"` + strings.Repeat("a", 3300) + `"}`},
		{"numbers", `{"v":[` + strings.Repeat("0,", 1650) + `1]}`},
	} {
		b.Run(payload.name, func(b *testing.B) {
			in := AgentSuiteInput{OperationID: "publish"}
			for i := range MaxAgentSuiteCases {
				row := AgentSuiteCase{ID: fmt.Sprint(i), Prompt: "Q", Answer: "A"}
				for j := range 8 {
					row.ToolCalls = append(row.ToolCalls, AgentToolFixture{Turn: 1, Name: "lookup", Arguments: fmt.Sprintf(`{"id":%d}`, j), Result: payload.value})
				}
				in.Cases = append(in.Cases, row)
			}
			raw, _ := json.Marshal(in)
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				var request AgentSuiteInput
				if err := json.Unmarshal(raw, &request); err != nil {
					b.Fatal(err)
				}
				if _, err := request.Normalized(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
