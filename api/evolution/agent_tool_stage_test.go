package evolution

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestToolStagesRequireExactPositiveIntegers(t *testing.T) {
	const fields = `"turn":1,"name":"lookup","arguments":"{}","result":"{}"`
	for _, invalid := range []string{
		`"stage":0`, `"stage":-1`, `"stage":9`, `"stage":null`, `"stage":true`,
		`"stage":"1"`, `"stage":1.0`, `"stage":1e0`, `"stage":9223372036854775808`,
		`"Stage":1`, `"STAGE":1`, `"stage":1,"stage":1`, `"stage":1,"\u0073tage":2`,
	} {
		fixture := `{` + fields + `,` + invalid + `}`
		var f AgentToolFixture
		if json.Unmarshal([]byte(fixture), &f) == nil {
			t.Fatal("invalid stored stage accepted", invalid)
		}
		raw := `{"operation_id":"x","expected_version":0,"cases":[{"id":"a","prompt":"Q","answer":"A","tool_calls":[` + fixture + `]}]}`
		var in AgentSuiteInput
		if json.Unmarshal([]byte(raw), &in) == nil {
			t.Fatal("invalid publication stage accepted", invalid)
		}
	}
	var f AgentToolFixture
	if json.Unmarshal([]byte(`{"stage":8,`+fields+`}`), &f) != nil || f.Stage != 8 ||
		json.Unmarshal([]byte(`{`+fields+`}`), &f) != nil || f.Stage != 0 {
		t.Fatal("explicit stage or legacy omission lost on decode")
	}
	var turn AgentTurnCheck
	if json.Unmarshal([]byte(`{"turn":1,"stage":1,"answer":"ok"}`), &turn) == nil {
		t.Fatal("stage accepted on an intermediate reply")
	}
}

func TestToolStagesValidatePerTurn(t *testing.T) {
	first := orderToolFixture()
	first.Stage = 1
	parallel := first
	parallel.Name = "check_stock"
	again := first
	again.Stage = 2
	again.Arguments = `{"batch":[1.0,true,null],"id":9007199254740993.0}`
	again.Result = `{"updated":true}`
	unordered := orderToolFixture()
	second, third := unordered, first
	second.Turn, third.Turn = 2, 3
	mixed := []AgentToolFixture{first, parallel, again, second, third}
	if err := ValidateToolFixtures(mixed, 3); err != nil || !HasToolStages(mixed) ||
		HasToolStages(nil) || HasToolStages([]AgentToolFixture{unordered, second}) ||
		!HasToolStages([]AgentToolFixture{second, third}) {
		t.Fatal("turns should choose their own ordering", err)
	}
	repeated := make([]AgentToolFixture, 8)
	for i := range repeated {
		repeated[i] = first
		repeated[i].Stage = i + 1
	}
	if err := ValidateToolFixtures(repeated, 1); err != nil {
		t.Fatal("re-reading the same input across stages failed", err)
	}
	same := again
	same.Stage = 1
	gap := again
	gap.Stage = 3
	back := parallel
	back.Name = "lookup"
	next := again
	next.Turn = 2
	negative := first
	negative.Stage = -1
	for name, rows := range map[string][]AgentToolFixture{
		"negative":       {negative},
		"starts at two":  {again},
		"gap":            {first, gap},
		"decrease":       {first, again, back},
		"missing reset":  {first, next},
		"mixed before":   {unordered, parallel},
		"mixed after":    {parallel, unordered},
		"same signature": {first, parallel, same},
	} {
		if ValidateToolFixtures(rows, 2) == nil {
			t.Fatal("invalid stage sequence accepted", name)
		}
	}
}

func TestToolStageDigestAndCompiledInput(t *testing.T) {
	const calls = `[{"turn":1,"name":"check_stock","arguments":"{}","result":"{}"},{"turn":1,"name":"reserve","arguments":"{}","result":"{}"}]`
	const legacy = `[{"id":"q","prompt":"Q","tool_calls":` + calls + `,"answer":"A","grader":"exact","priority":1}]`
	var input AgentSuiteInput
	if err := json.Unmarshal([]byte(`{"operation_id":"x","expected_version":0,"cases":`+legacy+`}`), &input); err != nil {
		t.Fatal(err)
	}
	before, err := input.Normalized()
	if err != nil || before.Digest != fmt.Sprintf("%x", sha256.Sum256([]byte(legacy))) {
		t.Fatal("legacy tool suite digest changed", err)
	}
	input.Cases[0].ToolCalls[0].Stage = 1
	input.Cases[0].ToolCalls[1].Stage = 2
	staged, err := input.Normalized()
	if err != nil || staged.Digest == before.Digest || !staged.HasToolFixtures() ||
		staged.Cases[0].ConversationKey() != before.Cases[0].ConversationKey() {
		t.Fatal("stage must bind the suite without changing the conversation group", err)
	}
	body, err := json.Marshal(staged)
	var stored AgentSuite
	if err != nil || json.Unmarshal(body, &stored) != nil || stored.Validate() != nil {
		t.Fatal("stored stages failed verification")
	}
	rows, err := stored.TargetedCases()
	if err != nil || len(rows) != 1 {
		t.Fatal(err)
	}
	var trial struct {
		Input struct {
			Tools []AgentToolFixture `json:"tool_fixtures"`
		}
		Expected json.RawMessage
	}
	if json.Unmarshal(rows[0], &trial) != nil || !slices.Equal(trial.Input.Tools, input.Cases[0].ToolCalls) ||
		!strings.Contains(string(trial.Expected), `"invariants":{"fixture_calls":2}`) || strings.Contains(string(trial.Expected), "stage") {
		t.Fatal("stages belong only to the existing fixture input")
	}
	stored.Cases[0].ToolCalls[1].Stage = 1
	if _, err := stored.TargetedCases(); err == nil {
		t.Fatal("changed a sequential call into a parallel one under the same digest")
	}
}
