package evolution

import (
	"encoding/json"
	"strings"
	"testing"
)

const stateSuiteJSON = `{"operation_id":"publish","expected_version":0,"cases":[{
 "id":"cancel","prompt":"cancel","answer":"ok",
 "tool_calls":[{"turn":1,"stage":1,"name":"cancel_order","arguments":"{}","result":"{}"}],
 "state_check":{
 "initial":{"order.A-11":"open"},"expected":{"order.A-11":"cancelled"},
 "expected_effects":{"notify":1},
 "transitions":[{"fixture":1,"when":{"order.A-11":"open"},"set":{"order.A-11":"cancelled"},"effects":["notify"]}]
 }}]}`

func TestStateCheckPinnedAndPrivate(t *testing.T) {
	var in AgentSuiteInput
	if err := json.Unmarshal([]byte(stateSuiteJSON), &in); err != nil {
		t.Fatal(err)
	}
	a, err := in.Normalized()
	if err != nil {
		t.Fatal(err)
	}
	s := in.Cases[0].StateCheck
	s.ExpectedEffects["notify"] = 2
	b, err := in.Normalized()
	if err != nil || b.Digest == a.Digest || b.Cases[0].ConversationKey() != a.Cases[0].ConversationKey() {
		t.Fatal("the oracle must affect the digest, but cannot create an independent holdout", err)
	}
	s.Initial["order.A-11"] = "other"
	s.Expected["order.A-11"] = "other"
	s.Transitions[0].Set["order.A-11"] = "other"
	s.Transitions[0].When["order.A-11"] = "other"
	s.Transitions[0].Effects[0] = "other"
	cases, err := a.TargetedCases()
	if err != nil || len(cases) != 1 {
		t.Fatal("caller changed pinned state", err)
	}
	var tc struct {
		Input    json.RawMessage
		Expected struct {
			Invariants struct {
				State *AgentStateCheck `json:"state_check"`
			}
		}
	}
	if err := json.Unmarshal(cases[0], &tc); err != nil {
		t.Fatal(err)
	}
	for _, private := range []string{"state_check", "order.A-11", "notify", "cancelled"} {
		if strings.Contains(string(tc.Input), private) {
			t.Fatalf("oracle leaked %q", private)
		}
	}
	got := tc.Expected.Invariants.State
	if got == nil || got.Initial["order.A-11"] != "open" || got.ExpectedEffects["notify"] != 1 {
		t.Fatal("missing private oracle")
	}
	a.Cases[0].StateCheck.ExpectedEffects["notify"] = 3
	if _, err := a.TargetedCases(); err == nil {
		t.Fatal("recompiled an altered oracle under the old digest")
	}
}

func TestRejectMalformedStateCheck(t *testing.T) {
	for _, change := range [][2]string{
		{`"stage":1,`, ``},
		{`"state_check":`, `"state_check":null,"state_check":`},
		{`"initial":`, `"Initial":`},
		{`"order.A-11":"open"`, `"order.A-11":"open","order.A-11":"open"`},
		{`"open"`, `null`},
		{`"open"`, `"` + strings.Repeat("库", 86) + `"`},
		{`"expected":{"order.A-11"`, `"expected":{"order.a-11"`},
		{`"expected_effects":{"notify":1},`, ``},
		{`"notify":1`, `"notify":0`},
		{`"notify":1`, `"notify":65`},
		{`"fixture":1`, `"fixture":0`},
		{`"fixture":1`, `"fixture":2`},
		{`"fixture":1`, `"Fixture":1`},
		{`"fixture":1`, `"fixture":1,"extra":true`},
		{`"when":{"order.A-11":"open"}`, `"when":{}`},
		{`"when":{"order.A-11":"open"}`, `"when":null`},
		{`"when":{"order.A-11":"open"}`, `"when":{"unknown":"open"}`},
		{`"effects":["notify"]`, `"effects":[]`},
		{`"effects":["notify"]`, `"effects":null`},
		{`"effects":["notify"]`, `"effects":["invalid key"]`},
	} {
		raw := strings.Replace(stateSuiteJSON, change[0], change[1], 1)
		if raw == stateSuiteJSON || !json.Valid([]byte(raw)) {
			t.Fatalf("bad fixture %v", change)
		}
		var in AgentSuiteInput
		if json.Unmarshal([]byte(raw), &in) == nil {
			if _, err := in.Normalized(); err == nil {
				t.Errorf("accepted %v", change)
			}
		}
	}
}
