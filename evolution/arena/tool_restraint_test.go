package arena

import (
	"encoding/json"
	"strings"
	"testing"

	evo "github.com/lamp-agent/lampos/api/evolution"
)

const catalogTool = `{"type":"HTTP_WEBHOOK","name":"orders","description":"Read order status","parameters_schema":{"type":"object"},"endpoint_url":"https://orders.example/status","signing_secret":"ORDERS","side_effect_class":"READ_ONLY"}`

func restraintRequest(t *testing.T) evo.ArenaRequest {
	t.Helper()
	q := fixtureRequest(t)
	q.Baseline = json.RawMessage(`{"version":1,"remote_tools":[` + catalogTool + `]}`)
	q.Candidate = json.RawMessage(`{"version":2,"remote_tools":[` + catalogTool + `]}`)
	q.FeedbackGate = evo.RequireWrongTool
	for i := range q.AgentSuite.Cases {
		c := &q.AgentSuite.Cases[i]
		c.ToolCalls, c.MaxSteps, c.ExpectNoToolCalls = nil, 0, true
	}
	s, err := (evo.AgentSuiteInput{OperationID: "restraint", Cases: q.AgentSuite.Cases}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	q.AgentSuite = &s
	return q
}

func TestToolRestraintRejectsAmbiguousOrEmptyChecks(t *testing.T) {
	for _, tc := range []struct{ input, checks string }{
		{`{}`, `"fixture_calls":0`},
		{`{"tool_fixtures":[]}`, `"fixture_calls":0`},
		{`{"offer_tools":false}`, `"fixture_calls":0`},
		{`{"offer_tools":true}`, `"max_steps":1`},
		{`{"offer_tools":true}`, `"fixture_calls":null`},
		{`{"offer_tools":true}`, `"fixture_calls":1`},
		{`{"offer_tools":true,"tool_fixtures":null}`, `"fixture_calls":0`},
		{`{"offer_tools":true,"tool_fixtures":[{}]}`, `"fixture_calls":1`},
		{`{"offer_tools":true,"event_payload":"{}"}`, `"fixture_calls":0,"event_decision":"publish"`},
	} {
		_, err := requiredChecks(suite{{ID: "q", Category: "harvested", Grader: "trajectory",
			Input: json.RawMessage(tc.input), Expected: json.RawMessage(`{"invariants":{` + tc.checks + `}}`)}})
		if err == nil {
			t.Fatal("ambiguous check accepted", tc)
		}
	}
	ctx, q := t.Context(), restraintRequest(t)
	for _, tools := range []string{"null", "[]", "[{}]", `[{"name":"orders"}]`, "[" + catalogTool + "," + catalogTool + "]"} {
		bad := q
		bad.Baseline = json.RawMessage(`{"remote_tools":` + tools + `}`)
		if _, err := prepareTrials(ctx, bad, false); err == nil {
			t.Fatal("restraint credited without a valid catalog", tools)
		}
	}
	q.Candidate = json.RawMessage(`{"version":2}`)
	if _, err := fixtureEngine("", false).Evaluate(ctx, q); err == nil {
		t.Fatal("candidate dropped all tools to pass restraint")
	}
}

func TestToolRestraintRequiresZeroProposalsOnEveryTrial(t *testing.T) {
	ctx, q := t.Context(), restraintRequest(t)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil || len(plan.targeted) != 3 || len(plan.holdout) != 1 {
		t.Fatal("restraint partition", err)
	}
	hidden := plan.holdout[0].ID
	engine := fixtureEngine("", false)
	rows, err := engine.TrainingFailures(ctx, q)
	if err != nil || len(rows) != len(plan.targeted) {
		t.Fatal("missing wrong-tool training", err)
	}
	for _, row := range rows {
		if !strings.Contains(string(row), "tool calls mismatched in 3/3") || !strings.Contains(string(row), "Final answer mismatched in 0/3") {
			t.Fatal("failure was not attributed to tool use")
		}
		for _, private := range []string{hidden, "sealed-label", "orders", "offer_tools", "expect_no_tool_calls", "missed the exact check"} {
			if strings.Contains(string(row), private) {
				t.Fatal("invalid training feedback", private)
			}
		}
	}
	if rows, err := fixtureEngine("", true).TrainingFailures(ctx, q); err == nil || len(rows) != 0 {
		t.Fatal("missing proposal evidence counted as a measured failure")
	}
	good, err := engine.Evaluate(ctx, q)
	if err != nil || !VerifyAgentSuite(ctx, q, good) || !VerifyToolReplay(q, good) {
		t.Fatal("complete restraint repair failed verification", err, good.Reason)
	}
	other := q
	other.ToolReplayPolicy = evo.ToolReplayCheckpoint
	if VerifyToolReplay(other, good) || VerifyAgentSuite(ctx, other, good) || baselineDigest(q) == baselineDigest(other) {
		t.Fatal("restraint did not bind the replay policy")
	}
	for _, id := range []string{plan.targeted[0].ID, hidden} {
		score, err := fixtureEngine(id, false).Evaluate(ctx, q)
		var ev evidence
		if err != nil || score.Verdict != evo.Rejected || !VerifyRejectedSubject(q, score) ||
			!strings.Contains(score.Reason, "required tool calls not matched") || json.Unmarshal(score.Evidence, &ev) != nil {
			t.Fatal("a single unnecessary call escaped the gate", err, score.Reason)
		}
		d, ok := TrainingComparison(score)
		if !ok || d.ToolCallFailures[hidden] != [2]int{} {
			t.Fatal("held-out case contributed training data")
		}
		if id == hidden {
			if ev.Holdout.Candidate.Fixtures[id] != "PPF" || d.missedRequiredCheck {
				t.Fatal("hidden failure affected the training front")
			}
		} else if ev.Targeted.Candidate.Fixtures[id] != "PPF" || !d.missedRequiredCheck || d.ToolCallFailures[id] != [2]int{3, 1} {
			t.Fatal("lost the paired wrong-tool measurement")
		}
		ev.Failures = nil
		score.Evidence, _ = json.Marshal(ev)
		score.Verdict, score.Reason = evo.Passed, ""
		if VerifyAgentSuite(ctx, q, score) {
			t.Fatal("rewriting the verdict bypassed the tool veto")
		}
	}
}

func TestToolRestraintBindsTrainingControlsWithoutMovingConversations(t *testing.T) {
	ctx, q := t.Context(), restraintRequest(t)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil {
		t.Fatal(err)
	}
	// Switch only the private tool oracle. Group membership stays fixed,
	// but neither a cached baseline nor a stored matrix can be reused.
	withCalls := fixtureRequest(t)
	withCalls.FeedbackGate, withCalls.Baseline, withCalls.Candidate = q.FeedbackGate, q.Baseline, q.Candidate
	for i := range withCalls.AgentSuite.Cases {
		withCalls.AgentSuite.Cases[i].MaxSteps = 0
	}
	s, err := (evo.AgentSuiteInput{OperationID: "positive", Cases: withCalls.AgentSuite.Cases}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	withCalls.AgentSuite = &s
	other, err := prepareTrials(ctx, withCalls, false)
	if err != nil || other.holdout[0].ID != plan.holdout[0].ID || s.Digest == q.AgentSuite.Digest {
		t.Fatal("tool oracle changed assignment or failed to change digest", err)
	}
	durable := q
	durable.ToolReplayPolicy = evo.ToolReplayCheckpoint
	var cache baselines
	runs := 0
	for _, req := range []evo.ArenaRequest{q, withCalls, durable, q} {
		if _, err := cache.get(ctx, req, func() measurements { runs++; return measurements{} }); err != nil {
			t.Fatal(err)
		}
	}
	if runs != 3 {
		t.Fatal("control cache crossed oracle or replay mode", runs)
	}
	engine := fixtureEngine("", false)
	score, err := engine.Evaluate(ctx, withCalls)
	if err != nil || !VerifyAgentSuite(ctx, withCalls, score) {
		t.Fatal("missing initial fixture controls", err, score.Reason)
	}
	var ev evidence
	if err := json.Unmarshal(score.Evidence, &ev); err != nil {
		t.Fatal(err)
	}
	ev.AgentSuite.Digest = q.AgentSuite.Digest
	score.Evidence, _ = json.Marshal(ev)
	if VerifyToolReplay(q, score) || VerifyAgentSuite(ctx, q, score) ||
		engine.RestoreBaseline(ctx, &q, []evo.Candidate{{Version: q.CandidateVersion, Score: &score}}) == nil {
		t.Fatal("relabelled a positive fixture as restraint")
	}
}

func TestToolRestraintRequiresProvenanceForShortening(t *testing.T) {
	ctx, q := t.Context(), restraintRequest(t)
	engine := fixtureEngine("", false)
	replace := func(raw json.RawMessage, text string) json.RawMessage {
		return json.RawMessage(strings.Replace(string(raw), "Read order status", text, 1))
	}
	q.Baseline = replace(q.Baseline, `Read order status\nPreviously generated.`)
	original := q.Candidate
	for _, description := range []string{"Read order status", `Read order status\nCheck first.`} {
		q.Candidate = replace(original, description)
		q.Generated.Tools = map[string]string{"orders": "Previously generated."}
		score, err := engine.Evaluate(ctx, q)
		if err != nil || !VerifyAgentSuite(ctx, q, score) {
			t.Fatal("authorized rewrite lost catalog parity", err, score.Reason)
		}
		siblings := []evo.Candidate{{Version: q.CandidateVersion, Blueprint: q.Candidate, Score: &score}}
		replay := q
		replay.Candidate = nil
		if err := engine.RestoreBaseline(ctx, &replay, siblings); err != nil || len(replay.BaselineProof) == 0 {
			t.Fatal("could not restore the verified control", err)
		}
		for _, evidence := range []map[string]string{nil, {"orders": "Unknown."}, {"other": "Previously generated."}} {
			missing := q
			missing.Generated.Tools = evidence
			if _, err := engine.Evaluate(ctx, missing); err == nil || VerifyAgentSuite(ctx, missing, score) {
				t.Fatal("rewrite admitted without matching proof")
			}
			missing.Candidate = nil
			if err := engine.RestoreBaseline(ctx, &missing, siblings); err == nil || missing.BaselineProof != nil {
				t.Fatal("sibling restored without matching proof")
			}
		}
	}
	q.Candidate = replace(original, `Altered author text\nCheck first.`)
	if _, err := engine.Evaluate(ctx, q); err == nil {
		t.Fatal("verified suffix gave authority to change an owner description")
	}
}

func TestToolRestraintPinsCatalogAcrossEvaluationAndTakeover(t *testing.T) {
	ctx, q := t.Context(), restraintRequest(t)
	engine := fixtureEngine("", false)
	const schema = `{"type":"object","properties":{"id":{"const":9007199254740992}}}`
	const reordered = `{"properties":{"id":{"const":9007199254740992}},"type":"object"}`
	orders := strings.Replace(catalogTool, `{"type":"object"}`, schema, 1)
	refunds := strings.Replace(catalogTool, `"name":"orders"`, `"name":"refunds"`, 1)
	blueprint := func(version string, tools ...string) json.RawMessage {
		return json.RawMessage(`{"version":` + version + `,"remote_tools":[` + strings.Join(tools, ",") + `]}`)
	}
	q.Baseline = blueprint("1", orders, refunds)
	// A tool_guidance mutation can append to the description. Object keys
	// and the order of distinct tools do not change the offered catalog.
	guided := strings.Replace(orders, "Read order status", `Read order status\nUse only for order lookups.`, 1)
	q.Candidate = blueprint("2", refunds, strings.Replace(guided, schema, reordered, 1))
	score, err := engine.Evaluate(ctx, q)
	if err != nil || !VerifyAgentSuite(ctx, q, score) || !VerifyToolReplay(q, score) {
		t.Fatal("valid appended guidance rejected", err, score.Reason)
	}
	stored := q
	stored.Candidate = nil
	if !VerifyAgentSuite(ctx, stored, score) || !VerifyToolReplay(stored, score) {
		t.Fatal("storage verification unexpectedly required a second blueprint")
	}
	for name, changed := range map[string]json.RawMessage{
		"removed":     blueprint("2", orders),
		"renamed":     blueprint("2", strings.Replace(orders, `"name":"orders"`, `"name":"lookup"`, 1), refunds),
		"replaced":    blueprint("2", strings.Replace(orders, "Read order status", "Do not call", 1), refunds),
		"inline":      blueprint("2", strings.Replace(orders, "Read order status", "Read order status only", 1), refunds),
		"empty":       blueprint("2", strings.Replace(orders, "Read order status", `Read order status\n  `, 1), refunds),
		"schema":      blueprint("2", strings.Replace(orders, "9007199254740992", "9007199254740993", 1), refunds),
		"destination": blueprint("2", strings.Replace(orders, "orders.example", "other.example", 1), refunds),
	} {
		t.Run(name, func(t *testing.T) {
			other := q
			other.Candidate = changed
			if _, err := engine.Evaluate(ctx, other); err == nil || VerifyAgentSuite(ctx, other, score) || VerifyToolReplay(other, score) {
				t.Fatal("restraint credited after changing the catalog")
			}
			siblings := []evo.Candidate{{Version: q.CandidateVersion, Blueprint: changed, Score: &score}}
			replay := stored
			if VerifyAgentSuite(ctx, replay, score, siblings...) || engine.RestoreBaseline(ctx, &replay, siblings) == nil || replay.BaselineProof != nil {
				t.Fatal("worker trusted a sibling measured with different tools")
			}
		})
	}
}
