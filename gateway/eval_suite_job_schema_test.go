package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

type schemaEcho struct{ providers.Loopback }

func (m schemaEcho) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	return m.Loopback.Stream(ctx, req, func(delta providers.ChatDelta) error {
		delta.Text = strings.ReplaceAll(delta.Text, "题", strings.Repeat("题", 1500))
		return emit(delta)
	})
}

func TestCreatorEvalWorkerSchemaEvidence(t *testing.T) {
	const contract = `{"type":"object","properties":{"route":{"type":"string","const":"refund"},"title":{"type":"string","minLength":1}},"required":["route","title"],"additionalProperties":false}`
	const good = `{"title":"Refund question","route":"refund"}`
	row := func(id, prompt string) wire.AgentSuiteCase {
		return wire.AgentSuiteCase{ID: id, Prompt: prompt, Grader: "json_schema", Answer: contract}
	}
	wrongTurn := row("draft", "{}")
	wrongTurn.Followups = []string{good}
	wrongTurn.TurnChecks = []wire.AgentTurnCheck{{Turn: 1, Grader: "json_schema", Answer: contract}}
	step := row("steps", good)
	step.Followups = []string{good}
	step.MaxSteps = 1
	s, c, o, agent, in := creatorEvalWorkerFixture(t,
		row("valid", good),
		row("different", `{"route":"Refund","title":"Refund question"}`),
		row("ambiguous", `{"route":"unknown","title":"Refund","route":"refund"}`),
		row("short", "{}"), wrongTurn, step,
		row("long", `{"title":"题","route":"refund"}`),
		wire.AgentSuiteCase{ID: "ordinary", Prompt: "ok", Answer: "ok"})
	c.chat["local"] = schemaEcho{}
	ctx := t.Context()
	job, err := s.createAgentEvalJob(ctx, o, agent, in)
	if err != nil {
		t.Fatal(err)
	}
	for range job.Total {
		claim, err := s.claimEvalCase(ctx)
		if err != nil || claim == nil {
			t.Fatal(err)
		}
		if err := s.executeEvalCase(ctx, c, *claim); err != nil {
			t.Fatal(err)
		}
	}
	for _, retry := range []bool{false, true} {
		var report wire.AgentEvalJob
		if retry {
			report, err = s.createAgentEvalJob(ctx, o, agent, in)
		} else {
			report, err = s.getAgentEvalJob(ctx, o, agent, job.ID)
		}
		if err != nil || report.ID != job.ID || report.Errors != 0 || report.Passed != 3 || report.Failed != 5 || len(report.Cases) != 8 {
			t.Fatalf("job=%s passed=%d failed=%d errors=%d err=%v", report.ID, report.Passed, report.Failed, report.Errors, err)
		}
		for i, code := range []string{"", "json_schema_mismatch", "invalid_json_output", "json_schema_mismatch", "turn_checks_mismatch", "step_limit_exceeded", "", ""} {
			r := report.Cases[i]
			if r.ErrorCode != code || i == 7 && r.JSONSchemaMatched != nil || i != 7 && (r.JSONSchemaMatched == nil || *r.JSONSchemaMatched != (i == 0 || i >= 4)) ||
				i == 4 && len(r.FailedTurns) != 1 || i == 6 && !r.Truncated {
				t.Errorf("case %s status=%s schema=%v error=%s", r.ID, r.Status, r.JSONSchemaMatched, r.ErrorCode)
			}
		}
	}

	// Verify both routes that can return a completed receipt. A stored
	// prefix with matching case IDs and counters can still be incomplete.
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	s.roles.Gateway = true
	s.access = &access{userAuthority: keys[identity.Gateway]}
	server := httptest.NewServer(s.handler(func() bool { return true }))
	t.Cleanup(server.Close)
	token, err := keys[identity.Gateway].MintAccess(o)
	if err != nil {
		t.Fatal(err)
	}
	path := agentAPIPrefix + "/agents/" + agent + "/eval-jobs"
	body, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	evalHTTP(t, server, "GET", path+"/"+job.ID, token, nil, 200)
	if _, err := s.db.ExecContext(ctx, `UPDATE agent_eval_jobs SET case_results=case_results #- '{4,json_schema_matched}' WHERE id=$1`, job.ID); err != nil {
		t.Fatal(err)
	}
	for _, raw := range [][]byte{
		evalHTTP(t, server, "GET", path+"/"+job.ID, token, nil, 503),
		evalHTTP(t, server, "POST", path, token, body, 503),
	} {
		if !bytes.Contains(raw, []byte("eval_unavailable")) || bytes.Contains(raw, []byte("Refund")) || bytes.Contains(raw, []byte("checked_turns")) {
			t.Fatal("incomplete creator receipt was not withheld")
		}
	}
}

func TestSchemaReceiptRejectsMissingOrConflictingCriteria(t *testing.T) {
	for _, c := range []map[string]float64{nil, {"outcome": 1}, {"json_schema": 1}, {"outcome": 1, "json_schema": 0}, {"outcome": 0, "json_schema": 0}, {"outcome": 0.5, "json_schema": 0.5}} {
		var r wire.AgentEvalCaseResult
		if recordAnswerSchema(&r, wire.AgentSuiteCase{Grader: "json_schema"}, &eval.Grade{Passed: true, Criteria: c}) || r.JSONSchemaMatched != nil {
			t.Errorf("trusted unexpected check %v", c)
		}
	}
}
