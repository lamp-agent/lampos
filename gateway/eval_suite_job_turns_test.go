package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

// Check the real model boundary as well as the persisted report. The second
// user turn can correct a bad answer, but the grading key and the creator's
// private coaching note must never be part of that conversation.
type creatorTurnProbe struct {
	providers.ChatProvider
	t *testing.T
}

func (p creatorTurnProbe) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	raw, err := json.Marshal(req)
	if err != nil {
		return err
	}
	body := string(raw)
	if strings.Contains(body, "private-oracle") || strings.Contains(body, "private-coaching") {
		p.t.Error("creator grading data reached the trial model")
	}
	if strings.Contains(body, "private-question-revise") {
		corrected := strings.Contains(body, "private-followup-revise")
		final := strings.Contains(body, "private-followup-confirm")
		if strings.Contains(body, "private-draft-wrong") != corrected || strings.Contains(body, "private-draft-revised") != final {
			p.t.Error("correction did not preserve the actual conversation prefix")
		}
	}
	return p.ChatProvider.Stream(ctx, req, emit)
}

func TestCreatorEvalWorkerTurnChecks(t *testing.T) {
	creatorQuotaBackends(t, testCreatorEvalTurnChecks)
}

func testCreatorEvalTurnChecks(t *testing.T, base quota.Ledger) {
	ctx := t.Context()
	fixture := wire.AgentToolFixture{Turn: 2, Name: "find_invoice", Arguments: `{"id":"private-id"}`, Result: `{"status":"fixture-alpha"}`}
	lookup := creatorToolStep{calls: []creatorToolCall{{"invoice", fixture.Name, fixture.Arguments, "fixture-alpha"}}}
	wrong := creatorToolStep{calls: []creatorToolCall{{"wrong", fixture.Name, `{"id":"other-id"}`, "no_matching_fixture"}}}
	done := creatorToolStep{text: "done"}
	// One tool iteration in turn two makes the assistant's second answer
	// model step three. Turn numbers must follow user turns throughout.
	withTool := func(id string) wire.AgentSuiteCase {
		return wire.AgentSuiteCase{
			ID: id, Prompt: "private-question-" + id, Answer: "done",
			Followups: []string{"private-followup-fetch", "private-followup-compare", "private-followup-finish"},
			ToolCalls: []wire.AgentToolFixture{fixture},
			TurnChecks: []wire.AgentTurnCheck{
				{Turn: 2, Grader: "json_equal", Answer: `{"state":"private-invoice","count":1}`},
				{Turn: 3, Grader: "contains", Answer: "private-draft.[ok]"},
			},
		}
	}
	valid := []creatorToolStep{{text: "private-draft-unchecked"}, lookup,
		{text: `{"count": 1, "state": "private-invoice"}`}, {text: "Status private-draft.[ok] confirmed"}, done}
	badText := slices.Clone(valid)
	badText[2].text = `{"count":2,"state":"private-invoice"}`
	badText[3].text = "Status private-draftXo confirmed"
	badTool := slices.Clone(valid)
	badTool[1] = wrong
	scenarios := []creatorToolCase{
		{
			test: wire.AgentSuiteCase{
				ID: "revise", Prompt: "private-question-revise", Correction: "private-coaching",
				Followups: []string{"private-followup-revise", "private-followup-confirm"}, Answer: "done",
				TurnChecks: []wire.AgentTurnCheck{{Turn: 1, Answer: "private-oracle-first"}, {Turn: 2, Answer: "private-draft-revised"}},
			},
			steps:  []creatorToolStep{{text: "private-draft-wrong"}, {text: "private-draft-revised"}, done},
			status: "FAILED", code: "turn_checks_mismatch",
		},
		{withTool("matched"), valid, "PASSED", "", 1, 1},
		{withTool("bad-text"), badText, "FAILED", "turn_checks_mismatch", 1, 1},
		{withTool("bad-tool"), badTool, "FAILED", "tool_calls_mismatch", 1, 0},
		{
			test: wire.AgentSuiteCase{
				ID: "wrong-final", Prompt: "private-question-final", Followups: []string{"private-followup-final"},
				TurnChecks: []wire.AgentTurnCheck{{Turn: 1, Answer: "private-draft-ready"}}, Answer: "private-oracle-final",
			},
			steps:  []creatorToolStep{{text: "private-draft-ready"}, done},
			status: "FAILED", code: "answer_mismatch",
		},
	}
	wantFailed := map[string][]int{"revise": {1}, "bad-text": {2, 3}}
	var cases []wire.AgentSuiteCase
	for _, tc := range scenarios {
		cases = append(cases, tc.test)
	}
	s, _, owner, agent, in := creatorEvalWorkerFixture(t, cases...)
	dir := openPerimeterAudit(t)
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("turn grading contacted a live tool")
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(remote.Close)
	names := []string{"find_invoice", "read_balance", "other_service"}
	var tools []api.RemoteToolSpec
	for _, name := range names {
		tools = append(tools, api.RemoteToolSpec{
			Name: name, Description: "Look up a record", Type: api.RemoteHTTP, EndpointURL: remote.URL + "/business",
			SigningSecret: "TRIAL_SECRET_REFERENCE", SideEffectClass: api.ReadOnly,
			ParametersSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}},"required":["id"]}`),
		})
	}
	v, err := registry.NewPostgres(s.db).Publish(ctx, owner, agent, registry.Version{
		SystemPrompt: "Answer using the available records.", MemoryPolicy: registry.NoMemory, RemoteTools: tools,
	}, 1)
	if err != nil {
		t.Fatal(err)
	}
	in.AgentVersion = v.Version
	s.config.Profiles.Worker.Tools = names
	s.config.Quota = quota.Limits{UserDailyTokens: 1_000_000, MaxRunToolCalls: 4}
	ledger := &creatorToolLedger{trialUsageProbe: trialUsageProbe{Ledger: base}}
	s.interopLedger = ledger
	var calls atomic.Int32
	clients := creatorToolModel(t, scenarios, &calls, remote.URL)
	clients.chat["trial"] = creatorTurnProbe{clients.chat["trial"], t}
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	s.roles.Gateway = true
	s.access = &access{userAuthority: keys[identity.Gateway]}
	server := httptest.NewServer(s.handler(func() bool { return true }))
	t.Cleanup(server.Close)
	token, err := keys[identity.Gateway].MintAccess(owner)
	if err != nil {
		t.Fatal(err)
	}
	path := agentAPIPrefix + "/agents/" + agent + "/eval-jobs"
	body, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var job wire.AgentEvalJob
	if err = json.Unmarshal(evalHTTP(t, server, "POST", path, token, body, 202), &job); err != nil || job.Total != len(cases) {
		t.Fatal("missing turn evaluation job", err)
	}
	var steps int
	for i, tc := range scenarios {
		claim, err := s.claimEvalCase(ctx)
		if err != nil || claim == nil || claim.index != i {
			t.Fatal("missing turn evaluation lease", i, err)
		}
		if err = s.executeEvalCase(ctx, clients, *claim); err != nil {
			t.Fatal(err)
		}
		steps += len(tc.steps)
		if int(calls.Load()) != steps {
			t.Fatalf("%s: expected %d cumulative model calls, got %d, reserved=%d settled=%d reserve_error=%T settle_error=%T",
				tc.test.ID, steps, calls.Load(), len(ledger.reservations), len(ledger.settled), ledger.reserveErr, ledger.settleErr)
		}
	}
	raw := evalHTTP(t, server, "GET", path+"/"+job.ID, token, nil, 200)
	var report wire.AgentEvalJob
	if err = json.Unmarshal(raw, &report); err != nil || report.Status != "COMPLETED" || report.Passed != 1 ||
		report.Failed != 4 || report.Errors != 0 || len(report.Cases) != len(scenarios) {
		t.Fatalf("incorrect turn evaluation summary %s %d/%d/%d %v", report.Status, report.Passed, report.Failed, report.Errors, err)
	}
	for i, tc := range scenarios {
		r := report.Cases[i]
		var checked []int
		for _, check := range tc.test.TurnChecks {
			checked = append(checked, check.Turn)
		}
		if r.ID != tc.test.ID || r.Status != tc.status || r.ErrorCode != tc.code ||
			!slices.Equal(r.CheckedTurns, checked) || !slices.Equal(r.FailedTurns, wantFailed[tc.test.ID]) {
			t.Errorf("%s: got %s %s, checked %v, failed %v", tc.test.ID, r.Status, r.ErrorCode, r.CheckedTurns, r.FailedTurns)
		}
		if !creatorToolExpectation(r, tc.test) || r.ToolCallsObserved != tc.observed || r.ToolCallsMatched != tc.matched {
			t.Errorf("%s: turn checks changed tool attribution", tc.test.ID)
		}
		n := int64(len(tc.steps))
		if r.Output != done.text || r.Steps != n || r.InputTokens == nil || *r.InputTokens != 11*n ||
			r.CachedTokens == nil || *r.CachedTokens != 2*n || r.OutputTokens == nil || *r.OutputTokens != 3*n ||
			r.CostMicros == nil || *r.CostMicros != 16*n {
			t.Errorf("%s: wrong final output or usage attribution", tc.test.ID)
		}
	}
	var stored []byte
	if err := s.db.QueryRowContext(ctx, "SELECT case_results FROM agent_eval_jobs WHERE id=$1", job.ID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	var persisted []wire.AgentEvalCaseResult
	if err := json.Unmarshal(stored, &persisted); err != nil || !reflect.DeepEqual(persisted, report.Cases) {
		t.Fatal("turn results differ between PostgreSQL and the public receipt", err)
	}
	segments, err := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	if err != nil || len(segments) != 1 {
		t.Fatal("expected an isolated audit segment", err)
	}
	audit, err := os.ReadFile(segments[0])
	if err != nil {
		t.Fatal(err)
	}
	for _, data := range [][]byte{raw, stored, audit} {
		for _, marker := range []string{"private-", "fixture-alpha", "other-id", "no_matching_fixture"} {
			if strings.Contains(string(data), marker) {
				t.Error("intermediate answers, grading keys or private trial details escaped the evaluation")
			}
		}
	}
	ledger.checkCharges(t, scenarios, owner, agent, job.ID)
}
