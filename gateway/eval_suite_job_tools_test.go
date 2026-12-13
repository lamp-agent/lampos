package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

// Tool reservations in a single assistant batch can arrive concurrently.
type creatorToolLedger struct {
	trialUsageProbe
	mu sync.Mutex
}

func (l *creatorToolLedger) Reserve(ctx context.Context, scope quota.Scope, limits quota.Limits, charge quota.Charge) (quota.Reservation, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.trialUsageProbe.Reserve(ctx, scope, limits, charge)
}

func (l *creatorToolLedger) Settle(ctx context.Context, r quota.Reservation, total int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.trialUsageProbe.Settle(ctx, r, total)
}

type creatorToolCall struct {
	// An empty result means the harness rejects the proposal before
	// dispatch, so it counts as observed without a tool reservation.
	id, name, args, result string
}
type creatorToolStep struct {
	text  string
	calls []creatorToolCall
}
type creatorToolCase struct {
	test              wire.AgentSuiteCase
	steps             []creatorToolStep
	status, code      string
	observed, matched int
}

func creatorToolScenarios() []creatorToolCase {
	const args = `{"id":"private-id","page":2}`
	a := wire.AgentToolFixture{Turn: 1, Name: "find_invoice", Arguments: args, Result: `{"status":"fixture-alpha"}`}
	b := wire.AgentToolFixture{Turn: 1, Name: "read_balance", Arguments: `{"id":"balance-id"}`, Result: `{"status":"fixture-beta"}`}
	c := wire.AgentToolFixture{Turn: 2, Name: a.Name, Arguments: args, Result: `{"status":"fixture-gamma"}`}
	unknown, hidden := a, a
	unknown.Name, hidden.Name = "not_published", "blocked_by_profile"
	one := func(id string, calls ...wire.AgentToolFixture) wire.AgentSuiteCase {
		test := wire.AgentSuiteCase{ID: id, Prompt: "private-question-" + id, Answer: "done", ToolCalls: calls}
		for _, f := range calls {
			if f.Turn == 2 {
				test.Followups = []string{"private-followup-" + id}
			}
		}
		return test
	}
	call := func(id string, f wire.AgentToolFixture, args, result string) creatorToolCall {
		return creatorToolCall{id, f.Name, args, result}
	}
	propose := func(calls ...creatorToolCall) creatorToolStep { return creatorToolStep{calls: calls} }
	mid, done := creatorToolStep{text: "next"}, creatorToolStep{text: "done"}
	match := call("first", a, `{ "page": 2, "id": "private-id" }`, "fixture-alpha")
	miss := call("wrong", a, `{"id":"other-id","page":2}`, "no_matching_fixture")
	rejected := creatorToolCall{id: "blocked", name: "unlisted_lookup", args: args}
	restraint := func(id string) wire.AgentSuiteCase {
		test := one(id)
		test.ExpectNoToolCalls = true
		test.Followups = []string{"private-followup-" + id}
		test.TurnChecks = []wire.AgentTurnCheck{{Turn: 1, Answer: "next"}}
		return test
	}
	return []creatorToolCase{
		{one("paired", a, b, c), []creatorToolStep{
			propose(call("balance", b, b.Arguments, "fixture-beta"), match), mid,
			propose(call("second", c, c.Arguments, "fixture-gamma")), done,
		}, "PASSED", "", 3, 3},
		{one("wrong-args", a), []creatorToolStep{propose(miss), done}, "FAILED", "tool_calls_mismatch", 1, 0},
		{one("wrong-turn", c), []creatorToolStep{propose(call("early", c, c.Arguments, "no_matching_fixture")), mid, done}, "FAILED", "tool_calls_mismatch", 1, 0},
		{one("unlisted", a), []creatorToolStep{propose(rejected), done}, "FAILED", "tool_calls_mismatch", 1, 0},
		{one("duplicate", a), []creatorToolStep{propose(match), propose(call("repeat", a, args, "no_matching_fixture")), done}, "FAILED", "tool_calls_mismatch", 2, 1},
		{one("missing", a), []creatorToolStep{done}, "FAILED", "tool_calls_mismatch", 0, 0},
		{one("both-wrong", a), []creatorToolStep{propose(miss), {text: "incorrect"}}, "FAILED", "tool_and_answer_mismatch", 1, 0},
		{one("unpublished", unknown), nil, "ERROR", "tool_configuration_invalid", 0, 0},
		{one("disabled", hidden), nil, "ERROR", "tool_configuration_invalid", 0, 0},
		{one("plain"), []creatorToolStep{done}, "PASSED", "", 0, 0},
		{restraint("filtered"), nil, "ERROR", "tool_configuration_invalid", 0, 0},
		{restraint("explain"), []creatorToolStep{mid, done}, "PASSED", "", 0, 0},
		{restraint("unnecessary"), []creatorToolStep{mid, propose(miss), done}, "FAILED", "tool_calls_mismatch", 1, 0},
		{restraint("refused"), []creatorToolStep{propose(rejected), mid, done}, "FAILED", "tool_calls_mismatch", 1, 0},
		{restraint("also-incorrect"), []creatorToolStep{propose(miss), mid, {text: "incorrect"}}, "FAILED", "tool_and_answer_mismatch", 1, 0},
	}
}

func creatorToolExpectation(r wire.AgentEvalCaseResult, test wire.AgentSuiteCase) bool {
	if !test.ChecksTools() || r.Status == "ERROR" {
		return r.ToolCallsExpected == nil
	}
	return r.ToolCallsExpected != nil && *r.ToolCallsExpected == len(test.ToolCalls)
}

// The model receives the published catalog with distractors. Match the
// response by tool_call_id so an unordered batch cannot swap two results.
func creatorToolModel(t *testing.T, cases []creatorToolCase, calls *atomic.Int32, remoteURL string) *clients {
	t.Helper()
	var positions [][2]int
	for i, tc := range cases {
		for step := range tc.steps {
			positions = append(positions, [2]int{i, step})
		}
	}
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pos := int(calls.Add(1)) - 1
		if pos >= len(positions) {
			t.Error("unexpected inference")
			http.Error(w, "unexpected", 400)
			return
		}
		i, n := positions[pos][0], positions[pos][1]
		tc := cases[i]
		var req struct {
			Stream   bool
			Tools    []struct{ Function struct{ Name string } }
			Messages []struct {
				Role    string
				Content json.RawMessage
				ID      string `json:"tool_call_id"`
			}
		}
		raw, err := io.ReadAll(r.Body)
		if err != nil || json.Unmarshal(raw, &req) != nil || !req.Stream {
			t.Error("invalid trial model request")
			http.Error(w, "invalid", 400)
			return
		}
		body := string(raw)
		staged := wire.HasToolStages(tc.test.ToolCalls)
		if staged {
			lower := strings.ToLower(body)
			for _, marker := range []string{"stage", "fixture_index", "fixture_turn", "tool_fixtures", "private-correction"} {
				if strings.Contains(lower, marker) {
					t.Errorf("%s step %d: hidden fixture metadata %q reached model", tc.test.ID, n, marker)
				}
			}
		}
		for _, marker := range []string{remoteURL, "TRIAL_SECRET_REFERENCE", "not_published", "expect_no_tool_calls", "offer_tools", "fixture_calls"} {
			if strings.Contains(body, marker) {
				t.Errorf("%s: live configuration reached model", tc.test.ID)
			}
		}
		var names []string
		for _, tool := range req.Tools {
			names = append(names, tool.Function.Name)
		}
		slices.Sort(names)
		var want []string
		if tc.test.ChecksTools() {
			want = []string{"find_invoice", "other_service", "read_balance"}
		}
		if tc.test.ExpectNoToolCalls {
			want = append([]string{"blocked_by_profile"}, want...)
		}
		if !slices.Equal(names, want) {
			t.Errorf("%s step %d: unexpected catalog %v", tc.test.ID, n, names)
		}
		prior := map[string]string{}
		followup := false
		for _, step := range tc.steps[:n] {
			for _, c := range step.calls {
				prior[c.id] = c.result
			}
			if step.text != "" {
				followup = true
			}
		}
		if !strings.Contains(body, tc.test.Prompt) || strings.Contains(body, "private-followup-") != followup {
			t.Errorf("%s step %d: missing prompt or premature follow-up", tc.test.ID, n)
		}
		if n == 0 && (strings.Contains(body, "private-id") || strings.Contains(body, "balance-id")) {
			t.Errorf("%s: expected arguments leaked before proposal", tc.test.ID)
		}
		if staged {
			for _, marker := range []string{"private-id", "balance-id", "other-id"} {
				proposed := slices.ContainsFunc(tc.steps[:n], func(s creatorToolStep) bool {
					return slices.ContainsFunc(s.calls, func(c creatorToolCall) bool { return strings.Contains(c.args, marker) })
				})
				if !proposed && strings.Contains(body, marker) {
					t.Errorf("%s step %d: next lookup arguments leaked before proposal", tc.test.ID, n)
				}
			}
		}
		for _, marker := range []string{"fixture-alpha", "fixture-beta", "fixture-gamma"} {
			allowed := false
			for _, v := range prior {
				allowed = allowed || v == marker
			}
			if strings.Contains(body, marker) != allowed {
				t.Errorf("%s step %d: fixture visibility mismatch for %s", tc.test.ID, n, marker)
			}
		}
		for _, m := range req.Messages {
			if m.Role != "tool" {
				continue
			}
			value, ok := prior[m.ID]
			if !ok || !strings.Contains(string(m.Content), value) || value == "" && strings.Contains(string(m.Content), "no_matching_fixture") {
				t.Errorf("%s step %d: incorrect tool result for %s", tc.test.ID, n, m.ID)
			}
			delete(prior, m.ID)
		}
		if len(prior) != 0 {
			t.Errorf("%s step %d: missing tool responses", tc.test.ID, n)
		}
		step := tc.steps[n]
		finish := "stop"
		delta := map[string]any{"content": step.text}
		if len(step.calls) > 0 {
			var batch []any
			for idx, c := range step.calls {
				batch = append(batch, map[string]any{"index": idx, "id": c.id, "type": "function", "function": map[string]string{"name": c.name, "arguments": c.args}})
			}
			delta, finish = map[string]any{"tool_calls": batch}, "tool_calls"
		}
		payload, _ := json.Marshal(delta)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, `data: {"choices":[{"index":0,"delta":%s,"finish_reason":"%s"}],"usage":{"prompt_tokens":11,"completion_tokens":1,"total_tokens":12,"prompt_tokens_details":{"cached_tokens":2}}}

data: {"choices":[],"usage":{"prompt_tokens":11,"completion_tokens":3,"total_tokens":14,"prompt_tokens_details":{"cached_tokens":2}}}

data: [DONE]

`, payload, finish)
	}))
	t.Cleanup(endpoint.Close)
	clients, err := newClients(providers.Config{
		Routes: map[providers.Role][]string{
			providers.DotChat: {"trial"}, providers.Worker: {"trial"}, providers.Compactor: {"trial"},
			providers.MemoryEmbedding: {"local"}, providers.DotRealtime: {"local"}, providers.Judge: {"local"},
		}, Endpoints: map[string]providers.Endpoint{
			"trial": {Protocol: "openai-chat", Model: "trial-model", BaseURL: endpoint.URL + "/v1", Timeout: 5 * time.Second, MaxConcurrency: 1, Pricing: &providers.TokenPricing{Input: 1_000_000, Cached: 500_000, Output: 2_000_000}},
			"local": {Protocol: "loopback", Model: "echo", Timeout: time.Second, MaxConcurrency: 1},
		},
	}, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	return clients
}

func TestCreatorEvalWorkerToolFixtures(t *testing.T) {
	creatorQuotaBackends(t, testCreatorToolFixtures)
}

func testCreatorToolFixtures(t *testing.T, base quota.Ledger) {
	ctx := t.Context()
	scenarios := creatorToolScenarios()
	var cases []wire.AgentSuiteCase
	for _, scenario := range scenarios {
		cases = append(cases, scenario.test)
	}
	s, _, owner, agent, in := creatorEvalWorkerFixture(t, cases...)
	auditDir := openPerimeterAudit(t)
	var remoteCalls, modelCalls atomic.Int32
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		remoteCalls.Add(1)
		http.Error(w, "offline trials must never contact this endpoint", 400)
	}))
	t.Cleanup(remote.Close)
	var tools []api.RemoteToolSpec
	for _, name := range []string{"find_invoice", "read_balance", "other_service", "blocked_by_profile"} {
		tools = append(tools, api.RemoteToolSpec{
			Name: name, Description: "Look up a record", Type: api.RemoteHTTP, EndpointURL: remote.URL + "/business",
			SigningSecret: "TRIAL_SECRET_REFERENCE", SideEffectClass: api.ReadOnly,
			ParametersSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"},"page":{"type":"integer"}},"required":["id"],"additionalProperties":false}`),
		})
	}
	v, err := registry.NewPostgres(s.db).Publish(ctx, owner, agent, registry.Version{SystemPrompt: "Answer using the available records.", MemoryPolicy: registry.NoMemory, RemoteTools: tools}, 1)
	if err != nil {
		t.Fatal(err)
	}
	in.AgentVersion = v.Version
	s.config.Profiles.Worker.Tools = []string{"find_invoice", "read_balance", "other_service"}
	s.config.Quota = quota.Limits{UserDailyTokens: 1_000_000, MaxRunToolCalls: 4}
	ledger := &creatorToolLedger{trialUsageProbe: trialUsageProbe{Ledger: base}}
	s.interopLedger = ledger
	clients := creatorToolModel(t, scenarios, &modelCalls, remote.URL)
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
	body, _ := json.Marshal(in)
	var job wire.AgentEvalJob
	if err := json.Unmarshal(evalHTTP(t, server, "POST", path, token, body, 202), &job); err != nil || job.Total != len(scenarios) {
		t.Fatal("missing job receipt", err)
	}
	var steps int
	for i, tc := range scenarios {
		if tc.test.ExpectNoToolCalls && tc.test.ID != "filtered" {
			// Only the fully authorized worker may grade restraint.
			s.config.Profiles.Worker.Tools = []string{"find_invoice", "read_balance", "other_service", "blocked_by_profile"}
		}
		claim, err := s.claimEvalCase(ctx)
		if err != nil || claim == nil || claim.index != i {
			t.Fatal("missing lease", i, err)
		}
		if err = s.executeEvalCase(ctx, clients, *claim); err != nil {
			t.Fatal(err)
		}
		steps += len(tc.steps)
		if int(modelCalls.Load()) != steps {
			report, readErr := s.getAgentEvalJob(ctx, owner, agent, job.ID)
			var code string
			if readErr == nil && len(report.Cases) > i {
				code = report.Cases[i].ErrorCode
			}
			t.Fatalf("%s: got %d cumulative model calls, expected %d, code=%q report_error=%T reserved=%d settled=%d reserve_error=%T settle_error=%T",
				tc.test.ID, modelCalls.Load(), steps, code, readErr, len(ledger.reservations), len(ledger.settled), ledger.reserveErr, ledger.settleErr)
		}
	}
	if remoteCalls.Load() != 0 {
		t.Fatal("offline trial reached business service")
	}
	raw := evalHTTP(t, server, "GET", path+"/"+job.ID, token, nil, 200)
	var stored []byte
	if err = s.db.QueryRowContext(ctx, "SELECT case_results FROM agent_eval_jobs WHERE id=$1", job.ID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	segments, err := filepath.Glob(filepath.Join(auditDir, "*.jsonl"))
	if err != nil || len(segments) != 1 {
		t.Fatal("missing isolated audit segment", err)
	}
	audit, err := os.ReadFile(segments[0])
	if err != nil {
		t.Fatal(err)
	}
	for _, marker := range []string{"fixture-alpha", "fixture-beta", "fixture-gamma", "private-id", "other-id", "balance-id", "private-question-", "private-followup-", "TRIAL_SECRET_REFERENCE", remote.URL, "no_matching_fixture", "not_published", "unlisted_lookup", "find_invoice", "read_balance"} {
		if strings.Contains(string(raw), marker) || strings.Contains(string(stored), marker) || strings.Contains(string(audit), marker) {
			t.Error("trial details persisted outside the private suite")
		}
	}
	var got wire.AgentEvalJob
	if err = json.Unmarshal(raw, &got); err != nil || got.Status != "COMPLETED" || got.Passed != 3 || got.Failed != 9 || got.Errors != 3 || len(got.Cases) != len(scenarios) {
		t.Fatalf("incorrect summary %s %d/%d/%d %v", got.Status, got.Passed, got.Failed, got.Errors, err)
	}
	var persisted []wire.AgentEvalCaseResult
	if json.Unmarshal(stored, &persisted) != nil || !reflect.DeepEqual(persisted, got.Cases) {
		t.Fatal("API response diverged from committed results")
	}
	for i, tc := range scenarios {
		r := got.Cases[i]
		n := int64(len(tc.steps))
		if r.ID != tc.test.ID || r.Status != tc.status || r.ErrorCode != tc.code || r.Steps != n || r.ToolCallsObserved != tc.observed || r.ToolCallsMatched != tc.matched {
			t.Errorf("%s: status=%s code=%s steps=%d observed/matched=%d/%d", tc.test.ID, r.Status, r.ErrorCode, r.Steps, r.ToolCallsObserved, r.ToolCallsMatched)
		}
		if !creatorToolExpectation(r, tc.test) {
			t.Errorf("%s: missing or unexpected tool expectation", tc.test.ID)
		}
		if n == 0 {
			if r.Output != "" || r.InputTokens != nil || r.CostMicros != nil {
				t.Error("invalid fixture started inference")
			}
			continue
		}
		if r.Output != tc.steps[n-1].text || r.Model != "trial-model" ||
			r.InputTokens == nil || *r.InputTokens != 11*n || r.CachedTokens == nil || *r.CachedTokens != 2*n ||
			r.OutputTokens == nil || *r.OutputTokens != 3*n || r.CostMicros == nil || *r.CostMicros != 16*n {
			t.Errorf("%s: wrong usage, pricing, or final answer", tc.test.ID)
		}
	}
	evalHTTP(t, server, "POST", path, token, body, 202)
	if claim, err := s.claimEvalCase(ctx); err != nil || claim != nil {
		t.Fatal("replayed admission queued new calls", err)
	}
	ledger.checkCharges(t, scenarios, owner, agent, job.ID)
}

func (ledger *creatorToolLedger) checkCharges(t *testing.T, scenarios []creatorToolCase, owner api.Scope, agent, jobID string) {
	t.Helper()
	ledger.mu.Lock()
	defer ledger.mu.Unlock()
	var steps, tools int
	charges := map[string][2]int{}
	for i, tc := range scenarios {
		for _, step := range tc.steps {
			run := fmt.Sprintf("agent-eval:%s:%d", jobID, i)
			count := charges[run]
			count[0]++
			steps++
			for _, c := range step.calls {
				if c.result != "" {
					count[1]++
					tools++
				}
			}
			charges[run] = count
		}
	}
	if len(ledger.reservations) != steps+tools || len(ledger.settled) != steps {
		t.Fatalf("wrong reservations=%d settlements=%d, want %d + %d tool charges", len(ledger.reservations), len(ledger.settled), steps, tools)
	}
	seen := map[string]bool{}
	model := 0
	for _, reservation := range ledger.reservations {
		op, scope := reservation.Charge.Operation, reservation.Scope
		if seen[op] || scope.Tenant != owner.TenantID || scope.User != owner.UserID || scope.Agent != agent || scope.App != "" {
			t.Error("duplicate charge or wrong quota owner")
		}
		seen[op] = true
		count := charges[scope.Run]
		if reservation.Charge.Tool {
			count[1]--
			charges[scope.Run] = count
			if !strings.HasPrefix(op, "tool:") {
				t.Error("missing tool operation ID")
			}
			continue
		}
		count[0]--
		charges[scope.Run] = count
		if model >= steps || !strings.HasPrefix(op, "model:") || ledger.settledOps[model] != op || ledger.settled[model] != 14 {
			t.Fatal("model receipt was not settled exactly once")
		}
		model++
	}
	if model != steps {
		t.Fatal("missing model charges")
	}
	for _, n := range charges {
		if n != [2]int{} {
			t.Error("charges assigned to the wrong case")
		}
	}
}
