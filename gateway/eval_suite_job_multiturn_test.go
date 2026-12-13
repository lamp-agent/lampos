package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/providers"
)

func TestCreatorEvalWorkerFollowups(t *testing.T) {
	creatorQuotaBackends(t, testCreatorTrialFollowups)
}

type creatorFlakyPrimary struct {
	providers.Loopback
	calls atomic.Int32
}

func (p *creatorFlakyPrimary) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	if p.calls.Add(1) <= 2 {
		return context.DeadlineExceeded
	}
	return p.Loopback.Stream(ctx, req, emit)
}

func TestCreatorEvalActualModelAcrossFailover(t *testing.T) {
	t.Run("different models", func(t *testing.T) { testCreatorSelection(t, false) })
	t.Run("same model different effort", func(t *testing.T) { testCreatorSelection(t, true) })
}

func testCreatorSelection(t *testing.T, effort bool) {
	s, _, owner, agent, in := creatorEvalWorkerFixture(t,
		wire.AgentSuiteCase{ID: "backup", Prompt: "a", Answer: "a"},
		wire.AgentSuiteCase{ID: "mixed", Prompt: "b", Followups: []string{"c"}, Answer: "c"},
		wire.AgentSuiteCase{ID: "preferred", Prompt: "d", Answer: "d"})
	routes := map[providers.Role][]string{}
	for _, role := range []providers.Role{providers.DotChat, providers.Worker, providers.Compactor,
		providers.MemoryEmbedding, providers.DotRealtime, providers.Judge} {
		routes[role] = []string{"first", "second"}
	}
	endpoints := map[string]providers.Endpoint{
		"first":  {Protocol: "loopback", Model: "preferred-model", Timeout: time.Second, MaxConcurrency: 1},
		"second": {Protocol: "loopback", Model: "backup-model", Timeout: time.Second, MaxConcurrency: 1},
	}
	wantModels := []string{"backup-model", "", "preferred-model"}
	wantEfforts := []string{"", "", ""}
	if effort {
		routes[providers.DotChat], routes[providers.Worker] = []string{"primary", "backup"}, []string{"primary", "backup"}
		endpoints["primary"] = providers.Endpoint{Protocol: "openai-chat", Model: "same-model", ReasoningEffort: "high", BaseURL: "https://primary.invalid/v1", Timeout: time.Second, MaxConcurrency: 1}
		endpoints["backup"] = providers.Endpoint{Protocol: "openai-chat", Model: "same-model", ReasoningEffort: "none", BaseURL: "https://backup.invalid/v1", Timeout: time.Second, MaxConcurrency: 1}
		wantModels = []string{"same-model", "", "same-model"}
		wantEfforts = []string{"none", "", "high"}
	}
	c, err := newClients(providers.Config{Routes: routes, Endpoints: endpoints}, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	if effort {
		c.chat["primary"], c.chat["backup"] = &creatorFlakyPrimary{}, providers.Loopback{}
	} else {
		c.chat["first"] = &creatorFlakyPrimary{}
	}
	s.interopLedger = quota.NewMemory()
	ctx := t.Context()
	job, err := s.createAgentEvalJob(ctx, owner, agent, in)
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		lease, err := s.claimEvalCase(ctx)
		if err != nil || lease == nil {
			t.Fatal("claim evaluation case", err)
		}
		if err := s.executeEvalCase(ctx, c, *lease); err != nil {
			t.Fatal(err)
		}
	}
	report, err := s.getAgentEvalJob(ctx, owner, agent, job.ID)
	if err != nil || report.Passed != 3 || len(report.Cases) != 3 {
		t.Fatalf("unexpected eval report: %+v %v", report, err)
	}
	for i, want := range wantModels {
		if got := report.Cases[i].ReasoningEffort; got != wantEfforts[i] {
			t.Errorf("case %d recorded effort %q, want %q", i, got, wantEfforts[i])
		}
		if got := report.Cases[i].Model; got != want {
			t.Errorf("case %d recorded model %q, want %q", i, got, want)
		}
	}
}

func testCreatorTrialFollowups(t *testing.T, base quota.Ledger) {
	conversation := func(id, answer string, maxSteps int) wire.AgentSuiteCase {
		return wire.AgentSuiteCase{ID: id, Prompt: "question-turn-1",
			Followups: []string{"question-turn-2", "question-turn-3", "question-turn-4"},
			Answer:    answer, MaxSteps: maxSteps}
	}
	s, _, o, agent, in := creatorEvalWorkerFixture(t,
		conversation("last", "answer-turn-4", 4),
		conversation("first", "answer-turn-1", 0),
		conversation("over", "answer-turn-4", 3),
		conversation("limited", "answer-turn-2", 0))
	// Use the deployed wire adapter against a deterministic local endpoint.
	// Two cumulative usage snapshots for a single inference must be counted once.
	var calls, caseCalls atomic.Int32
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages json.RawMessage   `json:"messages"`
			Stream   bool              `json:"stream"`
			Tools    []json.RawMessage `json:"tools"`
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || !req.Stream || len(req.Tools) != 0 {
			t.Error("unexpected creator model request")
			http.Error(w, "bad request", 400)
			return
		}
		calls.Add(1)
		turn := int(caseCalls.Add(1))
		messages := string(req.Messages)
		for n := 1; n <= 4; n++ {
			if strings.Contains(messages, fmt.Sprintf("question-turn-%d", n)) != (n <= turn) ||
				strings.Contains(messages, fmt.Sprintf("answer-turn-%d", n)) != (n < turn) {
				t.Errorf("conversation history or answer isolation broken at turn %d for message %d", turn, n)
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, `data: {"choices":[{"delta":{"content":"answer-turn-%d"},"finish_reason":"stop"}],"usage":{"prompt_tokens":%d,"completion_tokens":1,"total_tokens":%d,"prompt_tokens_details":{"cached_tokens":2}}}

data: {"choices":[],"usage":{"prompt_tokens":%d,"completion_tokens":3,"total_tokens":%d,"prompt_tokens_details":{"cached_tokens":2}}}

data: [DONE]

`, turn, 10+turn, 11+turn, 10+turn, 13+turn)
	}))
	t.Cleanup(endpoint.Close)
	c, err := newClients(providers.Config{
		Routes: map[providers.Role][]string{
			providers.DotChat: {"metered"}, providers.Worker: {"metered"}, providers.Compactor: {"metered"},
			providers.MemoryEmbedding: {"local"}, providers.DotRealtime: {"local"}, providers.Judge: {"local"},
		},
		Endpoints: map[string]providers.Endpoint{
			"metered": {Protocol: "openai-chat", Model: "test-model", BaseURL: endpoint.URL + "/v1", Timeout: 5 * time.Second,
				MaxConcurrency: 1, Pricing: &providers.TokenPricing{Input: 1_000_000, Cached: 500_000, Output: 2_000_000}},
			"local": {Protocol: "loopback", Model: "echo", Timeout: time.Second, MaxConcurrency: 1},
		},
	}, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	ledger := &trialUsageProbe{Ledger: base}
	s.interopLedger = ledger
	s.config.Quota = quota.Limits{UserDailyTokens: 100000, MaxRunSteps: 4}
	job, err := s.createAgentEvalJob(ctx, o, agent, in)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []int{4, 4, 4, 2} {
		if i == 3 {
			s.config.Quota.MaxRunSteps = 2
		}
		lease, err := s.claimEvalCase(ctx)
		if err != nil || lease == nil || lease.index != i {
			t.Fatal("missing conversation", i, err)
		}
		// A short trial must not offset the next conversation's answers and
		// turn a missing request into a cascade of false isolation failures.
		caseCalls.Store(0)
		reserved, settled := len(ledger.reservations), len(ledger.settled)
		ledger.reserveErr, ledger.settleErr = nil, nil
		if err := s.executeEvalCase(ctx, c, *lease); err != nil {
			t.Fatal(err)
		}
		gotCalls := int(caseCalls.Load())
		gotReserved, gotSettled := len(ledger.reservations)-reserved, len(ledger.settled)-settled
		if gotCalls != want || gotReserved != want || gotSettled != want {
			t.Fatalf("case %d: want %d steps, got calls=%d reserved=%d settled=%d reserve_error=%T settle_error=%T",
				i, want, gotCalls, gotReserved, gotSettled, ledger.reserveErr, ledger.settleErr)
		}
	}
	got, err := s.getAgentEvalJob(ctx, o, agent, job.ID)
	if err != nil || got.Status != "COMPLETED" || len(got.Cases) != 4 || got.Passed != 1 || got.Failed != 2 || got.Errors != 1 {
		t.Fatalf("conversation grading: %+v %v", got, err)
	}
	for i, status := range []string{"PASSED", "FAILED", "FAILED", "ERROR"} {
		r := got.Cases[i]
		var steps, input, cached, output, micros int64 = 4, 50, 8, 12, 70
		answer, code := "answer-turn-4", []string{"", "answer_mismatch", "step_limit_exceeded", "quota_exceeded"}[i]
		if i == 3 {
			steps, input, cached, output, micros = 2, 23, 4, 6, 33
			answer = ""
		}
		if r.Status != status || r.Output != answer || r.ErrorCode != code || r.Steps != steps ||
			r.InputTokens == nil || *r.InputTokens != input || r.CachedTokens == nil || *r.CachedTokens != cached ||
			r.OutputTokens == nil || *r.OutputTokens != output || r.CostMicros == nil || *r.CostMicros != micros {
			raw, _ := json.Marshal(r)
			t.Errorf("unexpected receipt: %s", raw)
		}
	}
	if calls.Load() != 14 || len(ledger.reservations) != 14 || len(ledger.settled) != 14 {
		t.Fatalf("calls=%d reservations=%d settled=%v", calls.Load(), len(ledger.reservations), ledger.settled)
	}
	seen := make(map[string]bool)
	for i, res := range ledger.reservations {
		op := res.Charge.Operation
		if seen[op] || !strings.HasPrefix(op, "model:") || ledger.settledOps[i] != op ||
			ledger.settled[i] != int64(14+i%4) || res.Scope.Run != fmt.Sprintf("agent-eval:%s:%d", job.ID, i/4) {
			t.Errorf("incorrect charge at step %d", i)
		}
		seen[op] = true
	}
}

type interruptedFollowup struct {
	billedTrialModel
	cancel context.CancelFunc
}

func (m interruptedFollowup) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	if len(m.calls) == 0 {
		return m.billedTrialModel.Stream(ctx, req, emit)
	}
	m.cancel()
	return context.Canceled
}

func TestCreatorEvalWorkerInterruptedFollowup(t *testing.T) {
	s, c, o, agent, in := creatorEvalWorkerFixture(t, wire.AgentSuiteCase{
		ID: "interrupted", Prompt: "start", Followups: []string{"continue"}, Answer: "alpha",
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c.chat["local"] = interruptedFollowup{billedTrialModel: billedTrialModel{calls: make(chan struct{}, 1)}, cancel: cancel}
	ledger := &trialUsageProbe{Ledger: quota.NewMemory()}
	s.interopLedger = ledger
	s.config.Quota = quota.Limits{UserDailyTokens: 100000}
	if _, err := s.createAgentEvalJob(ctx, o, agent, in); err != nil {
		t.Fatal(err)
	}
	claim, err := s.claimEvalCase(ctx)
	if err != nil || claim == nil {
		t.Fatal("cannot lease conversation", err)
	}
	snap, err := s.agents.Get(ctx, o, agent, in.AgentVersion)
	if err != nil {
		t.Fatal(err)
	}
	cases, err := claim.suite.TargetedCases()
	if err != nil {
		t.Fatal(err)
	}
	var selected eval.Case
	if err := json.Unmarshal(cases[0], &selected); err != nil {
		t.Fatal(err)
	}
	// The incomplete call retains its reservation. Its missing usage must
	// not turn the first answer and cost into a complete conversation result.
	got := s.runCreatorTrial(ctx, c, *claim, snap, selected)
	if got.Steps != 2 || got.Status != "ERROR" || got.ErrorCode != "case_timeout" || got.Output != "" ||
		got.InputTokens != nil || got.OutputTokens != nil || got.CostMicros != nil ||
		len(ledger.reservations) != 2 || len(ledger.settled) != 1 || ledger.settled[0] != 8 {
		t.Fatalf("interrupted case: %+v, reservations=%d settled=%v", got, len(ledger.reservations), ledger.settled)
	}
}

func TestCreatorEvalWorkerPriceCompleteness(t *testing.T) {
	var c creatorTrialCost
	u := providers.Usage{InputTokens: 1, TotalTokens: 1}
	c.add(u.WithPricing(&providers.TokenPricing{}))
	if p := c.total(1); p == nil || *p != 0 {
		t.Fatal("free tariff missing")
	}
	c.add(u)
	if c.total(2) != nil {
		t.Fatal("unpriced endpoint appeared free")
	}
	c = creatorTrialCost{micros: math.MaxInt64, priced: 1}
	c.add(u.WithPricing(&providers.TokenPricing{Input: 1_000_000}))
	if c.total(2) != nil {
		t.Fatal("overflowing cost exported")
	}
}
