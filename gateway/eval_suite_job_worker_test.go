package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
	"github.com/redis/go-redis/v9"
)

func creatorEvalWorkerFixture(t *testing.T, cases ...wire.AgentSuiteCase) (*service, *clients, api.Scope, string, wire.AgentEvalJobInput) {
	t.Helper()
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	ctx := t.Context()
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	owner := api.Scope{TenantID: "fixture-" + newUUID(), UserID: "creator"}
	agent := "creator-reporter"
	if _, _, err := store.NewPostgres(db).EnsureDot(ctx, owner); err != nil {
		t.Fatal(err)
	}
	agents := registry.NewPostgres(db)
	if _, err := agents.Create(ctx, owner, registry.Definition{ID: agent, Visibility: registry.Public, Archetype: registry.TaskSpecialist},
		registry.Version{SystemPrompt: "Answer using my pinned agent.", MemoryPolicy: registry.NoMemory, ToolPolicy: registry.ToolPolicy{AllowedTools: []string{"read_artifact", "spawn_subagent"}}}); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		cases = []wire.AgentSuiteCase{
			{ID: "a", Prompt: "alpha", Answer: "alpha"},
			{ID: "b", Prompt: "bravo", Answer: "oracle-hidden"},
			{ID: "c", Prompt: "charlie contact@example.invalid", Answer: "charlie", Grader: "contains", MaxSteps: 2},
		}
	}
	suite, err := (wire.AgentSuiteInput{OperationID: "publish", Cases: cases}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(suite.Cases)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO evolution_agent_suites(user_id,agent_id,version,operation_id,digest,case_count,cases)
		SELECT owner_user_id,id,1,'publish',$2,$3,$4 FROM agent_definitions WHERE id=$1`, agent, suite.Digest, suite.CaseCount, string(raw)); err != nil {
		t.Fatal(err)
	}
	c := creatorTestClients(t, nil)
	s := &service{db: db, agents: agents, roles: Roles{Harness: true}, evalJobs: &agentEvalWorker{wake: make(chan struct{}, 1)}}
	return s, c, owner, agent, wire.AgentEvalJobInput{OperationID: newUUID(), AgentVersion: 1, SuiteVersion: 1, SuiteSHA256: suite.Digest}
}

func creatorTestClients(t *testing.T, price *providers.TokenPricing) *clients {
	t.Helper()
	routes := make(map[providers.Role][]string)
	for _, role := range []providers.Role{providers.DotChat, providers.Compactor, providers.DotRealtime, providers.Worker, providers.Judge, providers.MemoryEmbedding} {
		routes[role] = []string{"local"}
	}
	c, err := newClients(providers.Config{Routes: routes, Endpoints: map[string]providers.Endpoint{
		"local": {Protocol: "loopback", Model: "echo", Timeout: time.Second, MaxConcurrency: 2, Pricing: price},
	}}, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	return c
}

type creatorTrialSpy struct {
	providers.Loopback
	seen chan providers.ChatRequest
}

func (m creatorTrialSpy) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	select {
	case m.seen <- req:
	case <-ctx.Done():
		return ctx.Err()
	}
	return m.Loopback.Stream(ctx, req, emit)
}

func TestCreatorEvalWorkerLeaseFenceAndIsolation(t *testing.T) {
	s, c, o, agent, in := creatorEvalWorkerFixture(t)
	ctx := t.Context()
	spy := creatorTrialSpy{seen: make(chan providers.ChatRequest, 8)}
	c.chat["local"] = spy
	j, err := s.createAgentEvalJob(ctx, o, agent, in)
	if err != nil || j.Total != 3 || j.Status != "QUEUED" {
		t.Fatalf("create: %+v %v", j, err)
	}
	claim := func() *evalCaseClaim {
		t.Helper()
		w, err := s.claimEvalCase(ctx)
		if err != nil || w == nil {
			t.Fatal("no work", err)
		}
		return w
	}
	first := claim()
	if dup, err := s.claimEvalCase(ctx); err != nil || dup != nil {
		t.Fatal("live case claimed twice", err)
	}
	if err := s.executeEvalCase(ctx, c, *first); err != nil {
		t.Fatal(err)
	}
	stale := claim()
	if stale.index != 1 {
		t.Fatalf("did not persist first result: %+v", stale)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE agent_eval_jobs SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, j.ID); err != nil {
		t.Fatal(err)
	}
	taken := claim()
	if taken.epoch <= stale.epoch || taken.index != 1 {
		t.Fatal("takeover lost committed prefix")
	}
	if err := s.commitEvalCase(ctx, *stale, wire.AgentEvalCaseResult{ID: "stale", Status: "PASSED"}); err != nil {
		t.Fatal(err)
	}
	if err := s.executeEvalCase(ctx, c, *taken); err != nil {
		t.Fatal(err)
	}
	if err := s.executeEvalCase(ctx, c, *claim()); err != nil {
		t.Fatal(err)
	}
	got, err := s.getAgentEvalJob(ctx, o, agent, j.ID)
	if err != nil || got.Completed != 3 || got.Passed != 2 || got.Failed != 1 || got.Errors != 0 || got.Status != "COMPLETED" ||
		got.Cases[1].ID != "b" || got.Cases[1].Output != "bravo" || strings.Contains(got.Cases[2].Output, "example.invalid") {
		t.Fatalf("results: %+v %v", got, err)
	}
	if len(spy.seen) != 3 {
		t.Fatalf("expected 3 model requests, got %d", len(spy.seen))
	}
	for i := range 3 {
		req := <-spy.seen
		raw, _ := json.Marshal(req.Messages)
		if !strings.Contains(string(raw), "my pinned agent") || strings.Contains(string(raw), "oracle-hidden") ||
			(i > 0 && strings.Contains(string(raw), "alpha")) || len(req.Tools) != 0 {
			t.Error("trial did not isolate the agent, tools or answer key")
		}
	}
	var sessions, events, runs int
	if err := s.db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM sessions),(SELECT count(*) FROM session_events),(SELECT count(*) FROM agent_runs)`).Scan(&sessions, &events, &runs); err != nil || sessions != 1 || events != 0 || runs != 0 {
		t.Fatalf("live data changed: sessions=%d events=%d runs=%d err=%v", sessions, events, runs, err)
	}
}

func TestCreatorEvalWorkerSignedGatewayToRuntime(t *testing.T) {
	s, c, o, agent, in := creatorEvalWorkerFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	anchor := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return anchor.Add(time.Since(anchor)) })
	if err != nil {
		t.Fatal(err)
	}
	s.runtimeAuthority = keys[identity.Runtime]
	s.startAgentEvalJobs(ctx, c)
	t.Cleanup(s.evalJobs.stop)
	mux := http.NewServeMux()
	s.mountBrain(mux)
	rpc := httptest.NewServer(mux)
	t.Cleanup(rpc.Close)
	brain, err := newBrainClient(rpc.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(brain.HTTP().CloseIdleConnections)
	ingress := &service{roles: Roles{Gateway: true}, brain: brain, access: &access{userAuthority: keys[identity.Gateway]}}
	server := httptest.NewServer(ingress.handler(func() bool { return true }))
	t.Cleanup(server.Close)
	token, err := keys[identity.Gateway].MintAccess(o)
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := keys[identity.Gateway].MintAccess(api.Scope{TenantID: "foreign", UserID: o.UserID})
	if err != nil {
		t.Fatal(err)
	}
	path := agentAPIPrefix + "/agents/" + agent + "/eval-jobs"
	body, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	evalHTTP(t, server, "POST", path, foreign, body, 404)
	extra := append(append([]byte{}, body[:len(body)-1]...), []byte(`,"model":"caller-override"}`)...)
	evalHTTP(t, server, "POST", path, token, extra, 400)
	var job wire.AgentEvalJob
	if err := json.Unmarshal(evalHTTP(t, server, "POST", path, token, body, 202), &job); err != nil || !validCallID(job.ID) {
		t.Fatal("invalid job receipt", err)
	}
	detail := path + "/" + job.ID
	evalHTTP(t, server, "GET", detail, foreign, nil, 404)
	for {
		var result wire.AgentEvalJob
		if err := json.Unmarshal(evalHTTP(t, server, "GET", detail, token, nil, 200), &result); err != nil {
			t.Fatal(err)
		}
		if result.Status == "COMPLETED" {
			if result.ID != job.ID || result.Passed != 2 || result.Failed != 1 || result.Completed != 3 || len(result.Cases) != 3 {
				t.Fatalf("incorrect public result: %+v", result)
			}
			if result.Cases[0].ErrorCode != "" || result.Cases[1].Status != "FAILED" ||
				result.Cases[1].ErrorCode != "answer_mismatch" || result.Cases[1].Output != "bravo" {
				t.Fatal("incorrect public grade diagnosis", result.Cases)
			}
			break
		}
		if result.Status != "QUEUED" && result.Status != "RUNNING" {
			t.Fatalf("unexpected state: %+v", result)
		}
		select {
		case <-ctx.Done():
			t.Fatal("job stalled")
		case <-time.After(20 * time.Millisecond):
		}
	}
	page := string(evalHTTP(t, server, "GET", path, token, nil, 200))
	if !strings.Contains(page, job.ID) || strings.Contains(page, `"cases"`) || strings.Contains(page, "bravo") {
		t.Fatal("index failed to restrict result details")
	}
	evalHTTP(t, server, "DELETE", detail, foreign, nil, 404)
	evalHTTP(t, server, "DELETE", detail, token, nil, 409)
	var replay wire.AgentEvalJob
	if err := json.Unmarshal(evalHTTP(t, server, "POST", path, token, body, 202), &replay); err != nil || replay.ID != job.ID || replay.Status != "COMPLETED" {
		t.Fatal("lost success response caused repeated inference", err)
	}
	in.AgentVersion++
	changed, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	evalHTTP(t, server, "POST", path, token, changed, 409)
}

func TestCreatorEvalWorkerCancellationAndRevision(t *testing.T) {
	s, c, o, agent, in := creatorEvalWorkerFixture(t)
	ctx := t.Context()
	job, err := s.createAgentEvalJob(ctx, o, agent, in)
	if err != nil {
		t.Fatal(err)
	}
	again, err := s.createAgentEvalJob(ctx, o, agent, in)
	if err != nil || again.ID != job.ID {
		t.Fatal("lost creation receipt", err)
	}
	in.OperationID = newUUID()
	if _, err := s.createAgentEvalJob(ctx, o, agent, in); !errors.Is(err, api.ErrConflict) {
		t.Fatal("owner queue exceeded", err)
	}
	other := o
	other.TenantID = "foreign"
	if _, err := s.getAgentEvalJob(ctx, other, agent, job.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("foreign job visible", err)
	}
	lease, err := s.claimEvalCase(ctx)
	if err != nil || lease == nil {
		t.Fatal(err)
	}
	if err := s.cancelAgentEvalJob(ctx, o, agent, job.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.commitEvalCase(ctx, *lease, wire.AgentEvalCaseResult{ID: "late", Status: "PASSED"}); err != nil {
		t.Fatal(err)
	}
	got, err := s.getAgentEvalJob(ctx, o, agent, job.ID)
	if err != nil || got.Status != "CANCELED" || got.Completed != 0 {
		t.Fatal("late commit after cancellation", got, err)
	}
	next, err := s.createAgentEvalJob(ctx, o, agent, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.agents.Publish(ctx, o, agent, registry.Version{SystemPrompt: "new revision"}, 1); err != nil {
		t.Fatal(err)
	}
	lease, err = s.claimEvalCase(ctx)
	if err != nil || lease == nil {
		t.Fatal(err)
	}
	if err := s.executeEvalCase(ctx, c, *lease); err != nil {
		t.Fatal(err)
	}
	got, err = s.getAgentEvalJob(ctx, o, agent, next.ID)
	if err != nil || got.Status != "FAILED" || got.FailureCode != "agent_changed" || got.Completed != 0 {
		t.Fatal("changed blueprint executed", got, err)
	}
}

type waitingCreatorTrial struct {
	providers.Loopback
	started chan struct{}
	stopped chan struct{}
}

func (m waitingCreatorTrial) Stream(ctx context.Context, _ providers.ChatRequest, _ func(providers.ChatDelta) error) error {
	close(m.started)
	<-ctx.Done()
	close(m.stopped)
	return ctx.Err()
}

func TestCreatorEvalWorkerStopResumeAndRemoteCancel(t *testing.T) {
	s, c, o, agent, in := creatorEvalWorkerFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	gate := waitingCreatorTrial{started: make(chan struct{}), stopped: make(chan struct{})}
	c.chat["local"] = gate
	s.startAgentEvalJobs(ctx, c)
	t.Cleanup(s.evalJobs.stop)
	created, err := s.createAgentEvalJob(ctx, o, agent, in)
	if err != nil {
		t.Fatal(err)
	}
	wait := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatal("timed out waiting for creator worker")
		}
	}
	wait(gate.started)
	s.evalJobs.stop()
	wait(gate.stopped)
	got, err := s.getAgentEvalJob(ctx, o, agent, created.ID)
	if err != nil || got.Status != "QUEUED" || got.Completed != 0 {
		t.Fatalf("drain: %+v %v", got, err)
	}

	// A newly started Runtime must find the job without another notification.
	peer := &service{roles: Roles{Harness: true}, db: s.db, agents: s.agents}
	gate = waitingCreatorTrial{started: make(chan struct{}), stopped: make(chan struct{})}
	c.chat["local"] = gate
	peer.startAgentEvalJobs(ctx, c)
	t.Cleanup(peer.evalJobs.stop)
	wait(gate.started)
	if err := s.cancelAgentEvalJob(ctx, o, agent, created.ID); err != nil {
		t.Fatal(err)
	}
	wait(gate.stopped)
	peer.evalJobs.stop()
	got, err = s.getAgentEvalJob(ctx, o, agent, created.ID)
	if err != nil || got.Status != "CANCELED" || got.Completed != 0 {
		t.Fatalf("remote cancel: %+v %v", got, err)
	}
}

func TestCreatorEvalWorkerSummaryAndRetryLimit(t *testing.T) {
	s, c, o, agent, in := creatorEvalWorkerFixture(t)
	ctx := t.Context()
	job, err := s.createAgentEvalJob(ctx, o, agent, in)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		lease, err := s.claimEvalCase(ctx)
		if err != nil || lease == nil {
			t.Fatal("missing claim", err)
		}
		if i < 3 {
			if _, err := s.db.ExecContext(ctx, `UPDATE agent_eval_jobs SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, job.ID); err != nil {
				t.Fatal(err)
			}
		} else if err := s.executeEvalCase(ctx, c, *lease); err != nil {
			t.Fatal(err)
		}
	}
	list, err := s.listAgentEvalJobs(ctx, o, agent)
	if err != nil || len(list) != 1 || list[0].Status != "FAILED" || list[0].FailureCode != "retry_exhausted" || list[0].Cases != nil {
		t.Fatalf("unbounded crash recovery: %+v %v", list, err)
	}
}

func TestCreatorEvalWorkerSnippet(t *testing.T) {
	got, cut := evalJobSnippet("a\x00"+"测试用户@example.invalid "+strings.Repeat("中", 2000), 4096)
	if !cut || len(got) > 4096 || strings.ContainsAny(got, "\x00\ufffd") {
		t.Errorf("incorrect truncation: %d", len(got))
	}
	got, _ = evalJobSnippet("a@example.invalid", 4096)
	if got != "[redacted]" {
		t.Error("personal identifier persisted")
	}
}

type billedTrialModel struct {
	providers.Loopback
	calls chan struct{}
}

type unexpectedTrialTool struct{ providers.Loopback }

func (unexpectedTrialTool) Stream(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "tool", Name: "unexpected"}}})
}

func TestCreatorEvalWorkerRejectsUnexpectedTool(t *testing.T) {
	m := textTrialModel{provider: unexpectedTrialTool{}}
	if _, err := m.Complete(t.Context(), providers.ChatRequest{Tools: []providers.ToolDefinition{{Name: "unexpected"}}}); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("unapproved tool schema reached provider: %v", err)
	}
	err := m.Stream(t.Context(), providers.ChatRequest{}, func(providers.ChatDelta) error {
		t.Fatal("unsolicited tool reached dispatch")
		return nil
	})
	if !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
}

func (m billedTrialModel) Stream(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	m.calls <- struct{}{}
	if err := emit(providers.ChatDelta{Text: "alpha"}); err != nil {
		return err
	}
	return emit(providers.ChatDelta{FinishReason: "stop", Usage: &providers.Usage{InputTokens: 5, CachedPromptTokens: 2, OutputTokens: 3, TotalTokens: 8}})
}

type trialUsageProbe struct {
	quota.Ledger
	reservations []quota.Reservation
	settled      []int64
	settledOps   []string
	reserveErr   error
	settleErr    error
}

func (l *trialUsageProbe) Reserve(ctx context.Context, scope quota.Scope, limits quota.Limits, charge quota.Charge) (quota.Reservation, error) {
	r, err := l.Ledger.Reserve(ctx, scope, limits, charge)
	if err == nil {
		l.reservations = append(l.reservations, r)
	} else {
		l.reserveErr = err
	}
	return r, err
}

func (l *trialUsageProbe) Settle(ctx context.Context, r quota.Reservation, total int64) error {
	if err := l.Ledger.Settle(ctx, r, total); err != nil {
		l.settleErr = err
		return err
	}
	l.settled = append(l.settled, total)
	l.settledOps = append(l.settledOps, r.Charge.Operation)
	return nil
}

func TestCreatorEvalWorkerBillsCreatorOnce(t *testing.T) {
	creatorQuotaBackends(t, testCreatorTrialBudget)
}

func creatorQuotaBackends(t *testing.T, test func(*testing.T, quota.Ledger)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) { test(t, quota.NewMemory()) })
	t.Run("valkey", func(t *testing.T) {
		addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
		if addr == "" {
			t.Skip("set LAMP_TEST_VALKEY_ADDR")
		}
		cache := redis.NewClient(&redis.Options{Addr: addr})
		t.Cleanup(func() { cache.Close() })
		test(t, quota.NewValkey(cache))
	})
}

func testCreatorTrialBudget(t *testing.T, base quota.Ledger) {
	t.Helper()
	s, c, o, agent, in := creatorEvalWorkerFixture(t)
	ctx := t.Context()
	model := billedTrialModel{calls: make(chan struct{}, 4)}
	c.chat["local"] = model
	ledger := &trialUsageProbe{Ledger: base}
	s.interopLedger = ledger
	s.config.Quota = quota.Limits{UserDailyTokens: 16000}
	j, err := s.createAgentEvalJob(ctx, o, agent, in)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if i == 1 {
			s.config.Quota.UserDailyTokens = 8
		}
		lease, err := s.claimEvalCase(ctx)
		if err != nil || lease == nil {
			t.Fatal(err)
		}
		if err := s.executeEvalCase(ctx, c, *lease); err != nil {
			t.Fatal(err)
		}
	}
	if len(model.calls) != 1 || len(ledger.reservations) != 1 || len(ledger.settled) != 1 || ledger.settled[0] != 8 {
		t.Fatalf("calls=%d reservations=%d settlement=%v", len(model.calls), len(ledger.reservations), ledger.settled)
	}
	scope := ledger.reservations[0].Scope
	if scope.Tenant != o.TenantID || scope.User != o.UserID || scope.Agent != agent || scope.App != "" || scope.Run != "agent-eval:"+j.ID+":0" {
		t.Fatal("trial billing was detached from the authenticated owner")
	}
	got, err := s.getAgentEvalJob(ctx, o, agent, j.ID)
	if err != nil || got.Completed != 2 || got.Passed != 1 || got.Errors != 1 || got.Cases[1].ErrorCode != "quota_exceeded" {
		t.Fatalf("quota result: %+v %v", got, err)
	}
	r := got.Cases[0]
	if r.InputTokens == nil || *r.InputTokens != 5 || r.CachedTokens == nil || *r.CachedTokens != 2 || r.OutputTokens == nil || *r.OutputTokens != 3 || r.CostMicros != nil {
		t.Fatal("trial receipt did not match provider usage")
	}
}
