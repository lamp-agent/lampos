package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/attribute"
)

func TestCreatorEvalWorkerConcurrentReceipt(t *testing.T) {
	s, _, o, agent, in := creatorEvalWorkerFixture(t)
	ctx := t.Context()
	type receipt struct {
		job wire.AgentEvalJob
		err error
	}
	ch := make(chan receipt, 8)
	for range cap(ch) {
		go func() {
			j, err := s.createAgentEvalJob(ctx, o, agent, in)
			ch <- receipt{j, err}
		}()
	}
	id := ""
	for range cap(ch) {
		r := <-ch
		if r.err != nil || r.job.ID == "" || (id != "" && id != r.job.ID) {
			t.Fatalf("concurrent replay: %s %v", r.job.ID, r.err)
		}
		id = r.job.ID
	}
	changed := in
	changed.SuiteVersion++
	if _, err := s.createAgentEvalJob(ctx, o, agent, changed); !errors.Is(err, api.ErrConflict) {
		t.Fatal("reused operation with different suite", err)
	}
	for range 2 {
		if err := s.cancelAgentEvalJob(ctx, o, agent, id); err != nil {
			t.Fatal(err)
		}
	}
	replayed, err := s.createAgentEvalJob(ctx, o, agent, in)
	if err != nil || replayed.ID != id || replayed.Status != "CANCELED" {
		t.Fatal("reopened canceled job", err)
	}
	if claim, err := s.claimEvalCase(ctx); err != nil || claim != nil {
		t.Fatal("canceled receipt reached worker", err)
	}
}

func TestCreatorEvalWorkerBoundPaidDrains(t *testing.T) {
	s, c, o, agent, in := creatorEvalWorkerFixture(t, wire.AgentSuiteCase{
		ID: "drain", Prompt: "hello", Followups: []string{"follow up"}, Answer: "alpha",
	})
	ctx := t.Context()
	ledger := &trialUsageProbe{Ledger: quota.NewMemory()}
	s.interopLedger = ledger
	s.config.Quota = quota.Limits{UserDailyTokens: 100000}
	job, err := s.createAgentEvalJob(ctx, o, agent, in)
	if err != nil {
		t.Fatal(err)
	}
	// Before a model dispatch a graceful drain can return the attempt.
	first, err := s.claimEvalCase(ctx)
	if err != nil || first == nil {
		t.Fatal(err)
	}
	if err := s.endEvalCase(ctx, *first, ""); err != nil {
		t.Fatal(err)
	}
	// Once the provider has run, a rolling restart cannot reset the
	// per-case retry limit and charge the same conversation indefinitely.
	for i := 1; i <= 4; i++ {
		claim, err := s.claimEvalCase(ctx)
		if err != nil || claim == nil || claim.attempts != i {
			t.Fatal("attempt", i, err)
		}
		work, cancel := context.WithCancel(ctx)
		c.chat["local"] = interruptedFollowup{billedTrialModel: billedTrialModel{calls: make(chan struct{}, 1)}, cancel: cancel}
		err = s.executeEvalCase(work, c, *claim)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.getAgentEvalJob(ctx, o, agent, job.ID)
	if err != nil || got.Status != "FAILED" || got.FailureCode != "retry_exhausted" || got.Completed != 0 ||
		len(ledger.reservations) != 6 || len(ledger.settled) != 3 {
		t.Fatalf("repeated drain: %+v, reserved=%d settled=%d err=%v", got, len(ledger.reservations), len(ledger.settled), err)
	}
}

func TestCreatorEvalWorkerTakeoverAfterInference(t *testing.T) {
	s, _, o, agent, in := creatorEvalWorkerFixture(t, wire.AgentSuiteCase{ID: "retry", Prompt: "billing check", Answer: "alpha"})
	ctx := t.Context()
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	obs, err := telemetry.Init(ctx, "creator-retry", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if err := obs.Shutdown(cleanup); err != nil {
			t.Error(err)
		}
	})
	c := creatorTestClients(t, &providers.TokenPricing{Input: 1_000_000, Cached: 500_000, Output: 2_000_000})
	c.chat["local"] = billedTrialModel{calls: make(chan struct{}, 3)}
	ledger := &trialUsageProbe{Ledger: quota.NewMemory()}
	s.interopLedger = ledger
	s.config.Quota = quota.Limits{UserDailyTokens: 100000}
	job, err := s.createAgentEvalJob(ctx, o, agent, in)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := s.agents.Get(ctx, o, agent, in.AgentVersion)
	if err != nil {
		t.Fatal(err)
	}
	// Lose the first worker after receiving the bill but before committing
	// the grade. Its late result must remain fenced, even during a drain.
	drain, cancel := context.WithCancel(ctx)
	cancel()
	for attempt := 1; attempt <= 2; attempt++ {
		claim, err := s.claimEvalCase(ctx)
		if err != nil || claim == nil || claim.attempts != attempt {
			t.Fatal("missing lease", attempt, err)
		}
		cases, err := claim.suite.TargetedCases()
		if err != nil {
			t.Fatal(err)
		}
		var selected eval.Case
		if err := json.Unmarshal(cases[0], &selected); err != nil {
			t.Fatal(err)
		}
		r := s.runCreatorTrial(ctx, c, *claim, snap, selected)
		if r.Status != "PASSED" || r.CostMicros == nil || *r.CostMicros != 10 {
			t.Fatalf("unmeasured trial: %+v", r)
		}
		if attempt == 1 {
			if _, err := s.db.ExecContext(ctx, `UPDATE agent_eval_jobs SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, job.ID); err != nil {
				t.Fatal(err)
			}
			r.Output = "expired result"
		}
		if err := s.finishEvalCase(drain, *claim, r); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.getAgentEvalJob(ctx, o, agent, job.ID)
	if err != nil || got.Status != "COMPLETED" || len(got.Cases) != 1 || got.Cases[0].Output != "alpha" ||
		got.Cases[0].CostMicros == nil || *got.Cases[0].CostMicros != 10 || len(ledger.settled) != 2 ||
		ledger.settledOps[0] == ledger.settledOps[1] || ledger.reservations[0].Scope != ledger.reservations[1].Scope {
		t.Fatalf("takeover: %+v, settlement count=%d err=%v", got, len(ledger.settled), err)
	}
	var attempts int
	for _, span := range obs.Recorder.Ended() {
		if span.Name() != "lamp.eval.creator_attempt" {
			continue
		}
		attempts++
		attrs := attribute.NewSet(span.Attributes()...)
		for key, want := range map[attribute.Key]attribute.Value{
			"lamp.run_id":                 attribute.StringValue(job.ID),
			"lamp.eval.case_index":        attribute.IntValue(0),
			"lamp.eval.attempt":           attribute.IntValue(attempts),
			"lamp.eval.lease_epoch":       attribute.IntValue(attempts),
			"lamp.eval.priced_steps":      attribute.IntValue(1),
			"lamp.eval.known_cost_micros": attribute.IntValue(10),
		} {
			if got, ok := attrs.Value(key); !ok || got != want {
				t.Errorf("%s=%v want %v", key, got, want)
			}
		}
	}
	if attempts != 2 {
		t.Errorf("expected one span per attempt, got %d", attempts)
	}
}

func TestCreatorEvalWorkerGradeDiagnostics(t *testing.T) {
	s, c, o, agent, in := creatorEvalWorkerFixture(t,
		wire.AgentSuiteCase{ID: "shape", Grader: "json_equal", Prompt: "not-json", Answer: `{"id":1}`},
		wire.AgentSuiteCase{ID: "literal", Grader: "contains", Prompt: "abc", Answer: "a.*"},
		wire.AgentSuiteCase{ID: "both", Prompt: "A", Followups: []string{"B"}, MaxSteps: 1, Answer: "A"},
		wire.AgentSuiteCase{ID: "exact", Prompt: "one  TWO", Answer: "ONE two"},
		wire.AgentSuiteCase{ID: "json", Grader: "json_equal", Prompt: `{"a":1,"b":"GO"}`, Answer: `{"b":"go","a":1.0}`})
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
	got, err := s.getAgentEvalJob(ctx, o, agent, job.ID)
	if err != nil || got.Passed != 2 || got.Failed != 3 || got.Errors != 0 || len(got.Cases) != 5 {
		t.Fatalf("diagnostics: %+v %v", got, err)
	}
	for i, code := range []string{"invalid_json_output", "required_text_missing", "answer_and_step_limit", "", ""} {
		if got.Cases[i].ErrorCode != code || got.Cases[i].Output == "" {
			t.Errorf("diagnostic %d: %+v", i, got.Cases[i])
		}
	}
}
