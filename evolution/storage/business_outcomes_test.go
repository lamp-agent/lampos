package storage

import (
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/harness/store"
)

// Use admitted business turns and the real backend receipt writer. Isolate
// only the offline campaign, which is exercised by the platform suite.
func outcomeCanary(t *testing.T) (businessFixture, store.IngressReceipt, store.IngressReceipt) {
	t.Helper()
	tools := orderFixtureTools()
	tools[0].Name, tools[0].Description, tools[0].SideEffectClass = "cancel_order", "Cancel an order", api.ExternalMutation
	f := newBusinessFixtureWithTools(t, tools)
	f.storage = f.storage.WithToolReplayPolicy(wire.ToolReplayDisabled)
	input := suiteInput()
	input.OperationID, input.ExpectedVersion = "cancellations", 1
	input.Cases[0] = wire.AgentSuiteCase{
		ID: "cancel", Prompt: "Cancel order A", Answer: "Cancelled",
		ToolCalls: []wire.AgentToolFixture{{Turn: 1, Stage: 1, Name: "cancel_order", Arguments: `{"id":"A"}`, Result: `{"ok":true}`}},
		StateCheck: &wire.AgentStateCheck{
			Initial: map[string]string{"A": "open"}, Expected: map[string]string{"A": "cancelled"},
			ExpectedEffects: map[string]int{"notify": 1},
			Transitions:     []wire.AgentStateTransition{{Fixture: 1, Set: map[string]string{"A": "cancelled"}, Effects: []string{"notify"}}},
		},
	}
	if _, err := f.storage.PublishAgentSuite(t.Context(), f.a.scope, f.a.agent, input); err != nil {
		t.Fatal("publish state suite", err)
	}
	f.submit(f.owner, "old", "before", 1)
	c := pendingCohortFixture(t, f.db, f.storage, f.a, 2, "business-state")
	f.exec("UPDATE agent_versions SET lifecycle_state='CANARY' WHERE agent_id=$1 AND version=2", f.a.agent)
	f.exec(`UPDATE evolution_campaigns SET status='CANARY_ACTIVE',canary_started_at=now(),
		policy=jsonb_set(policy,'{_tool_replay_policy}',to_jsonb($2::text)) WHERE id=$1`, c.ID, wire.ToolReplayDisabled)
	base := f.submit(f.owner, "old", "base", 1)
	winner := f.submit(f.owner, f.room("business"), "winner", 2)
	return f, base, winner
}

func TestBusinessCanaryOutcomeReceipts(t *testing.T) {
	f, base, winner := outcomeCanary(t)
	ctx := api.WithInitiatingParticipant(t.Context(), f.actor)
	repo := store.NewPostgres(f.db)
	report := func(r store.IngressReceipt, result string) {
		t.Helper()
		if err := repo.RecordBusinessOutcome(ctx, f.owner, r.RunID, api.BusinessOutcome{Outcome: result}); err != nil {
			t.Fatal("report", err)
		}
	}
	type arm = wire.BusinessOutcomeCohort
	check := func(before, after arm) {
		t.Helper()
		cs, err := f.storage.List(ctx, f.a.scope, f.a.agent)
		if err != nil || len(cs) != 1 || cs[0].Trial == nil || cs[0].Trial.Outcomes == nil {
			t.Fatal("missing enrolled business trial", err)
		}
		got := cs[0].Trial.Outcomes
		if got.Baseline != before || got.Candidate != after {
			t.Fatalf("got %+v, want %+v/%+v", got, before, after)
		}
	}
	check(arm{Pending: 1}, arm{Pending: 1})
	report(base, "succeeded")
	report(base, "succeeded")
	check(arm{Succeeded: 1}, arm{Pending: 1})
	f.tick()
	if n, err := f.storage.Watch(ctx); n != 0 || err != nil {
		t.Fatal("missing candidate receipt must block promotion", n, err)
	}
	report(winner, "succeeded")
	check(arm{Succeeded: 1}, arm{Succeeded: 1})
	// A second, malformed receipt for the same enrollment can never be
	// counted as a second successful operation or a clean completion.
	f.exec(`INSERT INTO run_stream_events(session_id,run_id,seq_no,event_type,data)
	 SELECT $1,$2,max(seq_no)+1,$3,'{"outcome":"succeeded","extra":true}'
	 FROM run_stream_events WHERE session_id=$1`, winner.SessionID, winner.RunID, api.BusinessOutcomeEvent)
	check(arm{Succeeded: 1}, arm{Pending: 1})
	if n, err := f.storage.Watch(ctx); n != 0 || err != nil {
		t.Fatal("ambiguous evidence bypassed gate", n, err)
	}
}

func TestBusinessCanaryOutcomeVetoBeforeProjection(t *testing.T) {
	f, _, winner := outcomeCanary(t)
	ctx := api.WithInitiatingParticipant(t.Context(), f.actor)
	repo := store.NewPostgres(f.db)
	if err := repo.RecordBusinessOutcome(ctx, f.owner, winner.RunID, api.BusinessOutcome{Outcome: "duplicate"}); err != nil {
		t.Fatal(err)
	}
	// The baseline is pending and neither arm has reached the scheduler.
	if n, err := f.storage.Watch(ctx); err != nil || n != 1 {
		t.Fatal("candidate duplicate should roll back immediately", n, err)
	}
	cs, err := f.storage.List(ctx, f.a.scope, f.a.agent)
	if err != nil || len(cs) != 1 || cs[0].Status != wire.RolledBack || cs[0].Reason != "canary business outcome regression: duplicate" || cs[0].Trial != nil {
		t.Fatalf("missing business rollback: %+v %v", cs, err)
	}
}

func readyBusinessCanary(t *testing.T) businessFixture {
	t.Helper()
	f, base, winner := outcomeCanary(t)
	ctx := api.WithInitiatingParticipant(t.Context(), f.actor)
	repo := store.NewPostgres(f.db)
	for _, turn := range []store.IngressReceipt{base, winner} {
		if err := repo.RecordBusinessOutcome(ctx, f.owner, turn.RunID, api.BusinessOutcome{Outcome: "succeeded"}); err != nil {
			t.Fatal(err)
		}
	}
	f.tick()
	return f
}

func (f businessFixture) admitCandidate(t *testing.T, mid string, claim bool) store.Run {
	t.Helper()
	ctx := api.WithInitiatingParticipant(t.Context(), f.actor)
	repo := store.NewPostgres(f.db)
	r, err := repo.Ingress(ctx, store.ExternalMessage{
		Owner: f.owner, AgentID: f.a.agent, AppID: "business", UpsertSession: true, ExternalSessionKey: f.room("business"),
		ExternalMessageID: mid, Participant: f.actor, ExpectedVersion: 2, Text: "Cancel another order",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !claim {
		return store.Run{ID: r.RunID}
	}
	run, err := repo.ClaimRun(ctx, "runtime", time.Minute)
	if err != nil || run == nil || run.ID != r.RunID {
		t.Fatal("expected queued turn", err)
	}
	return *run
}

func (f businessFixture) checkCandidate(t *testing.T, want wire.BusinessOutcomeCohort) {
	t.Helper()
	ctx := api.WithInitiatingParticipant(t.Context(), f.actor)
	cs, err := f.storage.List(ctx, f.a.scope, f.a.agent)
	if err != nil || len(cs) != 1 || cs[0].Trial == nil || cs[0].Trial.Outcomes == nil {
		t.Fatal("missing enrolled business trial", err)
	}
	if got := cs[0].Trial.Outcomes.Candidate; got != want {
		t.Fatalf("got candidate outcomes %+v, want %+v", got, want)
	}
}

func TestBusinessCanaryOutcomeExecutionFailure(t *testing.T) {
	f := readyBusinessCanary(t)
	ctx := api.WithInitiatingParticipant(t.Context(), f.actor)
	repo := store.NewPostgres(f.db)
	run := f.admitCandidate(t, "failed", true)
	if n, err := f.storage.Watch(ctx); n != 0 || err != nil {
		t.Fatal("promoted with an outstanding enrollment", n, err)
	}
	if _, err := repo.CommitRunStep(ctx, run, store.RunStep{Status: store.RunFailed, LastError: "quota_exceeded"}); err != nil {
		t.Fatal(err)
	}
	if err := repo.RecordBusinessOutcome(ctx, f.owner, run.ID, api.BusinessOutcome{Outcome: "unintended"}); !errors.Is(err, api.ErrConflict) {
		t.Fatal("accepted an external effect before dispatch", err)
	}
	f.checkCandidate(t, wire.BusinessOutcomeCohort{Succeeded: 1, Failed: 1})
	if n, err := f.storage.Watch(ctx); n != 1 || err != nil {
		t.Fatal("pending projections masked a terminal failure", n, err)
	}
	cs, err := f.storage.List(ctx, f.a.scope, f.a.agent)
	if err != nil || len(cs) != 1 || cs[0].Status != wire.RolledBack || cs[0].Reason != "canary business outcome regression: failure_rate" {
		t.Fatal("wrong rollback verdict", err)
	}
}

func TestBusinessCanaryOutcomeInterruptedAfterDispatch(t *testing.T) {
	f := readyBusinessCanary(t)
	ctx := api.WithInitiatingParticipant(t.Context(), f.actor)
	repo := store.NewPostgres(f.db)
	queued := f.admitCandidate(t, "queued", false)
	if _, err := repo.CancelRun(ctx, f.owner, queued.ID); err != nil {
		t.Fatal(err)
	}
	f.checkCandidate(t, wire.BusinessOutcomeCohort{Succeeded: 1})
	if err := repo.RecordBusinessOutcome(ctx, f.owner, queued.ID, api.BusinessOutcome{Outcome: "failed"}); !errors.Is(err, api.ErrConflict) {
		t.Fatal("accepted a receipt for a turn canceled before claim", err)
	}
	canceled := f.admitCandidate(t, "cancel", true)
	if _, err := repo.CancelRun(ctx, f.owner, canceled.ID); err != nil {
		t.Fatal(err)
	}
	f.checkCandidate(t, wire.BusinessOutcomeCohort{Succeeded: 1, Pending: 1})
	if n, err := f.storage.Watch(ctx); n != 0 || err != nil {
		t.Fatal("promoted with a claimed cancellation still unresolved", n, err)
	}
	// The tool result may already be committed even after the intent was
	// cleared and a later inference failed.
	failed := f.admitCandidate(t, "late_failure", true)
	if _, err := repo.CommitRunStep(ctx, failed, store.RunStep{Status: store.RunFailed, LastError: "provider_error",
		Checkpoint: []byte(`{"agent_version":2}`), Stream: []store.RunEvent{{Type: "tool.result", Data: []byte(`{}`)}}}); err != nil {
		t.Fatal(err)
	}
	f.checkCandidate(t, wire.BusinessOutcomeCohort{Succeeded: 1, Pending: 2})
	// In the opposite crash window, the intent is the only durable proof
	// that a request might have reached the business backend.
	inFlight := f.admitCandidate(t, "interrupted", true)
	if _, err := repo.CommitRunStep(ctx, inFlight, store.RunStep{Status: store.RunFailed, LastError: "lost_response",
		Checkpoint: []byte(`{"agent_version":2,"phase":"TOOL_DISPATCHING","tool_intent":{"class":"EXTERNAL_MUTATION"}}`)}); err != nil {
		t.Fatal(err)
	}
	f.checkCandidate(t, wire.BusinessOutcomeCohort{Succeeded: 1, Pending: 3})
	for _, turn := range []store.Run{canceled, failed, inFlight} {
		if err := repo.RecordBusinessOutcome(ctx, f.owner, turn.ID, api.BusinessOutcome{Outcome: "succeeded"}); !errors.Is(err, api.ErrConflict) {
			t.Fatal("accepted success for an interrupted execution", err)
		}
	}
	if err := repo.RecordBusinessOutcome(ctx, f.owner, canceled.ID, api.BusinessOutcome{Outcome: "human_handoff"}); err != nil {
		t.Fatal(err)
	}
	if err := repo.RecordBusinessOutcome(ctx, f.owner, inFlight.ID, api.BusinessOutcome{Outcome: "failed"}); err != nil {
		t.Fatal(err)
	}
	if err := repo.RecordBusinessOutcome(ctx, f.owner, failed.ID, api.BusinessOutcome{Outcome: "unintended"}); err != nil {
		t.Fatal(err)
	}
	f.checkCandidate(t, wire.BusinessOutcomeCohort{Succeeded: 1, Failed: 1, HumanHandoff: 1, Unintended: 1})
	if n, err := f.storage.Watch(ctx); n != 1 || err != nil {
		t.Fatal("interrupted operation hid an unintended effect", n, err)
	}
	cs, err := f.storage.List(ctx, f.a.scope, f.a.agent)
	if err != nil || len(cs) != 1 || cs[0].Status != wire.RolledBack || cs[0].Reason != "canary business outcome regression: unintended" {
		t.Fatal("wrong rollback verdict", err)
	}
}
