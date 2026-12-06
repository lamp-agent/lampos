package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

// Run receipts, the rewind boundary and feedback use the same PostgreSQL
// entry points as the runtime. Two schedulers project them concurrently.
func TestPostgresEvolutionSignalsAndCycle(t *testing.T) {
	db, c, _ := fixture(t)
	ctx := t.Context()
	repo := store.NewPostgres(db)
	const agent = "private-editor"
	if _, err := repo.AgentRegistry().Create(ctx, c.Owner, registry.Definition{ID: agent, Archetype: registry.Companion, Visibility: registry.Private}, registry.Version{SystemPrompt: "Edit the document."}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE agent_definitions SET evolution_policy='{"enabled":true,"mode":"SUGGEST_ONLY","allowed_targets":["PROMPT"],"signal_threshold":7}' WHERE id=$1`, agent); err != nil {
		t.Fatal(err)
	}
	room, err := repo.OpenAgentSession(ctx, c.Owner, agent, "Review")
	if err != nil {
		t.Fatal(err)
	}
	p := Pulse{DB: db, BatchSize: 32}
	tick := func() {
		t.Helper()
		if _, err := p.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	begin := func() *store.Run {
		t.Helper()
		r, err := repo.CreateRun(ctx, store.Run{Owner: c.Owner, SessionID: room.ID, Input: json.RawMessage(`{}`)})
		if err != nil {
			t.Fatal(err)
		}
		claim, err := repo.ClaimRun(ctx, "test-runtime", time.Minute)
		if err != nil || claim == nil || r.ID != claim.ID {
			t.Fatalf("claim %v, err %v", claim, err)
		}
		return claim
	}
	for range 3 {
		r := begin()
		if _, err = repo.CommitRunStep(ctx, *r, store.RunStep{Status: store.RunCompleted, Checkpoint: json.RawMessage(`{"agent_version":1,"ModelStep":2}`)}); err != nil {
			t.Fatal(err)
		}
		tick()
	}
	run := begin()
	tag := func(kind, raw string) store.RunEvent { return store.RunEvent{Type: kind, Data: json.RawMessage(raw)} }
	for _, ev := range []store.RunEvent{
		tag("agent.steer.applied", `{"id":"s1","text":"private example should never be copied"}`),
		tag("agent.interaction.resolved", `{"interaction_id":"a","decision":"REJECT"}`),
		tag("agent.interaction.resolved", `{"interaction_id":"b","decision":"MODIFY_AND_APPROVE","modified_args":{"secret":"sensitive"}}`),
		tag("tool.result", `{"tool_name":"edit_document","call_id":"first","result":{"status":"ERROR","error":"sensitive"}}`),
		tag("tool.result", `{"tool_name":"edit_document","call_id":"second","result":{"status":"ERROR"}}`),
	} {
		if err = repo.AppendRunEvent(ctx, *run, ev); err != nil {
			t.Fatal(err)
		}
	}
	const question = "00000000-0000-4000-8000-000000000001"
	const answer = "00000000-0000-4000-8000-000000000002"
	step := store.RunStep{Status: store.RunCompleted, Checkpoint: json.RawMessage(`{"agent_version":1,"OriginSeq":1,"ModelStep":6}`),
		Events: []harness.SessionEvent{{ID: question, Owner: c.Owner, DotID: room.DotID, SessionID: room.ID, Role: api.User, Modality: api.Text, Text: "edit the document"}, {ID: answer, Owner: c.Owner, DotID: room.DotID, SessionID: room.ID, Role: api.Assistant, Modality: api.Text, Text: "edited"}},
		Stream: []store.RunEvent{tag("turn.completed", fmt.Sprintf(`{"event_id":%q}`, answer))}}
	if _, err = repo.CommitRunStep(ctx, *run, step); err != nil {
		t.Fatal(err)
	}
	foreign := api.Scope{TenantID: "another", UserID: c.Owner.UserID}
	if err = repo.RecordNegativeFeedback(ctx, foreign, run.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("foreign feedback %v", err)
	}
	for range 2 {
		if err = repo.RecordNegativeFeedback(ctx, c.Owner, run.ID); err != nil {
			t.Fatal(err)
		}
	}
	req := rewind.Request{SessionID: room.ID, OperationID: "restore-question", Kind: rewind.Rewind, Mode: rewind.ConversationOnly, TargetSeqNo: 1}
	if _, err = repo.BeginTimeline(ctx, c.Owner, req); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.AdvanceTimeline(ctx, c.Owner, room.ID, req.OperationID, rewind.Pending, rewind.Completed, ""); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, e := p.Tick(ctx); e != nil {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
	tick()
	var n, cohorts, campaigns, outcomes, journal, pending int
	if err = db.QueryRowContext(ctx, `SELECT count(*),count(DISTINCT campaign_id) FROM friction_signals WHERE run_id=$1 AND agent_id=$2 AND agent_version=1 AND event_seq=1`, run.ID, agent).Scan(&n, &cohorts); err != nil {
		t.Fatal(err)
	}
	if err = db.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM evolution_campaigns WHERE status='QUEUED' AND operation_id LIKE 'EVOLUTION_CYCLE.%'),
		(SELECT count(*) FROM evolution_run_outcomes WHERE agent_id=$1 AND NOT failed),
		(SELECT count(*) FROM run_stream_events WHERE event_type='agent.feedback.negative'),
		(SELECT count(*) FROM evolution_observation_inbox)`, agent).Scan(&campaigns, &outcomes, &journal, &pending); err != nil {
		t.Fatal(err)
	}
	if n != 7 || cohorts != 1 || campaigns != 1 || outcomes != 4 || journal != 1 || pending != 0 {
		t.Fatalf("signals %d, cohorts %d, campaigns %d, outcomes %d, votes %d, inbox %d", n, cohorts, campaigns, outcomes, journal, pending)
	}
}

func TestPublicAgentOnlyMinesCreatorAndCountsParticipantFriction(t *testing.T) {
	db, c, _ := fixture(t)
	ctx := t.Context()
	repo := store.NewPostgres(db)
	const aid = "public-editor"
	if _, err := repo.AgentRegistry().Create(ctx, c.Owner, registry.Definition{ID: aid, Archetype: registry.Companion, Visibility: registry.Public}, registry.Version{SystemPrompt: "Edit."}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE agent_definitions SET evolution_policy='{"enabled":true,"mode":"SUGGEST_ONLY","allowed_targets":["PROMPT"],"signal_threshold":1}' WHERE id=$1`, aid); err != nil {
		t.Fatal(err)
	}
	peer := api.Scope{TenantID: c.Owner.TenantID, UserID: "bob"}
	foreign := api.Scope{TenantID: "other", UserID: peer.UserID}
	for _, o := range []api.Scope{peer, foreign} {
		if _, _, err := repo.EnsureDot(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := repo.AgentRegistry().Install(ctx, foreign, aid, registry.InstallOptions{}); !errors.Is(err, registry.ErrNotFound) {
		t.Fatalf("foreign install %v", err)
	}
	if _, err := repo.AgentRegistry().Install(ctx, peer, aid, registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	p := Pulse{DB: db}
	host := &Host{pulse: p}
	work, stop := context.WithCancel(ctx)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		host.observeEvolution(work, os.Getenv("LAMP_TEST_POSTGRES_DSN"))
	}()
	t.Cleanup(func() { stop(); <-stopped })
	var projected uint64
	awaitProjection := func() {
		t.Helper()
		projected++
		deadline := time.Now().Add(5 * time.Second)
		for host.evolutionObservations.Load() < projected {
			if time.Now().After(deadline) {
				t.Fatalf("notification did not project receipt %d", projected)
			}
			time.Sleep(time.Millisecond)
		}
	}
	tick := func() {
		t.Helper()
		if _, err := p.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, o := range []api.Scope{peer, c.Owner} {
		room, err := repo.OpenAgentSession(ctx, o, aid, "")
		if err != nil {
			t.Fatal(err)
		}
		created, err := repo.CreateRun(ctx, store.Run{Owner: o, SessionID: room.ID, Input: json.RawMessage(`{}`)})
		if err != nil {
			t.Fatal(err)
		}
		run, err := repo.ClaimRun(ctx, "test-runtime", time.Minute)
		if err != nil || run == nil || run.ID != created.ID {
			t.Fatalf("claim %v, err %v", run, err)
		}
		if _, err := repo.CommitRunStep(ctx, *run, store.RunStep{Status: store.RunCompleted, Checkpoint: json.RawMessage(`{"agent_version":1,"ModelStep":1}`)}); err != nil {
			t.Fatal(err)
		}
		awaitProjection()
		if err := repo.RecordNegativeFeedback(ctx, o, run.ID); err != nil {
			t.Fatal(err)
		}
		awaitProjection()
		tick()
		var had bool
		var cases, campaigns int
		if err := db.QueryRowContext(ctx, `SELECT had_friction,
			(SELECT count(*) FROM friction_signals WHERE run_id=$1),
			(SELECT count(*) FROM evolution_campaigns WHERE agent_id=$2)
			FROM evolution_run_outcomes WHERE run_id=$1`, run.ID, aid).Scan(&had, &cases, &campaigns); err != nil {
			t.Fatal(err)
		}
		want := 0
		if o == c.Owner {
			want = 1
		}
		if !had || cases != want || campaigns != want {
			t.Fatalf("user %s counted friction %v, case signals %d, campaigns %d", o.UserID, had, cases, campaigns)
		}
	}
}
