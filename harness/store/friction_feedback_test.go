package store

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

type feedbackRepository interface {
	runRepository
	ReasonedNegativeFeedbackStore
	ExternalIngress
}

func TestNegativeFeedback(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		db := NewMemory()
		exerciseNegativeFeedback(t, db, db)
	})
	t.Run("postgres", func(t *testing.T) {
		a, b := isolatedDispatchPools(t)
		if _, err := a.db.ExecContext(t.Context(), `INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status)
			VALUES('feedback-im','IM',decode(repeat('bc',32),'hex'),'["dot-default"]','ACTIVE')`); err != nil {
			t.Fatal(err)
		}
		exerciseNegativeFeedback(t, a, b)
	})
}

func exerciseNegativeFeedback(t *testing.T, a, b feedbackRepository) {
	ctx := t.Context()
	require := func(err, want error) {
		t.Helper()
		if !errors.Is(err, want) {
			t.Fatalf("got %v, want %v", err, want)
		}
	}
	receipt := func(owner api.Scope, session, run string, want map[string]string) {
		t.Helper()
		events, err := b.ListRunEvents(ctx, owner, session, 0, 50)
		require(err, nil)
		votes := 0
		for _, event := range events {
			if event.RunID != run || event.Type != negativeFeedbackEvent {
				continue
			}
			votes++
			var got map[string]string
			if err := json.Unmarshal(event.Data, &got); err != nil || got == nil || !maps.Equal(got, want) {
				t.Fatalf("unexpected receipt %s, want %v", event.Data, want)
			}
		}
		expected := 1
		if want == nil {
			expected = 0
		}
		if votes != expected {
			t.Fatalf("got %d feedback events, want %d", votes, expected)
		}
	}

	owner := api.Scope{TenantID: "personal", UserID: newID()}
	_, session, err := a.EnsureDot(ctx, owner)
	require(err, nil)
	run, err := a.CreateRun(ctx, Run{SessionID: session.ID, Owner: owner, Input: json.RawMessage(`{}`)})
	require(err, nil)
	claim, err := a.ClaimRun(ctx, "worker", time.Minute)
	if err != nil || claim == nil || claim.ID != run.ID {
		t.Fatalf("missing worker claim: %v", err)
	}
	for _, payload := range []string{`{}`, `{"reason":"wrong_tool"}`, `{"comment":"private"}`} {
		vote := RunEvent{Type: negativeFeedbackEvent, Data: json.RawMessage(payload)}
		require(a.AppendRunEvent(ctx, *claim, vote), api.ErrInvalid)
		_, err = b.CommitRunStep(ctx, *claim, RunStep{Status: RunRunning, Stream: []RunEvent{vote}})
		require(err, api.ErrInvalid)
	}
	require(a.RecordNegativeFeedbackWithReason(ctx, owner, run.ID, "arbitrary text"), api.ErrInvalid)
	require(a.RecordNegativeFeedbackWithReason(ctx, api.Scope{TenantID: "other", UserID: owner.UserID}, run.ID, api.FeedbackSlowResponse), ErrNotFound)
	require(b.RecordNegativeFeedbackWithReason(ctx, api.Scope{TenantID: owner.TenantID, UserID: newID()}, run.ID, api.FeedbackSlowResponse), ErrNotFound)
	require(a.RecordNegativeFeedbackWithReason(ctx, owner, newID(), api.FeedbackSlowResponse), ErrNotFound)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require(a.RecordNegativeFeedbackWithReason(canceled, owner, run.ID, api.FeedbackSlowResponse), context.Canceled)
	require(a.RecordNegativeFeedback(ctx, owner, run.ID), nil)
	require(b.RecordNegativeFeedbackWithReason(ctx, owner, run.ID, ""), nil)
	require(b.RecordNegativeFeedbackWithReason(ctx, owner, run.ID, api.FeedbackWrongTool), api.ErrConflict)
	receipt(owner, session.ID, run.ID, map[string]string{})

	owner = api.Scope{TenantID: "app.feedback-im", UserID: "account"}
	actor := api.Participant{ActorID: "alice", ActorType: "HUMAN", DisplayName: "Alice"}
	msg, err := a.Ingress(ctx, ExternalMessage{
		Owner: owner, AgentID: api.DefaultAgentID, AppID: "feedback-im", ExternalSessionKey: "room",
		ExternalMessageID: "first", Topology: "GROUP", UpsertSession: true, DeliveryMode: TriggerRun,
		Participant: actor, Text: "hello",
	})
	require(err, nil)
	wrongActor := api.WithInitiatingParticipant(ctx, api.Participant{ActorID: "bob", ActorType: "HUMAN"})
	sameName := api.WithInitiatingParticipant(ctx, api.Participant{ActorID: "alice", ActorType: "AGENT"})
	for _, invalid := range []context.Context{ctx, wrongActor, sameName} {
		require(a.RecordNegativeFeedbackWithReason(invalid, owner, msg.RunID, api.FeedbackWrongTool), api.ErrForbidden)
	}

	// Simultaneous first votes on two replicas must choose a single reason.
	// Both replicas must report success only for the winning classification.
	voter := api.WithInitiatingParticipant(ctx, actor)
	reasons := []api.FeedbackReason{api.FeedbackIncorrectAnswer, api.FeedbackWrongTool, api.FeedbackMissedContext, api.FeedbackIncompleteTask, api.FeedbackSlowResponse}
	replicas := []feedbackRepository{a, b}
	results := make([]error, len(replicas)*len(reasons))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results[i] = replicas[i/len(reasons)].RecordNegativeFeedbackWithReason(voter, owner, msg.RunID, reasons[i%len(reasons)])
		}()
	}
	close(start)
	wg.Wait()
	var winner api.FeedbackReason
	for i, err := range results {
		if err == nil {
			winner = reasons[i%len(reasons)]
			break
		}
	}
	if winner == "" {
		t.Fatalf("all concurrent votes failed: %v", results)
	}
	for i, err := range results {
		if reasons[i%len(reasons)] == winner {
			require(err, nil)
		} else {
			require(err, api.ErrConflict)
		}
	}
	require(a.RecordNegativeFeedback(voter, owner, msg.RunID), nil)
	require(b.RecordNegativeFeedbackWithReason(voter, owner, msg.RunID, winner), nil)
	require(a.RecordNegativeFeedback(wrongActor, owner, msg.RunID), api.ErrForbidden)
	require(b.RecordNegativeFeedbackWithReason(sameName, owner, msg.RunID, winner), api.ErrForbidden)
	require(a.RecordNegativeFeedbackWithReason(voter, owner, msg.RunID, "wrong_tool "), api.ErrInvalid)
	receipt(owner, msg.SessionID, msg.RunID, map[string]string{"reason": string(winner)})

	// Trigger metadata identifies the same participant as the real message.
	// Its presence cannot turn an unattended analysis into a user exchange.
	for _, origin := range []string{OriginProactiveEventBatch, OriginProactiveCron} {
		body := map[string]any{"participant": actor, "Text": "summarize events"}
		if origin == OriginProactiveEventBatch {
			body["analysis_only"] = true
			body["events"] = []map[string]any{{"seq_no": 1, "external_event_id": "ticket", "payload": map[string]any{"status": "open"}}}
		}
		input, err := json.Marshal(body)
		require(err, nil)
		scheduled, err := a.CreateRun(ctx, Run{SessionID: msg.SessionID, Owner: owner, Origin: origin, Input: input})
		require(err, nil)
		require(a.RecordNegativeFeedbackWithReason(voter, owner, scheduled.ID, api.FeedbackWrongTool), api.ErrForbidden)
		require(b.RecordNegativeFeedback(voter, owner, scheduled.ID), api.ErrForbidden)
		require(a.RecordNegativeFeedback(wrongActor, owner, scheduled.ID), api.ErrForbidden)
		receipt(owner, msg.SessionID, scheduled.ID, nil)
		if origin == OriginProactiveEventBatch {
			seedLegacyVote(t, a, scheduled)
			require(b.RecordNegativeFeedback(voter, owner, scheduled.ID), nil)
			require(a.RecordNegativeFeedbackWithReason(voter, owner, scheduled.ID, api.FeedbackWrongTool), nil)
			require(b.RecordNegativeFeedbackWithReason(voter, owner, scheduled.ID, api.FeedbackSlowResponse), api.ErrConflict)
			require(a.RecordNegativeFeedback(wrongActor, owner, scheduled.ID), api.ErrForbidden)
			receipt(owner, msg.SessionID, scheduled.ID, map[string]string{"reason": "wrong_tool"})
		}
	}
	receipt(owner, msg.SessionID, msg.RunID, map[string]string{"reason": string(winner)})
}

// Simulate a receipt persisted before the origin check was introduced.
func seedLegacyVote(t *testing.T, repo feedbackRepository, r Run) {
	t.Helper()
	ev := RunEvent{Type: negativeFeedbackEvent, Data: json.RawMessage(`{"reason":"wrong_tool"}`)}
	switch db := repo.(type) {
	case *Memory:
		db.mu.Lock()
		defer db.mu.Unlock()
		db.streamLocked(r, ev)
	case *Postgres:
		tx, err := db.db.BeginTx(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err := pgRunEvent(t.Context(), tx, r, ev); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("unrecognized feedback fixture %T", repo)
	}
}
