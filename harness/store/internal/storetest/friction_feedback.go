package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type feedbackRepository interface {
	RunRepository
	contracts.ReasonedNegativeFeedbackStore
	contracts.ExternalIngress
}

func ExerciseNegativeFeedback(t *testing.T, a, b feedbackRepository, seedLegacyVote func(contracts.Run, contracts.RunEvent)) {
	t.Helper()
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
			if event.RunID != run || event.Type != contracts.NegativeFeedbackEvent {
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

	owner := api.Scope{TenantID: "personal", UserID: contracts.NewID()}
	_, session, err := a.EnsureDot(ctx, owner)
	require(err, nil)
	run, err := a.CreateRun(ctx, contracts.Run{SessionID: session.ID, Owner: owner, Input: json.RawMessage(`{}`)})
	require(err, nil)
	claim, err := a.ClaimRun(ctx, "worker", time.Minute)
	if err != nil || claim == nil || claim.ID != run.ID {
		t.Fatalf("missing worker claim: %v", err)
	}
	for _, payload := range []string{`{}`, `{"reason":"wrong_tool"}`, `{"comment":"private"}`} {
		vote := contracts.RunEvent{Type: contracts.NegativeFeedbackEvent, Data: json.RawMessage(payload)}
		require(a.AppendRunEvent(ctx, *claim, vote), api.ErrInvalid)
		_, err = b.CommitRunStep(ctx, *claim, contracts.RunStep{Status: contracts.RunRunning, Stream: []contracts.RunEvent{vote}})
		require(err, api.ErrInvalid)
	}
	require(a.RecordNegativeFeedbackWithReason(ctx, owner, run.ID, "arbitrary text"), api.ErrInvalid)
	require(a.RecordNegativeFeedbackWithReason(ctx, api.Scope{TenantID: "other", UserID: owner.UserID}, run.ID, api.FeedbackSlowResponse), contracts.ErrNotFound)
	require(b.RecordNegativeFeedbackWithReason(ctx, api.Scope{TenantID: owner.TenantID, UserID: contracts.NewID()}, run.ID, api.FeedbackSlowResponse), contracts.ErrNotFound)
	require(a.RecordNegativeFeedbackWithReason(ctx, owner, contracts.NewID(), api.FeedbackSlowResponse), contracts.ErrNotFound)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require(a.RecordNegativeFeedbackWithReason(canceled, owner, run.ID, api.FeedbackSlowResponse), context.Canceled)
	require(a.RecordNegativeFeedback(ctx, owner, run.ID), nil)
	require(b.RecordNegativeFeedbackWithReason(ctx, owner, run.ID, ""), nil)
	require(b.RecordNegativeFeedbackWithReason(ctx, owner, run.ID, api.FeedbackWrongTool), api.ErrConflict)
	receipt(owner, session.ID, run.ID, map[string]string{})

	owner = api.Scope{TenantID: "app.feedback-im", UserID: "account"}
	actor := api.Participant{ActorID: "alice", ActorType: "HUMAN", DisplayName: "Alice"}
	msg, err := a.Ingress(ctx, contracts.ExternalMessage{
		Owner: owner, AgentID: api.DefaultAgentID, AppID: "feedback-im", ExternalSessionKey: "room",
		ExternalMessageID: "first", Topology: "GROUP", UpsertSession: true, DeliveryMode: contracts.TriggerRun,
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
	for _, origin := range []string{contracts.OriginProactiveEventBatch, contracts.OriginProactiveCron} {
		body := map[string]any{"participant": actor, "Text": "summarize events"}
		if origin == contracts.OriginProactiveEventBatch {
			body["analysis_only"] = true
			body["events"] = []map[string]any{{"seq_no": 1, "external_event_id": "ticket", "payload": map[string]any{"status": "open"}}}
		}
		input, err := json.Marshal(body)
		require(err, nil)
		scheduled, err := a.CreateRun(ctx, contracts.Run{SessionID: msg.SessionID, Owner: owner, Origin: origin, Input: input})
		require(err, nil)
		require(a.RecordNegativeFeedbackWithReason(voter, owner, scheduled.ID, api.FeedbackWrongTool), api.ErrForbidden)
		require(b.RecordNegativeFeedback(voter, owner, scheduled.ID), api.ErrForbidden)
		require(a.RecordNegativeFeedback(wrongActor, owner, scheduled.ID), api.ErrForbidden)
		receipt(owner, msg.SessionID, scheduled.ID, nil)
		if origin == contracts.OriginProactiveEventBatch {
			// Simulate a receipt persisted before the origin check was introduced.
			seedLegacyVote(scheduled, contracts.RunEvent{Type: contracts.NegativeFeedbackEvent, Data: json.RawMessage(`{"reason":"wrong_tool"}`)})
			require(b.RecordNegativeFeedback(voter, owner, scheduled.ID), nil)
			require(a.RecordNegativeFeedbackWithReason(voter, owner, scheduled.ID, api.FeedbackWrongTool), nil)
			require(b.RecordNegativeFeedbackWithReason(voter, owner, scheduled.ID, api.FeedbackSlowResponse), api.ErrConflict)
			require(a.RecordNegativeFeedback(wrongActor, owner, scheduled.ID), api.ErrForbidden)
			receipt(owner, msg.SessionID, scheduled.ID, map[string]string{"reason": "wrong_tool"})
		}
	}
	receipt(owner, msg.SessionID, msg.RunID, map[string]string{"reason": string(winner)})
}
