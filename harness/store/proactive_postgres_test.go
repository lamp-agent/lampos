package store

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

func TestPostgresProactiveNotificationIsAtomic(t *testing.T) {
	writer, reader := isolatedDispatchPools(t)
	ctx := t.Context()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := writer.db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO tenant_apps(id,name,api_key_hash,webhook_url,webhook_signing_secret,allowed_agent_ids,status)
	      VALUES('alerts','Alerts',sha256('test-key'),'https://receiver.example/alerts',$1,'["dot-default"]','ACTIVE')`, fixtureWebhook(t, "alerts", "https://receiver.example/alerts", []byte(newID())))
	owner := api.Scope{TenantID: "app-alerts", UserID: "room-owner"}
	room, err := writer.Ingress(ctx, ExternalMessage{
		Owner: owner, AppID: "alerts", AgentID: api.DefaultAgentID, ExternalSessionKey: "monitors", ExternalMessageID: "message-1",
		Text: "track status", DeliveryMode: IngestOnly, Topology: "GROUP", UpsertSession: true,
		Participant: api.Participant{ActorType: "HUMAN", ActorID: "subscriber", DisplayName: "Subscriber"},
	})
	if err != nil {
		t.Fatal(err)
	}
	claim := func(origin string) Run {
		t.Helper()
		in := Run{ID: newID(), Owner: owner, SessionID: room.SessionID, Origin: origin, Input: json.RawMessage(`{"text":"check status"}`)}
		if _, err := writer.CreateRun(ctx, in); err != nil {
			t.Fatal(err)
		}
		in.Origin = OriginUserTurn
		if _, err := writer.CreateRun(ctx, in); !errors.Is(err, api.ErrConflict) {
			t.Fatalf("retry changed proactive origin: %v", err)
		}
		r, err := writer.ClaimRun(ctx, "pulse-worker", time.Minute)
		if err != nil || r == nil || r.ID != in.ID {
			t.Fatalf("claim: %+v, %v", r, err)
		}
		return *r
	}
	assertState := func(r Run, status RunStatus, replies int) {
		t.Helper()
		var got RunStatus
		var assistant, outbox, completed int
		err := reader.db.QueryRowContext(ctx, `SELECT r.status,
			(SELECT count(*) FROM session_events e WHERE e.session_id=r.session_id AND role='assistant'),
			(SELECT count(*) FROM outbox_events o WHERE o.run_id=r.id),
			(SELECT count(*) FROM run_stream_events j WHERE j.run_id=r.id AND j.event_type='turn.completed')
			FROM agent_runs r WHERE r.id=$1`, r.ID).Scan(&got, &assistant, &outbox, &completed)
		if err != nil || got != status || assistant != replies || outbox != replies || completed != replies {
			t.Fatalf("status=%s assistant=%d outbox=%d completed=%d err=%v", got, assistant, outbox, completed, err)
		}
	}
	quiet := claim(OriginProactiveCron)
	quiet, err = writer.CommitRunStep(ctx, quiet, RunStep{Status: RunRunning, PrivateCachedPromptTokens: 4})
	if err != nil {
		t.Fatal(err)
	}
	finished, err := writer.CommitRunStep(ctx, quiet, RunStep{Status: RunCompletedSuppressed, PrivateCachedPromptTokens: 7})
	if err != nil || finished.CachedPromptTokens != 11 {
		t.Fatalf("suppression lost accumulated usage: %d %v", finished.CachedPromptTokens, err)
	}
	assertState(quiet, RunCompletedSuppressed, 0)
	loud := claim(OriginProactiveEventBatch)
	id := newID()
	body, _ := json.Marshal(map[string]string{"event_id": id})
	step := RunStep{Status: RunCompleted, ExpectedHead: room.Seq,
		Events: []harness.SessionEvent{{ID: id, Role: api.Assistant, Modality: api.Text, Text: "Condition met", BotHopCount: 1}},
		Stream: []RunEvent{{Type: "turn.completed", Data: body}},
	}
	if _, err := writer.CommitRunStep(ctx, loud, RunStep{Status: RunCompleted}); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("accepted an empty proactive publication: %v", err)
	}
	exec(`ALTER TABLE outbox_events ADD CONSTRAINT inject_notification_failure CHECK (event_type <> 'proactive.message')`)
	if _, err := writer.CommitRunStep(ctx, loud, step); err == nil {
		t.Fatal("outbox failure did not roll back the proactive publication")
	}
	assertState(loud, RunRunning, 0)
	exec(`ALTER TABLE outbox_events DROP CONSTRAINT inject_notification_failure`)
	if _, err := writer.CommitRunStep(ctx, loud, step); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.CommitRunStep(ctx, loud, step); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatalf("accepted old worker retry: %v", err)
	}
	assertState(loud, RunCompleted, 1)
	var text string
	err = reader.db.QueryRowContext(ctx, `SELECT payload->>'text' FROM outbox_events WHERE run_id=$1 AND event_type='proactive.message'
		AND payload->>'event_id'=$2 AND external_session_key='monitors'`, loud.ID, id).Scan(&text)
	if err != nil || text != step.Events[0].Text {
		t.Fatalf("notification lost canonical event correlation: %q %v", text, err)
	}
}
