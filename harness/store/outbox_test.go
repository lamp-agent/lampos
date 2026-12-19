package store

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/outbox"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/trace"
)

func fixtureWebhook(t *testing.T, id, url string, secret []byte) []byte {
	t.Helper()
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	sealed, err := (outbox.Postgres{}).SealWebhook(t.Context(), id, url, secret)
	if err != nil {
		t.Fatal(err)
	}
	return sealed
}

// One replica can stall while updating its own event, or crash after sending
// the last HTTP request. Other replicas must continue and fence late acks.
func TestOutboxPostgresSkipLockedAndCrashFencing(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	ctx := t.Context()
	_, err := a.db.ExecContext(ctx, `INSERT INTO tenant_apps(id,name,api_key_hash,webhook_url,webhook_signing_secret,allowed_agent_ids,status) VALUES('mercury','Mercury',sha256('key'),'https://receiver.example/hooks',$1,'["dot-default"]','ACTIVE')`, fixtureWebhook(t, "mercury", "https://receiver.example/hooks", []byte(strings.Repeat("s", 32))))
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "app-mercury", UserID: "room-owner"}
	var ids []string
	for _, room := range []string{"room-a", "room-b"} {
		m := ExternalMessage{Owner: owner, AppID: "mercury", AgentID: "dot-default", ExternalSessionKey: room, ExternalMessageID: "msg", Topology: "GROUP", Text: "request", UpsertSession: true, Participant: api.Participant{ActorID: "human", DisplayName: "Lee", ActorType: "HUMAN"}}
		r, err := a.Ingress(ctx, m)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if _, err := a.CancelRun(ctx, owner, r.RunID); err != nil {
				t.Fatal(err)
			}
		}
		var id string
		if err := a.db.QueryRowContext(ctx, `SELECT event_id FROM outbox_events WHERE run_id=$1 AND event_type='run.canceled'`, r.RunID).Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	// Move only the observed enqueue time forward, modeling a database clock
	// step back between commit and the first delivery. Both events were
	// admitted for immediate dispatch by the real run transition trigger.
	res, err := a.db.ExecContext(ctx, `UPDATE outbox_events SET created_at=clock_timestamp()+interval '1 hour'
		WHERE event_id IN ($1,$2) AND state='PENDING' AND attempts=0 AND available_at IS NULL`, ids[0], ids[1])
	if err != nil {
		t.Fatal(err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 2 {
		t.Fatalf("immediate events: %d, %v", n, err)
	}
	hold, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Rollback()
	if _, err = hold.ExecContext(ctx, `SELECT event_id FROM outbox_events WHERE event_id=$1 FOR UPDATE`, ids[0]); err != nil {
		t.Fatal(err)
	}
	q := outbox.Postgres{DB: b.db}
	claim := func(id string, attempt int) outbox.Claim {
		t.Helper()
		bounded, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		batch, err := q.Claim(bounded, 16, time.Minute, 2)
		if err != nil || len(batch) != 1 || batch[0].ID != id || batch[0].Attempt != attempt {
			t.Fatalf("expected %s at attempt %d, got %+v %v", id, attempt, batch, err)
		}
		return batch[0]
	}
	expire := func(id string) {
		t.Helper()
		if _, err := b.db.ExecContext(ctx, `UPDATE outbox_events SET available_at=clock_timestamp()-interval '1 second' WHERE event_id=$1`, id); err != nil {
			t.Fatal(err)
		}
	}
	// An explicit future delivery time still holds a first attempt. The
	// other row is locked on the first connection and cannot be stolen.
	if _, err := b.db.ExecContext(ctx, `UPDATE outbox_events SET available_at=created_at WHERE event_id=$1`, ids[1]); err != nil {
		t.Fatal(err)
	}
	if early, err := q.Claim(ctx, 16, time.Minute, 2); err != nil || len(early) != 0 {
		t.Fatalf("claimed scheduled delivery early: %v, %v", early, err)
	}
	if _, err := b.db.ExecContext(ctx, `UPDATE outbox_events SET available_at=DEFAULT WHERE event_id=$1`, ids[1]); err != nil {
		t.Fatal(err)
	}
	stale := claim(ids[1], 1)
	expire(stale.ID)
	current := claim(ids[1], 2)
	if err = q.Finish(ctx, stale, outbox.Outcome{State: outbox.Delivered}); !errors.Is(err, outbox.ErrStaleClaim) {
		t.Fatal("old worker settled the newer claim", err)
	}
	expire(current.ID)
	batch, err := q.Claim(ctx, 16, time.Minute, 2)
	if err != nil || len(batch) != 0 {
		t.Fatal(batch, err)
	}
	var state, code string
	if err = b.db.QueryRowContext(ctx, `SELECT state,last_error FROM outbox_events WHERE event_id=$1`, current.ID).Scan(&state, &code); err != nil || state != outbox.DeadLetter || code != "lease_expired" {
		t.Fatal(state, code, err)
	}
	if err = hold.Rollback(); err != nil {
		t.Fatal(err)
	}
	unlocked := claim(ids[0], 1)
	if err = q.Finish(ctx, unlocked, outbox.Outcome{State: outbox.Delivered}); err != nil {
		t.Fatal(err)
	}
	var count int
	if err = a.db.QueryRowContext(ctx, `SELECT count(*) FROM outbox_events`).Scan(&count); err != nil || count != 2 {
		t.Fatal("duplicate canceled callbacks", count, err)
	}
}

type appRunStore interface {
	ExternalIngress
	RunStore
	Get(context.Context, api.Scope, string) (harness.Session, error)
}

func TestRunOutboxAtomicDeliveryAndDelegatedCorrelation(t *testing.T) {
	for _, driver := range []string{"memory", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
			provider, err := telemetry.Init(t.Context(), "lamp-runtime", telemetry.Config{Exporter: "memory"})
			if err != nil {
				t.Fatal(err)
			}
			defer provider.Shutdown(context.Background())
			ctx, ingress := telemetry.Start(t.Context(), "business.ingress")
			defer ingress.End()
			secret := []byte(strings.Repeat("s", 32))
			deliveries := make(chan wire.Event, 8)
			endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, err := io.ReadAll(r.Body)
				var e wire.Event
				if err != nil || json.Unmarshal(b, &e) != nil {
					t.Error("invalid webhook")
					w.WriteHeader(400)
					return
				}
				m := hmac.New(sha256.New, secret)
				m.Write(b)
				if r.Header.Get("X-Lamp-Signature-256") != "sha256="+hex.EncodeToString(m.Sum(nil)) || r.Header.Get("X-Lamp-Event-ID") != e.ID || !validID(e.ID) {
					t.Error("invalid webhook signature or id")
				}
				remote := trace.SpanContextFromContext(telemetry.Extract(r.Context(), r.Header))
				if !remote.IsValid() || remote.TraceID() != ingress.SpanContext().TraceID() {
					t.Error("lost the business ingress trace across a committed outbox event")
				}
				deliveries <- e
				w.WriteHeader(204)
			}))
			defer endpoint.Close()
			var repo appRunStore
			var queue outbox.Store
			var pg *postgresFixture
			if driver == "postgres" {
				a, b := isolatedDispatchPools(t)
				pg = a
				repo = a
				queue = outbox.Postgres{DB: b.db}
				_, err := a.db.ExecContext(ctx, `INSERT INTO tenant_apps(id,name,api_key_hash,webhook_url,webhook_signing_secret,allowed_agent_ids,status) VALUES('mercury','Mercury',sha256('key'),$1,$2,'["dot-default"]','ACTIVE')`, endpoint.URL, fixtureWebhook(t, "mercury", endpoint.URL, secret))
				if err != nil {
					t.Fatal(err)
				}
			} else {
				m := NewMemory()
				q := &outbox.Memory{}
				repo, queue = m, q
				m.SetWebhookCapture(func(e wire.Event) { q.Enqueue(endpoint.URL, e) })
			}
			owner := api.Scope{TenantID: "app-mercury", UserID: "room-owner"}
			msg := ExternalMessage{Owner: owner, AppID: "mercury", AgentID: "dot-default", ExternalSessionKey: "support-room",
				ExternalMessageID: "msg-100", Topology: "GROUP", Text: "first prompt", UpsertSession: true,
				Participant: api.Participant{ActorID: "human-1", ActorType: "HUMAN", DisplayName: "Lee"}}
			first, err := repo.Ingress(ctx, msg)
			if err != nil {
				t.Fatal(err)
			}
			// A parked child's first event must keep the original invocation
			// even if its second claim commits before the scheduler dispatches.
			expectedParents := map[trace.SpanID]bool{}
			claim := func(id string) Run {
				t.Helper()
				r, err := repo.ClaimRun(ctx, "worker", time.Minute)
				if err != nil || r == nil || r.ID != id {
					t.Fatalf("unexpected claim for %s: %+v %v", id, r, err)
				}
				resumed := telemetry.Restore(t.Context(), r.TraceParent, r.TraceState)
				invocation, span := telemetry.Start(resumed, "worker.invoke")
				defer span.End()
				if err := repo.(RunTraceStore).RecordRunSpan(invocation, *r); err != nil {
					t.Fatal(err)
				}
				expectedParents[span.SpanContext().SpanID()] = true
				return *r
			}
			parent := claim(first.RunID)
			room, err := repo.Get(ctx, owner, first.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			child, err := harness.Spawn(room, harness.SessionEvent{ID: first.EventID, Seq: first.Seq, Owner: owner, SessionID: room.ID, DotID: room.DotID}, newID())
			if err != nil {
				t.Fatal(err)
			}
			cr, err := repo.CreateChildRun(WithRunFence(ctx, parent), child, Run{ID: newID(), Owner: owner, SessionID: child.ID, Input: json.RawMessage(`{"text":"lookup"}`), Mode: harness.Immediate})
			if err != nil {
				t.Fatal(err)
			}
			childClaim := claim(cr.ID)
			i := Interaction{Kind: InteractionAsk, CallID: "ask", InteractionID: newID(), ToolName: "ask_user", Question: Question{Question: "Which option?", AllowFreeform: true}}
			b, _ := json.Marshal(map[string]any{"interaction": i})
			if _, err = repo.CommitRunStep(ctx, childClaim, RunStep{Status: RunWaitingUserInput, Checkpoint: b}); err != nil {
				t.Fatal(err)
			}
			d := InteractionDecision{InteractionID: i.InteractionID, CallID: i.CallID, Decision: Respond, Freeform: "yes"}
			if _, err := repo.(InteractionStore).DecideInteraction(ctx, owner, cr.ID, d); err != nil {
				t.Fatal(err)
			}
			childClaim = claim(cr.ID)
			complete := func(head uint64, text string) (RunStep, string) {
				id := newID()
				answer := harness.SessionEvent{ID: id, Role: api.Assistant, Modality: api.Text, Text: text, ExternalMessageID: "lamp:event:" + id, BotHopCount: 1}
				final, _ := json.Marshal(map[string]string{"event_id": id, "text": text})
				return RunStep{Status: RunCompleted, ExpectedHead: head, Events: []harness.SessionEvent{answer}, Stream: []RunEvent{{Type: "turn.completed", Data: final}}}, id
			}
			childStep, _ := complete(0, "internal lookup")
			if _, err = repo.CommitRunStep(ctx, childClaim, childStep); err != nil {
				t.Fatal(err)
			}
			// The next business message already exists when the first outcome is committed.
			msg.ExternalMessageID = "msg-101"
			msg.Text = "second prompt"
			second, err := repo.Ingress(ctx, msg)
			if err != nil {
				t.Fatal(err)
			}
			step, answerID := complete(second.Seq, "first answer")
			if pg != nil {
				if _, err = pg.db.ExecContext(ctx, `ALTER TABLE outbox_events ADD CONSTRAINT simulate_outbox_failure CHECK (event_type <> 'run.completed') NOT VALID`); err != nil {
					t.Fatal(err)
				}
				if _, err = repo.CommitRunStep(ctx, parent, step); err == nil {
					t.Fatal("transition bypassed failing outbox insert")
				}
				r, err := repo.GetRun(ctx, owner, parent.ID)
				if err != nil || r.Status != RunRunning {
					t.Fatal("transition survived rollback", r.Status, err)
				}
				evs, err := pg.History(ctx, owner, room.ID, second.Seq, 2)
				if err != nil || len(evs) != 0 {
					t.Fatal("reply survived rollback", err)
				}
				if _, err = pg.db.ExecContext(ctx, "ALTER TABLE outbox_events DROP CONSTRAINT simulate_outbox_failure"); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = repo.CommitRunStep(ctx, parent, step); err != nil {
				t.Fatal(err)
			}
			next := claim(second.RunID)
			if _, err = repo.CommitRunStep(ctx, next, RunStep{Status: RunFailed, LastError: "quota_exceeded"}); err != nil {
				t.Fatal(err)
			}
			worker, err := outbox.New(queue, func(context.Context, string) (string, []byte, bool, error) { return endpoint.URL, secret, true, nil }, endpoint.Client(), outbox.Config{}, nil)
			if err != nil {
				t.Fatal(err)
			}
			// The scheduler runs independently of the admission and runtime contexts.
			n, err := worker.Once(t.Context())
			if err != nil || n != 4 || len(deliveries) != 4 {
				t.Fatalf("claimed %d, received %d: %v", n, len(deliveries), err)
			}
			for _, span := range provider.Recorder.Ended() {
				if span.Name() == "outbox.deliver" {
					delete(expectedParents, span.Parent().SpanID())
				}
			}
			if len(expectedParents) != 0 {
				t.Fatalf("%d invocation spans lost their webhook", len(expectedParents))
			}
			seen := map[string]bool{}
			for range n {
				e := <-deliveries
				var p struct {
					Status, Code, Text, Question string
					Event                        string `json:"event_id"`
					Interaction                  string `json:"interaction_id"`
					Hop                          int    `json:"bot_hop_count"`
					Parent                       string `json:"parent_session_id"`
					Delegated                    bool
				}
				if err = json.Unmarshal(e.Payload, &p); err != nil {
					t.Fatal(err)
				}
				if e.AppID != "mercury" || e.ExternalSessionKey != "support-room" || e.AgentID != "dot-default" || p.Hop != 1 || seen[e.Type+e.RunID] {
					t.Fatal(e, p)
				}
				seen[e.Type+e.RunID] = true
				switch e.RunID {
				case parent.ID:
					if e.TriggerExternalMessageID != "msg-100" || e.Type != "run.completed" || p.Text != "first answer" || p.Event != answerID || p.Delegated {
						t.Fatal(e, p)
					}
				case next.ID:
					if e.TriggerExternalMessageID != "msg-101" || e.Type != "run.failed" || p.Code != "quota_exceeded" {
						t.Fatal(e, p)
					}
				case cr.ID:
					if e.TriggerExternalMessageID != "msg-100" || e.SessionID != child.ID || !p.Delegated || p.Parent != room.ID {
						t.Fatal(e, p)
					}
					if e.Type == "interaction.ask_user" {
						if p.Interaction != i.InteractionID || p.Question != i.Question.Question {
							t.Fatal(e, p)
						}
					} else if e.Type != "run.completed" || p.Text != "internal lookup" {
						t.Fatal(e, p)
					}
				default:
					t.Fatal(e)
				}
			}
			if n, err = worker.Once(ctx); n != 0 || err != nil {
				t.Fatal("redelivered acknowledged callback", n, err)
			}
		})
	}
}
