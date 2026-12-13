package gateway

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestQuarantinedFeedbackThroughSignedGateway(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			start := time.Now()
			keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return start.Add(time.Since(start)) })
			if err != nil {
				t.Fatal(err)
			}
			appKey := newUUID()
			cfg := Config{TenantApps: []TenantAppConfig{{ID: "support", Name: "Support", APIKeyEnv: "KEY", Allowed: []string{api.DefaultAgentID}}}}
			back := &service{roles: Roles{Harness: true}, config: cfg, runtimeAuthority: keys[identity.Runtime]}
			if backend == "postgres" {
				dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
				if dsn == "" {
					t.Skip("set LAMP_TEST_POSTGRES_DSN")
				}
				db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				pg := store.NewPostgres(db)
				back.db, back.repo, back.runs, back.agents = db, pg, pg, pg.AgentRegistry()
			} else {
				mem := store.NewMemory()
				back.repo, back.runs, back.agents = mem, mem, mem.AgentRegistry()
			}
			if err := back.initTenantApps(ctx, func(string) string { return appKey }); err != nil {
				t.Fatal(err)
			}
			runtime := httptest.NewServer(back.handler(func() bool { return true }))
			defer runtime.Close()
			brain, err := newBrainClient(runtime.URL, "", keys[identity.Gateway])
			if err != nil {
				t.Fatal(err)
			}
			front := &service{roles: Roles{Gateway: true}, brain: brain, access: &access{userAuthority: keys[identity.Gateway]}}
			defer front.close()
			router := front.handler(func() bool { return true })
			owner := api.Scope{TenantID: "app.support", UserID: "customer"}
			alice := api.Participant{ActorID: "alice", ActorType: "HUMAN", DisplayName: "Alice"}
			bob := api.Participant{ActorID: "bob", ActorType: "HUMAN", DisplayName: "Bob"}
			bot := api.Participant{ActorID: "alice", ActorType: "AGENT", DisplayName: "Assistant"}
			msg := store.ExternalMessage{Owner: owner, AppID: "support", AgentID: api.DefaultAgentID, ExternalSessionKey: "group",
				ExternalMessageID: "first", Topology: "GROUP", UpsertSession: true, Participant: alice, Text: "private input marker"}
			ingress := back.repo.(store.ExternalIngress)
			receipt, err := ingress.Ingress(ctx, msg)
			if err != nil || receipt.RunID == "" {
				t.Fatalf("ingress: %v", err)
			}
			// Both denied principals are actual room members.
			for _, member := range []api.Participant{bob, bot} {
				msg.Participant, msg.ExternalMessageID, msg.DeliveryMode = member, newUUID(), store.IngestOnly
				if _, err := ingress.Ingress(ctx, msg); err != nil {
					t.Fatal(err)
				}
			}
			callRun := func(id string, actor api.Participant, suffix, body string, want int) {
				t.Helper()
				path := agentAPIPrefix + "/runs/" + id
				method := http.MethodPost
				if suffix == "" {
					method = http.MethodGet
				}
				r := httptest.NewRequest(method, path+suffix, strings.NewReader(body))
				r.Header.Set("X-Lamp-App-Key", appKey)
				r.Header.Set("X-Lamp-User-ID", owner.UserID)
				r.Header.Set("X-Lamp-Actor-ID", actor.ActorID)
				r.Header.Set("X-Lamp-Actor-Type", actor.ActorType)
				w := httptest.NewRecorder()
				router.ServeHTTP(w, r)
				if w.Code != want || strings.Contains(w.Body.String(), "private input marker") {
					t.Errorf("%s %s %s got HTTP %d, want %d with no private input", actor.ActorID, actor.ActorType, suffix, w.Code, want)
				}
			}
			call := func(actor api.Participant, suffix, body string, want int) {
				t.Helper()
				callRun(receipt.RunID, actor, suffix, body, want)
			}
			const vote = `{"rating":"negative","reason":"slow_response"}`
			call(alice, "/feedback", vote, 204)
			ttl := 5 * time.Millisecond
			if back.db != nil {
				ttl = time.Minute
			}
			claim, err := back.runs.ClaimRun(ctx, "first", ttl)
			if err != nil || claim == nil || claim.ID != receipt.RunID {
				t.Fatalf("claim: %v", err)
			}
			if back.db != nil {
				if _, err := back.db.ExecContext(ctx, "UPDATE agent_runs SET lease_expires_at=to_timestamp(0) WHERE id=$1", receipt.RunID); err != nil {
					t.Fatal(err)
				}
			} else {
				time.Sleep(time.Until(claim.LeaseExpiresAt) + time.Millisecond)
			}
			if next, err := back.runs.ClaimRun(store.WithMaxCrashTakeovers(ctx, 0), "second", time.Minute); err != nil || next != nil {
				t.Fatalf("expected quarantine: %v", err)
			}
			run, err := back.runs.GetRun(ctx, owner, receipt.RunID)
			if err != nil || run.Status != store.RunQuarantined || run.Input != nil || run.Checkpoint != nil || run.Overrides != nil {
				t.Fatalf("expected redacted quarantine, status %s: %v", run.Status, err)
			}
			db := back.runs.(store.ReasonedNegativeFeedbackStore)
			if err := db.RecordNegativeFeedback(api.WithInitiatingParticipant(ctx, alice), owner, run.ID); err != nil {
				t.Errorf("initiator's direct retry: %v", err)
			}
			for _, denied := range []context.Context{ctx, api.WithInitiatingParticipant(ctx, bob), api.WithInitiatingParticipant(ctx, bot)} {
				if err := db.RecordNegativeFeedbackWithReason(denied, owner, run.ID, api.FeedbackSlowResponse); !errors.Is(err, api.ErrForbidden) {
					t.Errorf("unauthorized retry: %v", err)
				}
			}
			call(alice, "", "", 200)
			call(alice, "/feedback", vote, 204)
			call(alice, "/feedback", `{"rating":"negative"}`, 204)
			call(alice, "/feedback", `{"rating":"negative","reason":"wrong_tool"}`, 409)
			for _, denied := range []api.Participant{bob, bot} {
				call(denied, "/feedback", vote, 403)
			}
			call(alice, "/cancel", "", 403)
			// The same authenticated actor owns the trigger, but the event
			// batch has no initiating customer message to vote on.
			batch, err := back.runs.CreateRun(ctx, store.Run{
				Owner: owner, SessionID: receipt.SessionID, Origin: store.OriginProactiveEventBatch,
				Input: []byte(`{"participant":{"actor_id":"alice","actor_type":"HUMAN"},"analysis_only":true,
					"Text":"private input marker","events":[{"seq_no":1,"external_event_id":"ticket","payload":{"status":"open"}}]}`),
			})
			if err != nil {
				t.Fatal(err)
			}
			callRun(batch.ID, alice, "/feedback", vote, http.StatusForbidden)
			callRun(batch.ID, alice, "/feedback", `{"rating":"negative"}`, http.StatusForbidden)
			events, err := back.runs.ListRunEvents(ctx, owner, receipt.SessionID, 0, 50)
			if err != nil {
				t.Fatal(err)
			}
			votes := 0
			for _, event := range events {
				if event.Type == "agent.feedback.negative" && event.RunID == batch.ID {
					t.Fatal("scheduled business event batch received a customer vote")
				}
				if event.Type == "agent.feedback.negative" && event.RunID == run.ID {
					votes++
				}
			}
			if votes != 1 {
				t.Fatalf("quarantine retries produced %d votes", votes)
			}
			// A legacy store does not promise an in-lock actor check. Never
			// delegate an otherwise unverifiable vote to such an adapter.
			adapters := []store.RunStore{legacyFeedbackAdapter{RunStore: back.runs}}
			if m, ok := back.runs.(*store.Memory); ok {
				adapters = append(adapters, unverifiedFeedbackAdapter{m})
			}
			for _, adapter := range adapters {
				old := &service{roles: Roles{Harness: true}, runs: adapter}
				_, err = old.localWorkbench(ctx, workbenchRequest{Owner: owner, Action: "interactive.feedback", ID: run.ID, ActorID: alice.ActorID, ActorType: alice.ActorType})
				if !errors.Is(err, api.ErrForbidden) {
					t.Fatalf("unverified adapter %T received a quarantined vote: %v", adapter, err)
				}
			}
		})
	}
}

type legacyFeedbackAdapter struct{ store.RunStore }

func (legacyFeedbackAdapter) RecordNegativeFeedback(context.Context, api.Scope, string) error {
	return nil
}

type unverifiedFeedbackAdapter struct{ *store.Memory }

func (unverifiedFeedbackAdapter) RecordNegativeFeedbackWithReason(context.Context, api.Scope, string, api.FeedbackReason) error {
	return nil
}
