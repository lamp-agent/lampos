package gateway

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/scheduler"
)

// A previous claim, app key or valid room grant cannot carry authority over
// an application revocation, a reviewer change or a downgraded scheduler.
func TestBriefingRechecksApplication(t *testing.T) {
	f := newIdentityFixture(t)
	owner := api.Scope{TenantID: "app.orders", UserID: "buyer"}
	actor := api.Participant{ActorID: "subscriber", ActorType: "HUMAN", DisplayName: "Alice"}
	ctx := api.WithInitiatingParticipant(t.Context(), actor)
	msg := store.ExternalMessage{Owner: owner, AgentID: api.DefaultAgentID, AppID: "orders", ExternalMessageID: "seed", ExternalSessionKey: "order", Topology: "DIRECT", Participant: actor, UpsertSession: true, DeliveryMode: store.IngestOnly, Text: "Order updates"}
	receipt, err := f.repo.Ingress(ctx, msg)
	if err != nil {
		t.Fatal(err)
	}
	room, err := f.repo.Get(ctx, owner, receipt.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	cfg := tenantApp{appPolicy: appPolicy{ID: "orders", Allowed: []string{room.AgentID}, Managed: true}, settings: TenantAppConfig{Status: "ACTIVE"}}
	apps := map[string]tenantApp{"orders": cfg}
	f.service.tenantApps = &tenantAppRegistry{apps: apps}
	in := engine.RunInput{AnalysisOnly: true, Participant: &actor}
	input, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	queued, err := f.repo.CreateRun(ctx, store.Run{ID: newUUID(), Owner: owner, SessionID: room.ID, Origin: store.OriginProactiveEventBatch, Input: input})
	if err != nil {
		t.Fatal(err)
	}
	claimRun := func(worker string) store.Run {
		t.Helper()
		run, err := f.repo.ClaimRun(ctx, worker, time.Minute)
		if err != nil || run == nil || run.ID != queued.ID {
			t.Fatalf("claim %s failed: %v", worker, err)
		}
		return *run
	}
	r := claimRun("first")
	p := engine.HarnessProfile{AgentID: room.AgentID, AgentVersion: room.AgentVersion}
	_, stop, err := f.hooks.BindRun(ctx, r, p)
	if err != nil {
		t.Fatal(err)
	}
	stop()
	if err := f.repo.ReleaseRunLease(ctx, r); err != nil {
		t.Fatal(err)
	}
	r = claimRun("successor")
	for _, what := range []string{"disabled", "agent-removed", "lost-analysis", "wrong-actor", "tool", "operator-replacement"} {
		t.Run(what, func(t *testing.T) {
			app, claim, profile := cfg, r, p
			switch what {
			case "disabled":
				app.settings.Status = "DISABLED"
			case "agent-removed":
				app.Allowed = nil
			case "lost-analysis":
				claim.Input = json.RawMessage(`{}`)
			case "wrong-actor":
				claim.Input = json.RawMessage(`{"analysis_only":true,"participant":{"actor_type":"HUMAN","actor_id":"bob"}}`)
			case "tool":
				profile.ToolNames = []string{"current_time"}
			case "operator-replacement":
				app.Managed = false
			}
			apps["orders"] = app
			_, clean, err := f.hooks.BindRun(ctx, claim, profile)
			if clean != nil {
				clean()
			}
			if !errors.Is(err, api.ErrForbidden) {
				t.Fatalf("expected revoked grant, got %v", err)
			}
		})
	}
}

// Drive the public business endpoint against actual admitted event batches.
// A second write to a wanted publication is allowed only for its missing
// content verdict. The external receipt must never expose the human's vote.
func TestPostgresBriefingContentReview(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	ctx := t.Context()
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	repo := store.NewPostgres(db)
	const agent = "briefing"
	caller := pulse.Caller{Owner: api.Scope{TenantID: "app.orders", UserID: "customer"}, ActorID: "buyer", ActorType: "HUMAN", AnalysisOnly: true}
	for _, owner := range []api.Scope{studioOwner, caller.Owner} {
		if _, _, err := repo.EnsureDot(ctx, owner); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := repo.AgentRegistry().Create(ctx, studioOwner, registry.Definition{ID: agent, Archetype: registry.TaskSpecialist, Visibility: registry.Private},
		registry.Version{SystemPrompt: "Summarize orders."}); err != nil {
		t.Fatal(err)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	key := newUUID()
	digest := sha256.Sum256([]byte(key))
	exec(`INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status,developer_managed,
		developer_user_id,developer_agent_id,developer_canary_enabled)
		SELECT 'orders','Orders',$1,jsonb_build_array(id),'ACTIVE',true,owner_user_id,id,true
		FROM agent_definitions WHERE id=$2`, developerAppVerifier(digest[:]), agent)
	if _, err := repo.AgentRegistry().EnsureInstalled(ctx, caller.Owner, agent); err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE agent_definitions SET evolution_policy='{"enabled":true,"mode":"SUGGEST_ONLY","signal_threshold":10,"allowed_targets":["PROMPT"]}' WHERE id=$1`, agent)
	exec(`INSERT INTO evolution_agent_suites(user_id,agent_id,version,operation_id,digest,case_count,cases)
		SELECT owner_user_id,id,1,'events',repeat('a',64),2,'[
		 {"id":"notice","prompt":"Check","event_payload":"{}","answer":"Shipped"},
		 {"id":"quiet","prompt":"Ignore","event_payload":"{}","expect_suppressed":true}]'
		FROM agent_definitions WHERE id=$1`, agent)
	room, err := repo.Ingress(ctx, store.ExternalMessage{Owner: caller.Owner, AppID: "orders", AgentID: agent,
		Topology: "DIRECT", UpsertSession: true, ExternalSessionKey: "shipment", ExternalMessageID: "seed",
		Participant: api.Participant{ActorID: caller.ActorID, ActorType: caller.ActorType, DisplayName: "Buyer"},
		Text:        "Order updates", DeliveryMode: store.IngestOnly})
	if err != nil {
		t.Fatal(err)
	}
	control := &scheduler.Store{DB: db}
	tr, err := control.Create(ctx, caller, pulse.Spec{SessionID: room.SessionID, AgentID: agent,
		Kind: pulse.EventStream, Instruction: "Brief me.", OperationID: "watch", MaxBatchSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	fire := func(event string, publish bool) string {
		t.Helper()
		body := fmt.Sprintf(`{"external_event_id":%q,"trigger_revision":1,"payload":{}}`, event)
		if _, err := control.Ingest(ctx, caller, tr.ID, []byte(body), ""); err != nil {
			t.Fatal(err)
		}
		if stats, err := (scheduler.Pulse{DB: db}).Tick(ctx); err != nil || stats.Fired != 1 {
			t.Fatalf("fire %+v: %v", stats, err)
		}
		run, err := repo.ClaimRun(ctx, "worker", time.Minute)
		if err != nil || run == nil || run.SessionID != room.SessionID {
			t.Fatal("claim briefing", err)
		}
		checkpoint := fmt.Sprintf(`{"agent_version":1,"checkpoint_version":%d}`, api.BriefingCheckpointVersion)
		step := store.RunStep{Status: store.RunCompletedSuppressed, Checkpoint: json.RawMessage(checkpoint)}
		if publish {
			session, err := repo.Get(ctx, caller.Owner, room.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			id := api.RunEventID(run.ID, 1, 0)
			step.Status, step.ExpectedHead = store.RunCompleted, session.LastSeq
			step.Events = []harness.SessionEvent{{ID: id, Role: api.Assistant, Modality: api.Text, Text: "Shipped",
				Participant:       &api.Participant{ActorID: agent, ActorType: "AGENT", DisplayName: agent},
				ExternalMessageID: "lamp:event:" + id, BotHopCount: 1,
				Tool: json.RawMessage(`{"lamp_eval_proactive":true,"lamp_untrusted_source":"derived_answer"}`)}}
			step.Stream = []store.RunEvent{{Type: "turn.completed", Data: json.RawMessage(fmt.Sprintf(`{"event_id":%q}`, id))}}
		}
		if _, err := repo.CommitRunStep(ctx, *run, step); err != nil {
			t.Fatal(err)
		}
		return run.ID
	}
	s := &service{roles: Roles{Gateway: true, Harness: true}, access: studioAccess(), db: db,
		repo: repo, runs: repo, agents: repo.AgentRegistry(), config: Config{Storage: StorageConfig{Driver: "postgres"}}}
	if err := s.initTenantApps(ctx, os.Getenv); err != nil {
		t.Fatal(err)
	}
	h := s.handler(func() bool { return true })
	post := func(run, actor, body string) int {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, agentAPIPrefix+"/runs/"+run+"/briefing-review", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Lamp-App-Key", key)
		req.Header.Set("X-Lamp-User-ID", caller.Owner.UserID)
		req.Header.Set("X-Lamp-Actor-ID", actor)
		req.Header.Set("X-Lamp-Actor-Type", "HUMAN")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w.Code
	}
	check := func(run, body string, want int) {
		t.Helper()
		if got := post(run, caller.ActorID, body); got != want {
			t.Fatalf("briefing review HTTP %d, want %d", got, want)
		}
	}
	const decision = `{"expected_decision":"publish"}`
	const correct = `{"expected_decision":"publish","content_verdict":"correct"}`
	const incorrect = `{"expected_decision":"publish","content_verdict":"incorrect"}`
	quiet := fire("silent", false)
	check(quiet, incorrect, 409)
	check(quiet, decision, 204)
	check(quiet, incorrect, 409)
	full := fire("full", true)
	check(full, `{"expected_decision":"suppress","content_verdict":"incorrect"}`, 400)
	check(full, correct, 204)
	check(full, incorrect, 409)
	closed := fire("closed", true)
	check(closed, decision, 204)
	run := fire("race", true)
	check(run, decision, 204)
	if got := post(run, "somebody-else", incorrect); got != http.StatusForbidden {
		t.Fatalf("unauthorized supplement HTTP %d", got)
	}
	reviewed := func() (string, time.Time) {
		t.Helper()
		got, err := control.EventStatus(ctx, caller, tr.ID, pulse.EventStatusQuery{AgentID: agent, ExternalEventID: "race", IncludeReview: true})
		if err != nil || got.ReviewState != pulse.ReviewRecorded || got.RunID != run {
			t.Fatalf("event receipt changed: %+v %v", got, err)
		}
		var verdict string
		var when time.Time
		if err := db.QueryRowContext(ctx, `SELECT coalesce(content_verdict,''),reviewed_at FROM evolution_briefing_reviews
			WHERE run_id=$1 AND actual_decision='publish' AND expected_decision='publish'`, run).Scan(&verdict, &when); err != nil {
			t.Fatal(err)
		}
		return verdict, when
	}
	empty, before := reviewed()
	if empty != "" {
		t.Fatal("decision-only review inferred content quality")
	}
	listener, err := pgpool.Listen(ctx, dsn, "lamp_evolution_watch")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	start, results := make(chan struct{}), make(chan int, 4)
	for _, body := range []string{correct, incorrect, correct, incorrect} {
		go func() {
			<-start
			results <- post(run, caller.ActorID, body)
		}()
	}
	close(start)
	counts := make(map[int]int)
	for range 4 {
		counts[<-results]++
	}
	if counts[204] != 2 || counts[409] != 2 {
		t.Fatalf("concurrent votes diverged: %v", counts)
	}
	select {
	case <-listener.Notify:
	case <-time.After(3 * time.Second):
		t.Fatal("supplement did not notify the trial watcher")
	}
	verdict, after := reviewed()
	if !after.After(before) || verdict != "correct" && verdict != "incorrect" {
		t.Fatal("supplement did not advance the sampling timestamp")
	}
	// A new publication closes the old admission window. Replays stay
	// idempotent, but a missing verdict can no longer be supplied.
	if _, err := repo.AgentRegistry().Publish(ctx, studioOwner, agent, registry.Version{SystemPrompt: "Updated briefing."}, 1); err != nil {
		t.Fatal(err)
	}
	check(closed, incorrect, 409)
	check(closed, decision, 204)
	check(run, decision, 204)
	check(run, fmt.Sprintf(`{"expected_decision":"publish","content_verdict":%q}`, verdict), 204)
	if got, last := reviewed(); got != verdict || !last.Equal(after) {
		t.Fatal("idempotent retry changed the assessment")
	}
}
