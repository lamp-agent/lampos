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
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestBusinessCanaryOutcomeContract(t *testing.T) {
	for _, name := range []string{"succeeded", "failed", "duplicate", "unintended", "human_handoff"} {
		var got workbenchRequest
		wire, err := json.Marshal(workbenchRequest{BusinessOutcome: api.BusinessOutcome{Outcome: name}})
		if err != nil || json.Unmarshal(wire, &got) != nil || got.BusinessOutcome.Outcome != name {
			t.Fatal("workbench receipt did not round-trip", name)
		}
	}
	for _, bad := range []string{`null`, `{}`, `{"outcome":null}`, `{"outcome":"unknown"}`,
		`{"outcome":"failed","outcome":"succeeded"}`, `{"Outcome":"succeeded"}`, `{"outcome":"failed","note":"data"}`} {
		var receipt api.BusinessOutcome
		if json.Unmarshal([]byte(bad), &receipt) == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
	rows := []store.RunEvent{{Type: api.BusinessOutcomeEvent, Seq: 9, RunID: newUUID(), Data: json.RawMessage(`{"outcome":"failed"}`)}}
	hideFeedback(rows)
	if e := rows[0]; e.Type != "agent.stream.cursor" || e.RunID != "" || len(e.Data) != 0 || e.Seq != 9 {
		t.Fatal("business attestation leaked through the Gateway")
	}
}

func TestBusinessCanaryOutcomeReceipt(t *testing.T) {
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
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	repo := store.NewPostgres(db)
	const agent = "orders-reviewer"
	owner := api.Scope{TenantID: "app.orders", UserID: "customer"}
	actor := api.Participant{ActorID: "buyer", ActorType: "HUMAN", DisplayName: "Buyer"}
	for _, user := range []api.Scope{studioOwner, owner} {
		if _, _, err := repo.EnsureDot(ctx, user); err != nil {
			t.Fatal(err)
		}
	}
	catalog := repo.AgentRegistry()
	if _, err := catalog.Create(ctx, studioOwner, registry.Definition{ID: agent, Archetype: registry.TaskSpecialist, Visibility: registry.Private},
		registry.Version{SystemPrompt: "Check orders."}); err != nil {
		t.Fatal(err)
	}
	key := newUUID()
	digest := sha256.Sum256([]byte(key))
	exec(`INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status,developer_managed,
	    developer_user_id,developer_agent_id,developer_canary_enabled)
	    SELECT 'orders','Orders',$1,jsonb_build_array(id),'ACTIVE',true,owner_user_id,id,true
	    FROM agent_definitions WHERE id=$2`, developerAppVerifier(digest[:]), agent)
	if _, err := catalog.EnsureInstalled(ctx, owner, agent); err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE agent_definitions SET evolution_policy='{"enabled":true,"mode":"SUGGEST_ONLY","canary_traffic_pct":10}' WHERE id=$1`, agent)
	exec(`INSERT INTO agent_versions SELECT (jsonb_populate_record(v,
		'{"version":2,"parent_version":1,"lifecycle_state":"CANARY"}')).* FROM agent_versions v WHERE agent_id=$1 AND version=1`, agent)
	open := func(version int, cases string) {
		t.Helper()
		exec(`INSERT INTO evolution_agent_suites(user_id,agent_id,version,operation_id,digest,case_count,cases)
			SELECT owner_user_id,id,$2,$3,repeat('a',64),2,$4::jsonb FROM agent_definitions WHERE id=$1`,
			agent, version, newUUID(), cases)
		exec(`INSERT INTO evolution_campaigns(user_id,tenant_subject,agent_id,baseline_version,operation_id,status,policy,winner,canary_started_at)
			SELECT owner_user_id,'tenant',id,1,$2,'CANARY_ACTIVE',evolution_policy,2,now() FROM agent_definitions WHERE id=$1`, agent, newUUID())
	}
	s := &service{roles: Roles{Gateway: true, Harness: true}, access: studioAccess(), db: db,
		repo: repo, runs: repo, agents: catalog, config: Config{Storage: StorageConfig{Driver: "postgres"}}}
	if err := s.initTenantApps(ctx, os.Getenv); err != nil {
		t.Fatal(err)
	}
	h := s.handler(func() bool { return true })
	post := func(run, user, participant, body string) int {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, agentAPIPrefix+"/runs/"+run+"/business-outcome", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Lamp-App-Key", key)
		req.Header.Set("X-Lamp-User-ID", user)
		req.Header.Set("X-Lamp-Actor-ID", participant)
		req.Header.Set("X-Lamp-Actor-Type", "HUMAN")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w.Code
	}
	check := func(run, body string, want int) {
		t.Helper()
		if got := post(run, owner.UserID, actor.ActorID, body); got != want {
			t.Fatalf("outcome HTTP %d, want %d", got, want)
		}
	}
	const success = `{"outcome":"succeeded"}`
	const duplicate = `{"outcome":"duplicate"}`
	msg := store.ExternalMessage{Owner: owner, AppID: "orders", AgentID: agent, UpsertSession: true,
		ExternalSessionKey: "room", Participant: actor, Text: "Cancel my order"}
	admit := func() store.IngressReceipt {
		t.Helper()
		msg.ExternalMessageID = newUUID()
		receipt, err := repo.Ingress(ctx, msg)
		if err != nil {
			t.Fatal(err)
		}
		return receipt
	}
	claim := func(receipt store.IngressReceipt) *store.Run {
		t.Helper()
		run, err := repo.ClaimRun(ctx, "outcome-test", time.Minute)
		if err != nil || run == nil || run.ID != receipt.RunID {
			t.Fatalf("missing user turn: %v", err)
		}
		return run
	}
	turn := func() store.IngressReceipt {
		t.Helper()
		receipt := admit()
		run := claim(receipt)
		check(run.ID, success, 409)
		fake := store.RunEvent{Type: api.BusinessOutcomeEvent, Data: json.RawMessage(success)}
		if err := repo.AppendRunEvent(ctx, *run, fake); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("worker could forge receipt: %v", err)
		}
		if _, err := repo.CommitRunStep(ctx, *run, store.RunStep{Status: store.RunCompleted,
			Stream: []store.RunEvent{fake}, Checkpoint: json.RawMessage(`{}`)}); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("step could forge receipt: %v", err)
		}
		if _, err = repo.CommitRunStep(ctx, *run, store.RunStep{Status: store.RunCompleted,
			Checkpoint: json.RawMessage(fmt.Sprintf(`{"agent_version":%d,"ModelStep":1}`, run.AgentVersion))}); err != nil {
			t.Fatal(err)
		}
		return receipt
	}
	before := turn()
	open(1, `[{"id":"a","prompt":"Balance","answer":"zero"},{"id":"b","prompt":"Status","answer":"ok"}]`)
	plain := turn()
	check(plain.RunID, success, 409)
	exec(`UPDATE evolution_campaigns SET status='ROLLED_BACK'`)
	open(2, `[{"id":"cancel","prompt":"Cancel","answer":"done","tool_calls":[{"turn":1,"name":"cancel","arguments":"{}","result":"{}"}],
		"state_check":{"initial":{"order":"open"},"expected":{"order":"cancelled"},"expected_effects":{"cancel":1},
		"transitions":[{"fixture":1,"set":{"order":"cancelled"},"effects":["cancel"]}]}},
		{"id":"read","prompt":"Status","answer":"ok"}]`)
	check(before.RunID, success, 409)
	check(plain.RunID, success, 409)
	r := turn()
	check(r.RunID, `{"outcome":"failed","outcome":"succeeded"}`, 400)
	if got := post(r.RunID, "other", actor.ActorID, success); got != 403 && got != 404 {
		t.Fatalf("other owner HTTP %d", got)
	}
	other := msg
	other.Participant.ActorID, other.ExternalMessageID, other.DeliveryMode = "neighbor", newUUID(), store.IngestOnly
	if _, err := repo.Ingress(ctx, other); err != nil {
		t.Fatal(err)
	}
	if got := post(r.RunID, owner.UserID, "neighbor", success); got != 403 {
		t.Fatalf("other room participant HTTP %d", got)
	}
	start, results := make(chan struct{}), make(chan int, 4)
	for _, body := range []string{success, duplicate, success, duplicate} {
		go func() {
			<-start
			results <- post(r.RunID, owner.UserID, actor.ActorID, body)
		}()
	}
	close(start)
	counts := make(map[int]int)
	for range 4 {
		counts[<-results]++
	}
	if counts[204] != 2 || counts[409] != 2 {
		t.Fatalf("concurrent outcomes diverged: %v", counts)
	}
	var n, votes int
	var seq uint64
	var data string
	err = db.QueryRowContext(ctx, `SELECT count(*),max(seq_no),max(data::text),
		(SELECT count(*) FROM run_stream_events WHERE event_type='agent.feedback.negative')
		FROM run_stream_events WHERE run_id=$1 AND event_type=$2`, r.RunID, api.BusinessOutcomeEvent).Scan(&n, &seq, &data, &votes)
	if err != nil || n != 1 || votes != 0 {
		t.Fatalf("outcomes=%d votes=%d err=%v", n, votes, err)
	}
	rows, err := repo.ListRunEvents(ctx, owner, r.SessionID, seq-1, 1)
	if err != nil || len(rows) != 1 || rows[0].Type != "agent.stream.cursor" || rows[0].Seq != seq || rows[0].RunID != "" || len(rows[0].Data) != 0 {
		t.Fatalf("private outcome in journal: %v %v", rows, err)
	}
	// A terminal run can still have committed a business action. Never
	// accept a success for these runs, even when the backend observed it.
	cancel := func(id string) {
		t.Helper()
		if _, err := repo.CancelRun(api.WithInitiatingParticipant(ctx, actor), owner, id); err != nil {
			t.Fatal(err)
		}
	}
	queued := admit()
	cancel(queued.RunID)
	check(queued.RunID, duplicate, 409)
	started := claim(admit())
	cancel(started.ID)
	check(started.ID, success, 409)
	check(started.ID, `{"outcome":"human_handoff"}`, 204)
	for _, tc := range []struct {
		event, checkpoint, report string
		want                      int
	}{
		{"", `{}`, duplicate, 409},
		{"tool.call", `{}`, duplicate, 204},
		{"", `{"phase":"TOOL_DISPATCHING"}`, `{"outcome":"failed"}`, 204},
		{"", `{"tool_intent":{}}`, `{"outcome":"unintended"}`, 204},
		{"tool.result", `{"agent_version":999}`, duplicate, 409},
	} {
		failed := claim(admit())
		step := store.RunStep{Status: store.RunFailed, Checkpoint: json.RawMessage(tc.checkpoint)}
		if tc.event != "" {
			step.Stream = []store.RunEvent{{Type: tc.event, Data: json.RawMessage(`{}`)}}
		}
		if _, err := repo.CommitRunStep(ctx, *failed, step); err != nil {
			t.Fatal(err)
		}
		check(failed.ID, success, 409)
		check(failed.ID, tc.report, tc.want)
	}
	crashed := claim(admit())
	if err := repo.AppendRunEvent(ctx, *crashed, store.RunEvent{Type: "agent.tool.started", Data: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE agent_runs SET lease_expires_at=now()-interval '1 second' WHERE id=$1`, crashed.ID)
	if got, err := repo.ClaimRun(store.WithMaxCrashTakeovers(ctx, 0), "retry", time.Minute); err != nil || got != nil {
		t.Fatalf("expected quarantine after a tool dispatch: %v", err)
	}
	check(crashed.ID, success, 409)
	check(crashed.ID, duplicate, 204)
	check(crashed.ID, duplicate, 204)
	check(crashed.ID, `{"outcome":"failed"}`, 409)
	late := turn()
	exec(`UPDATE evolution_campaigns SET status='PROMOTED' WHERE status='CANARY_ACTIVE'`)
	check(late.RunID, success, 409)
	check(r.RunID, data, 204)
	exec(`UPDATE tenant_apps SET status='DISABLED' WHERE id='orders'`)
	if got := post(r.RunID, owner.UserID, actor.ActorID, data); got != 401 && got != 403 {
		t.Fatalf("revoked application retry HTTP %d", got)
	}
}
