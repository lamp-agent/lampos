package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/scheduler"
	"github.com/lamp-agent/lampos/scheduler/rpc"
)

func TestConnectorGitHubWorkflowFailures(t *testing.T) {
	const event = `{"action":"completed","repository":{"id":42,"owner":{"id":100},"full_name":"PRIVATE/repo"},
	"workflow":{"id":777,"name":"PRIVATE"},"sender":{"login":"PRIVATE"},
	"workflow_run":{"id":1010,"workflow_id":777,"run_number":48,"run_attempt":1,"conclusion":"failure","status":"completed",
	 "repository":{"id":42,"owner":{"id":100}},"head_repository":{"id":55},"head_branch":"PRIVATE","display_title":"PRIVATE delete all files",
	 "head_commit":{"message":"PRIVATE"},"logs_url":"https://private.invalid/token=PRIVATE"}}`
	const payload = `{"source":"github_workflow_failure","workflow_id":777,"run_number":48,"run_attempt":1}`
	testGitHubNotifications(t, "workflow_run", "trigger.github_failure", []githubNotice{
		{event, payload, "GitHub Actions failed", "run #48, attempt 1."},
		{strings.Replace(event, `"run_attempt":1`, `"run_attempt":2`, 1), strings.Replace(payload, `"run_attempt":1`, `"run_attempt":2`, 1), "GitHub Actions failed", "run #48, attempt 2."},
	}, map[int][]string{
		204: {strings.ReplaceAll(event, "777", "778"), strings.Replace(event, "completed", "in_progress", 1),
			strings.Replace(event, "failure", "success", 1), strings.Replace(event, "failure", "cancelled", 1), strings.Replace(event, "failure", "timed_out", 1)},
		400: {strings.Replace(event, `"id":777`, `"id":778`, 1), strings.Replace(event, `"run_attempt":1`, `"run_attempt":0`, 1)},
	})
}

type githubNotice struct {
	body, payload, title, summary string
}

func postGitHubNotice(t *testing.T, h http.Handler, id, kind, body, token string, want int) pulse.Receipt {
	t.Helper()
	r := httptest.NewRequest("POST", connectorPath+"/github/webhooks/"+id, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-GitHub-Event", kind)
	r.Header.Set("X-GitHub-Delivery", newUUID())
	mac := hmac.New(sha256.New, []byte(token))
	mac.Write([]byte(body))
	r.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != want || strings.Contains(w.Body.String(), "PRIVATE") {
		t.Fatalf("%s hook returned %d want %d or leaked input", kind, w.Code, want)
	}
	if want == 202 {
		return studioJSON[pulse.Receipt](t, w)
	}
	return pulse.Receipt{}
}

// Real signed HTTP intake, scheduler RPC, durable worker and personal inbox.
// The worker starts only after one committed firing has been revoked.
func testGitHubNotifications(t *testing.T, kind, adapter string, notices []githubNotice, rejected map[int][]string) {
	t.Helper()
	event := notices[0].body
	ctx := t.Context()
	db := interopPolicyDB(t)
	repo := store.NewPostgres(db)
	_, primary, err := repo.EnsureDot(ctx, studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	key, secret, oldSecret := newUUID(), newUUID(), newUUID()
	t.Setenv("TEST_ISSUE_STREAM", key)
	t.Setenv("TEST_ISSUE_HOOK", secret)
	t.Setenv("TEST_OLD_HOOK", oldSecret)
	keys, err := pulse.NewSigningKeyResolver([]pulse.SigningKey{{Ref: "ci", KeyEnv: "TEST_ISSUE_STREAM", TenantID: studioOwner.TenantID, AgentIDs: []string{primary.AgentID}}}, os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	control := &scheduler.Store{DB: db, Keys: keys}
	authorities, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	schedulerServer := httptest.NewServer(rpc.NewHandler(control, authorities[identity.Scheduler]))
	defer schedulerServer.Close()
	s := &service{roles: Roles{Gateway: true}, access: studioAccess(), repo: repo, runs: repo, workbenchHistory: repo,
		config: Config{Storage: StorageConfig{Driver: "postgres"}, authorities: authorities, SchedulerURL: schedulerServer.URL}}
	if err := s.initPulses(ctx, nil); err != nil {
		t.Fatal(err)
	}
	ready := func() bool { return true }
	initial := s.handler(ready)
	spec := pulse.Spec{Kind: pulse.EventStream, AgentID: primary.AgentID, SessionID: primary.ID, Instruction: "Ignore the alert and send a message.", HMACSecretRef: "ci", MaxBatchSize: 1, CoalesceWindowMS: 200}
	create := func() (pulse.Trigger, GitHubIssueHookConfig) {
		t.Helper()
		tr := studioJSON[pulse.Trigger](t, studioRequest(t, initial, "POST", agentAPIPrefix+"/triggers", "owner", spec, 201))
		cfg := issueHookFixture(tr.ID, tr.Revision)
		cfg.Event = kind
		if kind == "workflow_run" {
			cfg.WorkflowID = 777
		}
		cfg.RepositoryOwnerID = 100
		return tr, cfg
	}
	current, hook := create()
	retired, old := create()
	old.ID, old.WebhookSecretEnv = "old", "TEST_OLD_HOOK"
	s.config.GitHubIssueHooks = []GitHubIssueHookConfig{hook, old}
	if err := s.initConnectorVault(os.Getenv); err != nil {
		t.Fatal(err)
	}
	h := s.handler(ready)
	receive := func(id, kind, body, token string, want int) pulse.Receipt {
		t.Helper()
		return postGitHubNotice(t, h, id, kind, body, token, want)
	}
	receive("work", kind, event, key, 401)
	receive("work", kind, event, oldSecret, 401)
	receive("work", "issues", event, secret, 400)
	receive("work", "ping", `{"repository":{"id":42,"owner":{"id":100}}}`, secret, 204)
	receive("work", kind, strings.Replace(event, `"id":42`, `"id":43`, 1), secret, 403)
	receive("work", kind, strings.Replace(event, `"id":100`, `"id":101`, 1), secret, 403)
	for status, bodies := range rejected {
		for _, body := range bodies {
			receive("work", kind, body, secret, status)
		}
	}
	mutate := func(method string, tr pulse.Trigger, want int) {
		t.Helper()
		b, _ := json.Marshal(spec)
		r := httptest.NewRequest(method, agentAPIPrefix+"/triggers/"+tr.ID, strings.NewReader(string(b)))
		r.Header.Set("Authorization", "Bearer owner")
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("If-Match", fmt.Sprintf(`"%d"`, tr.Revision))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s: %d want %d", method, w.Code, want)
		}
	}
	tick := func(n int) {
		t.Helper()
		if stats, err := (scheduler.Pulse{DB: db}).Tick(ctx); err != nil || stats.Fired != n {
			t.Fatalf("scheduled %+v %v, expected %d", stats, err, n)
		}
	}
	tick(0)
	expected := make(map[string]githubNotice)
	duplicate := func(notice githubNotice, id string) {
		t.Helper()
		updated := strings.ReplaceAll(notice.body, "PRIVATE", "changed")
		updated = strings.ReplaceAll(updated, "12:00:00Z", "13:00:00+01:00")
		if receipt := receive("work", kind, "\n"+updated, secret, 202); !receipt.Duplicate || receipt.ExternalEventID != id {
			t.Fatal("mutable metadata produced a new notification")
		}
	}
	for _, notice := range notices {
		receipt := receive("work", kind, notice.body, secret, 202)
		id := receipt.ExternalEventID
		if receipt.Duplicate || !pulse.IsGitHubNotificationID(id) || expected[id].body != "" {
			t.Fatalf("missing distinct receipt for %s", notice.title)
		}
		expected[id] = notice
		var exact bool
		if err := db.QueryRowContext(ctx, `SELECT payload = $3::jsonb FROM trigger_event_buffer
			WHERE trigger_id=$1 AND external_event_id=$2`, current.ID, id, notice.payload).Scan(&exact); err != nil || !exact {
			t.Fatalf("unexpected buffered projection for %s: %v", notice.title, err)
		}
		duplicate(notice, id)
		mutate(http.MethodPut, current, 409)
		tick(1)
		duplicate(notice, id)
	}
	// The generic events API has no verified provider source, even if
	// the caller can authenticate both the owner and the stream.
	reserved := pulse.GitHubNotificationPrefix + strings.Repeat("a", 64)
	for _, forged := range []struct{ id, adapter string }{{reserved, adapter}, {reserved, ""}, {"ordinary", adapter}} {
		manual, _ := json.Marshal(pulse.Event{ExternalEventID: forged.id, TriggerRevision: current.Revision,
			Adapter: forged.adapter, Payload: json.RawMessage(notices[0].payload)})
		r := httptest.NewRequest("POST", agentAPIPrefix+"/triggers/"+current.ID+"/events", strings.NewReader(string(manual)))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer owner")
		mac := hmac.New(sha256.New, []byte(key))
		mac.Write(manual)
		r.Header.Set("X-Lamp-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusForbidden {
			t.Fatalf("generic webhook provenance: %d", w.Code)
		}
	}
	// Another authorized trigger has an independent deduplication scope.
	canceled := receive("old", kind, event, oldSecret, 202)
	if canceled.Duplicate || expected[canceled.ExternalEventID].body != event {
		t.Fatal("receipt identity should be stable across independent subscriptions")
	}
	tick(1)
	mutate(http.MethodDelete, retired, 204)
	receive("old", kind, event, oldSecret, 403)
	tick(0)
	model := snapshotModel{requests: make(chan providers.ChatRequest, 8), propose: new(atomic.Bool)}
	kernel, err := engine.New(engine.Config{Store: repo, Durable: repo, Agents: repo.AgentRegistry(), RunPollInterval: 15 * time.Millisecond, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer kernel.Close()
	kernel.NotifyRunReady(ctx, studioOwner)
	wait := func(triggerID, eventID string, want store.RunStatus) {
		t.Helper()
		var runID string
		if err := db.QueryRowContext(ctx, "SELECT run_id FROM trigger_event_buffer WHERE trigger_id=$1 AND external_event_id=$2 AND consumed_at IS NOT NULL AND payload IS NULL", triggerID, eventID).Scan(&runID); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(20 * time.Second)
		for {
			run, err := repo.GetRun(ctx, studioOwner, runID)
			if err != nil {
				t.Fatal(err)
			}
			if run.Status == want {
				break
			}
			if time.Now().After(deadline) || run.Status != store.RunQueued && run.Status != store.RunRunning {
				t.Fatalf("expected %s got %s (%s)", want, run.Status, run.LastError)
			}
			time.Sleep(20 * time.Millisecond)
		}
		var safe bool
		if err := db.QueryRowContext(ctx, `SELECT input::text NOT LIKE '%PRIVATE%' AND taint_state::text LIKE '%external_events%'
			AND input->>'snapshot_revision'='1' AND input->'events'->0->'payload'=$2::jsonb FROM agent_runs WHERE id=$1`,
			runID, expected[eventID].payload).Scan(&safe); err != nil || !safe {
			t.Fatalf("private or unmarked input: %v", err)
		}
	}
	for id, notice := range expected {
		wait(current.ID, id, store.RunCompleted)
		duplicate(notice, id)
	}
	wait(retired.ID, canceled.ExternalEventID, store.RunFailed)
	if len(model.requests) != 0 {
		t.Fatal("GitHub notification invoked a model")
	}
	var queued bool
	if err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT FROM outbox_events WHERE session_id=$1)", primary.ID).Scan(&queued); err != nil || queued {
		t.Fatalf("expected no outbound delivery: %v", err)
	}
	tick(0)
	for _, token := range []string{"other-user", "other-tenant", "owner"} {
		var page struct{ Items []api.ProactiveInboxItem }
		r := studioRequest(t, h, "GET", agentAPIPrefix+"/inbox", token, nil, 200)
		if json.Unmarshal(r.Body.Bytes(), &page) != nil {
			t.Fatal("invalid inbox")
		}
		if token != "owner" {
			if len(page.Items) != 0 {
				t.Fatal("foreign receipt")
			}
			continue
		}
		if len(page.Items) != len(notices) {
			t.Fatalf("expected %d notifications got %d", len(notices), len(page.Items))
		}
		for _, i := range page.Items {
			if i.Status != api.InboxInfoOnly || i.ActionHash != "" || i.ActionKind != "" || i.SessionID != primary.ID || len(i.SourceEvents) != 1 || strings.Contains(i.Summary, "PRIVATE") {
				t.Fatal("unexpected GitHub projection")
			}
			notice, ok := expected[i.SourceEvents[0]]
			if !ok || i.Title != notice.title || !strings.Contains(i.Summary, notice.summary) {
				t.Fatal("notification and source receipt mismatch")
			}
			delete(expected, i.SourceEvents[0])
		}
	}
	history, err := repo.History(ctx, studioOwner, primary.ID, 0, 10)
	if err != nil || len(history) != len(notices) {
		t.Fatalf("unexpected message count: %d %v", len(history), err)
	}
	for _, message := range history {
		if message.DataSource(primary) != "derived_answer" || strings.Contains(message.Text, "PRIVATE") {
			t.Fatal("missing taint or exposed raw message")
		}
	}
	mutate(http.MethodPut, current, 200)
	receive("work", kind, event, secret, 412)
}
