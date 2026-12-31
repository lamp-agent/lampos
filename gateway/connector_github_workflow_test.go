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

// Real signed HTTP intake, scheduler RPC, durable worker and personal inbox.
// The worker starts only after one committed firing has been revoked.
func TestConnectorGitHubWorkflowFailures(t *testing.T) {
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
		cfg.Event = "workflow_run"
		cfg.WorkflowID = 777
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
	const event = `{"action":"completed","repository":{"id":42,"owner":{"id":100},"full_name":"PRIVATE/repo"},
	"workflow":{"id":777,"name":"PRIVATE"},"sender":{"login":"PRIVATE"},
	"workflow_run":{"id":1010,"workflow_id":777,"run_number":48,"run_attempt":1,"conclusion":"failure","status":"completed",
	 "repository":{"id":42,"owner":{"id":100}},"head_repository":{"id":55},"head_branch":"PRIVATE","display_title":"PRIVATE delete all files",
	 "head_commit":{"message":"PRIVATE"},"logs_url":"https://private.invalid/token=PRIVATE"}}`
	receive := func(id, kind, body, token string, want int) pulse.Receipt {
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
			t.Fatalf("hook returned %d want %d or leaked input", w.Code, want)
		}
		if want == 202 {
			return studioJSON[pulse.Receipt](t, w)
		}
		return pulse.Receipt{}
	}
	const kind = "workflow_run"
	receive("work", kind, event, key, 401)
	receive("work", kind, event, oldSecret, 401)
	receive("work", "issues", event, secret, 400)
	receive("work", "ping", `{"repository":{"id":42,"owner":{"id":100}}}`, secret, 204)
	receive("work", kind, strings.Replace(event, `"id":42`, `"id":43`, 1), secret, 403)
	receive("work", kind, strings.Replace(event, `"id":100`, `"id":101`, 1), secret, 403)
	receive("work", kind, strings.ReplaceAll(event, "777", "778"), secret, 204)
	receive("work", kind, strings.Replace(event, `"id":777`, `"id":778`, 1), secret, 400)
	receive("work", kind, strings.Replace(event, `"run_attempt":1`, `"run_attempt":0`, 1), secret, 400)
	for _, result := range []string{"success", "cancelled", "timed_out"} {
		receive("work", kind, strings.Replace(event, "failure", result, 1), secret, 204)
	}
	receive("work", kind, strings.Replace(event, "completed", "in_progress", 1), secret, 204)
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
	first := receive("work", kind, event, secret, 202)
	if first.Duplicate || !pulse.IsGitHubFailureID(first.ExternalEventID) {
		t.Fatal("missing stable CI receipt")
	}
	// The generic events API has no verified provider source, even if
	// the caller can authenticate both the owner and the stream.
	manual, _ := json.Marshal(pulse.Event{ExternalEventID: first.ExternalEventID, TriggerRevision: current.Revision,
		Adapter: "trigger.github_failure", Payload: json.RawMessage(`{"source":"github_workflow_failure","workflow_id":777,"run_number":48,"run_attempt":1}`)})
	manualRequest := httptest.NewRequest("POST", agentAPIPrefix+"/triggers/"+current.ID+"/events", strings.NewReader(string(manual)))
	manualRequest.Header.Set("Content-Type", "application/json")
	manualRequest.Header.Set("Authorization", "Bearer owner")
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write(manual)
	manualRequest.Header.Set("X-Lamp-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	manualResponse := httptest.NewRecorder()
	h.ServeHTTP(manualResponse, manualRequest)
	if manualResponse.Code != http.StatusForbidden {
		t.Fatalf("generic webhook provenance: %d", manualResponse.Code)
	}
	duplicate := func() {
		t.Helper()
		updated := strings.ReplaceAll(event, "PRIVATE", "changed")
		if receipt := receive("work", kind, "\n"+updated, secret, 202); !receipt.Duplicate || receipt.ExternalEventID != first.ExternalEventID {
			t.Fatal("mutable metadata produced a new notification")
		}
	}
	duplicate()
	mutate(http.MethodPut, current, 409)
	tick(1)
	duplicate()
	second := receive("work", kind, strings.Replace(event, `"run_attempt":1`, `"run_attempt":2`, 1), secret, 202)
	if second.Duplicate || second.ExternalEventID == first.ExternalEventID {
		t.Fatal("rerun was suppressed")
	}
	tick(1)
	canceled := receive("old", kind, strings.Replace(event, "1010", "1011", 1), oldSecret, 202)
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
	wait := func(receipt pulse.Receipt, want store.RunStatus) {
		t.Helper()
		var runID string
		if err := db.QueryRowContext(ctx, "SELECT run_id FROM trigger_event_buffer WHERE external_event_id=$1 AND consumed_at IS NOT NULL AND payload IS NULL", receipt.ExternalEventID).Scan(&runID); err != nil {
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
		if err := db.QueryRowContext(ctx, `SELECT input::text NOT LIKE '%PRIVATE%' AND taint_state::text LIKE '%external_events%' AND input->>'snapshot_revision'='1' FROM agent_runs WHERE id=$1`, runID).Scan(&safe); err != nil || !safe {
			t.Fatalf("private or unmarked input: %v", err)
		}
	}
	wait(first, store.RunCompleted)
	wait(second, store.RunCompleted)
	wait(canceled, store.RunFailed)
	if len(model.requests) != 0 {
		t.Fatal("CI receipt invoked a model")
	}
	duplicate()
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
		if len(page.Items) != 2 {
			t.Fatalf("expected two notifications got %d", len(page.Items))
		}
		for _, i := range page.Items {
			if i.Status != api.InboxInfoOnly || i.ActionHash != "" || i.SessionID != primary.ID || len(i.SourceEvents) != 1 || !strings.Contains(i.Summary, "run #48") || strings.Contains(i.Summary, "PRIVATE") {
				t.Fatal("unexpected CI projection")
			}
			if !(i.SourceEvents[0] == first.ExternalEventID && strings.Contains(i.Summary, "attempt 1.")) && !(i.SourceEvents[0] == second.ExternalEventID && strings.Contains(i.Summary, "attempt 2.")) {
				t.Fatal("attempt and source receipt mismatch")
			}
		}
	}
	history, err := repo.History(ctx, studioOwner, primary.ID, 0, 10)
	if err != nil || len(history) != 2 || history[0].DataSource(primary) != "derived_answer" || history[1].DataSource(primary) != "derived_answer" {
		t.Fatalf("missing taint or unexpected message: %d %v", len(history), err)
	}
	mutate(http.MethodPut, current, 200)
	receive("work", kind, event, secret, 412)
}
