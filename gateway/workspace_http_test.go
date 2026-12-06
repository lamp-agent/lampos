package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	host "github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func TestPublicWorkspaceMaintenanceThroughRuntime(t *testing.T) {
	t.Setenv("LAMP_RUNTIME_TOKEN", strings.Repeat("r", 32))
	t.Setenv("LAMP_HANDS_TOKEN", "fixture")
	runtime := httptest.NewServer(testAPI(t, Roles{Harness: true}))
	defer runtime.Close()
	var purges, resets atomic.Int32
	back := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/hands/workspace/purge":
			if purges.Add(1) == 1 {
				w.WriteHeader(409)
				return
			}
		case "/v1/hands/computer/reset":
			var q hands.ResetComputerRequest
			if json.NewDecoder(r.Body).Decode(&q) != nil || q.OperationID != "reset-1" {
				t.Error("wrong operation key")
			}
			resets.Add(1)
		default:
			t.Error("unexpected computer route", r.URL.Path)
		}
		io.WriteString(w, "{}")
	}))
	defer back.Close()
	s, err := newService(context.Background(), Config{RuntimeURL: runtime.URL, Storage: StorageConfig{Driver: "memory"}, Hands: HandsConfig{URL: back.URL}, Principals: []Principal{
		{"tenant-a", "alice", "LAMP_TEST_ALICE_TOKEN"}, {"tenant-b", "alice", "LAMP_TEST_BOB_TOKEN"},
	}}, Roles{Gateway: true}, slog.Default(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	h := s.handler(func() bool { return true })
	const alice = "alice-secret"
	makeTask := func() string {
		var task sessionInfo
		rec := requestAPI(t, h, "POST", "/v1/subsessions", alice, `{"title":"Fixture"}`, "", 201)
		if err := json.Unmarshal(rec.Body.Bytes(), &task); err != nil || task.ID == "" {
			t.Fatal(rec.Body)
		}
		return "/v1/sessions/" + task.ID
	}
	task := makeTask()
	for _, query := range []string{"?purge_workspace=1", "?purge_workspace=true&purge_workspace=false"} {
		requestAPI(t, h, "DELETE", task+query, alice, "", "", 400)
	}
	requestAPI(t, h, "DELETE", task+"?purge_workspace=true", "bob-secret", "", "", 404)
	requestAPI(t, h, "DELETE", makeTask(), alice, "", "", 204)
	if purges.Load() != 0 {
		t.Fatal("unexpected purge")
	}
	requestAPI(t, h, "DELETE", task+"?purge_workspace=true", alice, "", "", 409)
	requestAPI(t, h, "DELETE", task+"?purge_workspace=true", "bob-secret", "", "", 404)
	requestAPI(t, h, "DELETE", task+"?purge_workspace=true", alice, "", "", 204)
	requestAPI(t, h, "POST", "/v1/computer/reset", "", "", "", 401)
	requestAPI(t, h, "POST", "/v1/computer/reset", alice, `{"user":"someone_else"}`, "", 400)
	req := httptest.NewRequest("POST", "/v1/computer/reset", nil)
	req.Header.Set("Authorization", "Bearer "+alice)
	req.Header.Set("Idempotency-Key", "reset-1")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 204 || w.Header().Get("Idempotency-Key") != "reset-1" || purges.Load() != 2 || resets.Load() != 1 {
		t.Fatalf("status %d, purges %d, resets %d", w.Code, purges.Load(), resets.Load())
	}
}

func TestComputerClaimPinsOnceAcrossToolSteps(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	obs, err := telemetry.Init(t.Context(), "lease-stage", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	defer obs.Shutdown(context.Background())
	var acquired, released atomic.Int32
	owner := api.Scope{TenantID: "t", UserID: "u"}
	run := store.Run{Owner: owner, ID: "run", SessionID: "session", LeaseEpoch: 4}
	back := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q hands.SandboxLeaseRequest
		if json.NewDecoder(r.Body).Decode(&q) != nil || q.SessionID != run.SessionID || q.RunID != run.ID || q.Epoch != 4 {
			t.Error("incorrect lease fence")
		}
		switch r.URL.Path {
		case "/v1/hands/sandbox-lease/acquire":
			acquired.Add(1)
		case "/v1/hands/sandbox-lease/release":
			released.Add(1)
		default:
			t.Error(r.URL.Path)
		}
		io.WriteString(w, "{}")
	}))
	defer back.Close()
	client, err := hands.NewClient(back.URL, "fixture", nil)
	if err != nil {
		t.Fatal(err)
	}
	adapter := handsAdapter{defaultClient: client}
	_, unused := adapter.bindComputerClaim(context.Background(), run, nil)
	unused()
	ctx, finish := adapter.bindComputerClaim(telemetry.WithAgentID(t.Context(), "computer-operator"), run, nil)
	if err := pinPersonalComputer(ctx, api.Scope{TenantID: "other", UserID: "u"}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	for range 2 {
		step, cancel := context.WithCancel(ctx)
		err := pinPersonalComputer(step, owner)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
	}
	if acquired.Load() != 1 || released.Load() != 0 {
		t.Fatal("reference did not span steps")
	}
	finish()
	if released.Load() != 1 {
		t.Fatal("claim retained a sandbox reference")
	}
	w := httptest.NewRecorder()
	telemetry.MetricsHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), "lamp_turn_stage_duration_ms_count{agent_id=\"computer-operator\",stage=\"4_sandbox_acquire\"} 1\n") {
		t.Fatalf("missing single acquisition sample\n%s", w.Body)
	}
}

func TestSignedComputerReferenceSurvivesRunHandoff(t *testing.T) {
	f := newIdentityFixture(t)
	ctx := context.Background()
	const operator = "computer-operator"
	if _, err := f.repo.AgentRegistry().Install(ctx, f.root.Owner, operator, registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	session, err := f.repo.OpenAgentSession(ctx, f.root.Owner, operator, "workspace lease")
	if err != nil {
		t.Fatal(err)
	}
	profile, err := f.hooks.ResolveExecutionSpec(ctx, session, engine.RunOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	old := f.claim(t, ctx, session, nil)
	service, err := host.New(ctx, host.Config{HostID: "fixture"}, host.NewMock())
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	handler, err := service.SignedHandler(f.keys[identity.Computerd], f.service.checkLease)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	adapter, err := newHands(HandsConfig{URL: server.URL}, func(string) string { return "" }, server.Client(), true)
	if err != nil {
		t.Fatal(err)
	}
	adapter.enableIdentity(nil, f.keys[identity.Runtime])
	count := func(want int) {
		t.Helper()
		status, err := service.Desktop(ctx, old.Owner, hands.DesktopRequest{Action: "status"})
		if err != nil || status.ActiveLeaseCount != want {
			t.Fatalf("want %d references, got %d (%v)", want, status.ActiveLeaseCount, err)
		}
	}
	pin := func(r store.Run) func() {
		t.Helper()
		claim, closeClaim := adapter.bindComputerClaim(ctx, r, f.repo.MarkPersonalComputerUsed)
		step, finishStep, err := f.hooks.BindRun(claim, r, profile)
		if err != nil {
			t.Fatal(err)
		}
		if err := pinPersonalComputer(step, r.Owner); err != nil {
			t.Fatal(err)
		}
		finishStep()
		return closeClaim
	}
	finishOld := pin(old)
	defer finishOld()
	count(1)
	if err := f.repo.ReleaseRunLease(ctx, old); err != nil {
		t.Fatal(err)
	}
	next, err := f.repo.ClaimRun(ctx, "new-replica", time.Minute)
	if err != nil || next == nil || !next.PersonalComputerUsed || next.LeaseEpoch <= old.LeaseEpoch {
		t.Fatalf("lost durable pin on handoff: %v", err)
	}
	finishNew := pin(*next)
	defer finishNew()
	count(2)
	finishOld()
	count(1)
	if _, err := f.repo.CancelRun(ctx, old.Owner, old.ID); err != nil {
		t.Fatal(err)
	}
	finishNew()
	count(0)
}
