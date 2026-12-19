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
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestTimelineRPCPreservesDomainFailures(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "tenant", UserID: "alice"}
	db := store.NewMemory()
	dot, session, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.CreateRun(ctx, store.Run{ID: newUUID(), Owner: owner, SessionID: session.ID, DotID: dot.ID, Input: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("r", 32)
	runtime := &service{roles: Roles{Harness: true}, repo: db, internalToken: token}
	mux := http.NewServeMux()
	runtime.mountBrain(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	brain, err := newBrainClient(server.URL, token)
	if err != nil {
		t.Fatal(err)
	}
	defer brain.HTTP().CloseIdleConnections()
	client := timelineClient{&service{brain: brain}}
	other := api.Scope{TenantID: "other", UserID: owner.UserID}
	if _, err := client.Head(ctx, other, session.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("cross-tenant timeline lookup returned %v", err)
	}
	q := rewind.Request{SessionID: session.ID, OperationID: newUUID(), Kind: rewind.Rewind, Mode: rewind.ConversationOnly}
	if _, err := client.BeginTimeline(ctx, owner, q); !errors.Is(err, rewind.ErrActiveRuns) {
		t.Fatalf("rewind with active run returned %v", err)
	}
}

func TestDistributedEdgeAndRuntime(t *testing.T) {
	const token = "test-runtime-identity-with-32-bytes"
	t.Setenv("LAMP_RUNTIME_TOKEN", token)
	brain := httptest.NewServer(testAPI(t, Roles{Harness: true}))
	defer brain.Close()
	cfg := Config{
		RuntimeURL: brain.URL, Storage: StorageConfig{Driver: "memory"}, CacheTTL: time.Hour,
		Principals: []Principal{{TenantID: "tenant-a", UserID: "alice", TokenEnv: "LAMP_TEST_ALICE_TOKEN"},
			{TenantID: "tenant-b", UserID: "alice", TokenEnv: "LAMP_TEST_BOB_TOKEN"}},
	}
	edge, err := newService(context.Background(), cfg, Roles{Gateway: true}, slog.Default(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edge.close()
	if edge.repo != nil || edge.db != nil || edge.kernel != nil {
		t.Fatal("edge initialized a session store or engine")
	}
	public := edge.handler(func() bool {
		return true
	})
	const user = "alice-secret"
	const other = "bob-secret"
	boot := requestAPI(t, public, "POST", "/v1/me/bootstrap", user, "", "", 200)
	var b struct {
		Primary sessionInfo `json:"primary_session"`
	}
	if err = json.Unmarshal(boot.Body.Bytes(), &b); err != nil || b.Primary.ID == "" {
		t.Fatal(boot.Body)
	}
	// A failure before turn.started must retain its public HTTP status, even
	// after the private Runtime stream has sent its response headers.
	denied := requestAPI(t, public, "POST", "/v1/sessions/"+b.Primary.ID+"/turns", other, `{"text":"different tenant"}`, "text/event-stream", http.StatusNotFound)
	if denied.Header().Get("Content-Type") != "application/json" || !strings.Contains(denied.Body.String(), `"code":"not_found"`) {
		t.Fatalf("unexpected admission failure: %s", denied.Body)
	}
	streamed := requestAPI(t, public, "POST", "/v1/me/dot/messages", user, `{"text":"from the edge"}`, "text/event-stream", 200)
	if !strings.Contains(streamed.Body.String(), "turn.completed") || !strings.Contains(streamed.Body.String(), "from the edge") {
		t.Fatal(streamed.Body)
	}
	task := requestAPI(t, public, "POST", "/v1/me/subsessions", user, `{"title":"trip"}`, "", 201)
	var sub sessionInfo
	if err = json.Unmarshal(task.Body.Bytes(), &sub); err != nil {
		t.Fatal(err)
	}
	path := "/v1/me/subsessions/" + sub.ID
	requestAPI(t, public, "POST", path+"/messages", other, `{"text":"different tenant"}`, "", 404)
	requestAPI(t, public, "PATCH", path, user, `{"title":"revised"}`, "", 200)
	requestAPI(t, public, "GET", "/v1/me/subsessions", user, "", "", 200)
	requestAPI(t, public, "DELETE", path, user, "", "", 204)
	requestAPI(t, public, "DELETE", "/v1/me/subsessions/"+b.Primary.ID, user, "", "", 403)

	owner := api.Scope{TenantID: "tenant-a", UserID: "alice"}
	r := remoteWindowStore{brain: edge.brain}
	window, err := r.Recall(context.Background(), owner, b.Primary.ID)
	if err != nil || len(window.Events) != 2 || window.Events[0].Text != "from the edge" {
		t.Fatalf("call seed %+v: %v", window, err)
	}
	if _, err = edge.brain.spawn(context.Background(), harness.Session{ID: b.Primary.ID, Owner: owner}, harness.SessionEvent{ID: "uncommitted", Seq: 1}, engine.SpawnRequest{Task: "worker"}); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("fabricated origin accepted: %v", err)
	}
	p, err := edge.brain.Get(context.Background(), owner, b.Primary.ID)
	if err != nil {
		t.Fatal(err)
	}
	child, err := edge.brain.spawn(context.Background(), p, window.Events[0], engine.SpawnRequest{Task: "work", Mode: harness.Queued})
	if err != nil || child.ParentSessionID != p.ID || child.SpawnedFromEventID != window.Events[0].ID {
		t.Fatalf("remote child %+v: %v", child, err)
	}
	resp, err := http.Post(brain.URL+brainPrefix+"Bootstrap", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 401 {
		t.Fatalf("internal API without identity returned %d", resp.StatusCode)
	}
	requestAPI(t, public, "POST", brainPrefix+"Bootstrap", user, "{}", "", 404)
}

func TestRuntimeStreamRequiresCompletion(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := r.Header["Cookie"]; ok {
			t.Error("cookie propagated")
		}
		_, _ = io.WriteString(w, `{"event":{"type":"turn.started","session_id":"s"}}`+"\n")
	}))
	defer upstream.Close()
	b, err := newBrainClient(upstream.URL, strings.Repeat("x", 32))
	if err != nil {
		t.Fatal(err)
	}
	events := 0
	err = b.turn(context.Background(), turnRPC{SessionID: "s"}, func(engine.RuntimeEvent) error {
		events++
		return nil
	})
	if events != 1 || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("events %d, error %v", events, err)
	}
}

func TestRuntimeStreamOpensWhileSessionWriterIsBusy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	repo := store.NewMemory()
	_, session, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	admission := store.NewMemoryAdmission()
	kernel, err := engine.NewProfileFixture(engine.Config{
		Store: repo, Admission: admission,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer kernel.Close()
	token := strings.Repeat("r", 32)
	runtime := &service{roles: Roles{Harness: true}, config: Config{internalOnly: true}, kernel: kernel, internalToken: token}
	server := httptest.NewServer(runtime.handler(func() bool { return true }))
	defer server.Close()
	client, err := newBrainClient(server.URL, token)
	if err != nil {
		t.Fatal(err)
	}
	defer client.HTTP().CloseIdleConnections()

	// Keep one writer active until the next request receives its headers.
	// No wall-clock delay is needed to force that ordering.
	var stream io.ReadCloser
	err = admission.WithSessionWrite(ctx, owner, session.ID, func(locked context.Context) error {
		var openErr error
		stream, openErr = client.post(locked, "RunTurn", turnRPC{owner, session.ID, turnInput{Text: "queued turn"}})
		return openErr
	})
	if err != nil {
		t.Fatalf("open queued turn: %v", err)
	}
	defer stream.Close()
	decoder := json.NewDecoder(stream)
	var events []string
	for {
		var frame turnFrame
		err = decoder.Decode(&frame)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil || frame.Event == nil {
			t.Fatalf("invalid turn frame: %+v, %v", frame, err)
		}
		events = append(events, frame.Event.Type)
	}
	if len(events) < 2 || events[0] != "turn.started" || events[len(events)-1] != "turn.completed" {
		t.Fatalf("queued turn events: %v", events)
	}
}

func TestEdgeForwardsEmptyAndInheritedGrants(t *testing.T) {
	received := make(chan engine.RunOverrides, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var turn turnRPC
		if err := json.NewDecoder(r.Body).Decode(&turn); err != nil || r.URL.Path != brainPrefix+"RunTurn" {
			t.Errorf("unexpected runtime request: %s, %v", r.URL.Path, err)
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		received <- turn.Input.Overrides
		_ = json.NewEncoder(w).Encode(turnFrame{Event: &engine.RuntimeEvent{Type: "turn.completed", SessionID: turn.SessionID}})
	}))
	defer server.Close()
	t.Setenv("LAMP_RUNTIME_TOKEN", strings.Repeat("r", 32))
	t.Setenv("LAMP_CALL_SIGNING_KEY", strings.Repeat("s", 32))
	t.Setenv("LAMP_TEST_USER", "user-token")
	edge, err := newService(context.Background(), Config{
		RuntimeURL: server.URL,
		Principals: []Principal{{TenantID: "tenant", UserID: "user", TokenEnv: "LAMP_TEST_USER"}},
	}, Roles{Gateway: true}, slog.Default(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edge.close()
	handler := edge.handler(func() bool { return true })
	for _, tc := range []struct {
		input                       string
		inheritTools, inheritSkills bool
		tier                        string
	}{
		{`{"text":"turn"}`, true, true, ""},
		{`{"text":"turn","overrides":{"tool_names":[]}}`, false, true, ""},
		{`{"text":"turn","overrides":{"skill_names":[],"model_tier":"frontier"}}`, true, false, "frontier"},
	} {
		requestAPI(t, handler, http.MethodPost, "/v1/sessions/00000000-0000-4000-8000-000000000001/turns", "user-token", tc.input, "", http.StatusOK)
		grants := <-received
		if (grants.ToolNames == nil) != tc.inheritTools || (grants.SkillNames == nil) != tc.inheritSkills {
			t.Fatalf("request %s forwarded tools %#v, skills %#v", tc.input, grants.ToolNames, grants.SkillNames)
		}
		if string(grants.ModelTier) != tc.tier {
			t.Fatalf("request %s forwarded tier %q", tc.input, grants.ModelTier)
		}
	}
}
