package gateway

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestWorkbenchRunAndArchivedHistory(t *testing.T) {
	t.Setenv("LAMP_RUNTIME_TOKEN", strings.Repeat("r", 32))
	runtime := httptest.NewServer(testAPI(t, Roles{Harness: true}))
	defer runtime.Close()
	edge, err := newService(context.Background(), Config{
		RuntimeURL: runtime.URL, Storage: StorageConfig{Driver: "memory"},
		Principals: []Principal{{"tenant-a", "alice", "LAMP_TEST_ALICE_TOKEN"}, {"tenant-b", "alice", "LAMP_TEST_BOB_TOKEN"}},
	}, Roles{Gateway: true}, slog.Default(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edge.close()
	h := edge.handler(func() bool { return true })
	const token = "alice-secret"
	requestAPI(t, h, "POST", "/v1/dot/messages", "", `{"text":"hello"}`, "", 401)
	root := requestAPI(t, h, "POST", "/v1/dot/messages", token, `{"text":"primary note"}`, "", 202)
	var primary struct {
		SessionID string `json:"session_id"`
	}
	if json.Unmarshal(root.Body.Bytes(), &primary) != nil || primary.SessionID == "" {
		t.Fatal(root.Body)
	}
	requestAPI(t, h, "DELETE", "/v1/sessions/"+primary.SessionID, token, "", "", 403)
	requestAPI(t, h, "POST", "/v1/subsessions/"+primary.SessionID+"/messages", token, `{"text":"wrong kind"}`, "", 403)
	var task sessionInfo
	created := requestAPI(t, h, "POST", "/v1/subsessions", token, `{"title":"Travel"}`, "", 201)
	if err := json.Unmarshal(created.Body.Bytes(), &task); err != nil {
		t.Fatal(err)
	}
	taskPath := "/v1/subsessions/" + task.ID + "/messages"
	const body = `{"text":"check dates","idempotency_key":"first","overrides":{"code_mode":false,"tool_names":[],"skill_names":[]}}`
	submitted := requestAPI(t, h, "POST", taskPath, token, body, "", 202)
	var grant struct {
		ID      string `json:"run_id"`
		Session string `json:"session_id"`
		Stream  string `json:"stream_url"`
	}
	if err := json.Unmarshal(submitted.Body.Bytes(), &grant); err != nil || grant.ID == "" || grant.Session != task.ID || grant.Stream != "/v1/sessions/"+task.ID+"/stream" {
		t.Fatal(submitted.Body)
	}
	retry := requestAPI(t, h, "POST", taskPath, token, body, "", 202)
	if retry.Body.String() != submitted.Body.String() {
		t.Fatalf("idempotent submission changed: %s", retry.Body)
	}
	requestAPI(t, h, "POST", taskPath, token, strings.Replace(body, "check dates", "different", 1), "", 409)
	requestAPI(t, h, "GET", "/v1/runs/"+grant.ID, "bob-secret", "", "", 404)
	requestAPI(t, h, "POST", "/v1/runs/"+grant.ID+"/cancel", "bob-secret", "", "", 404)
	until := time.Now().Add(6 * time.Second)
	for {
		result := requestAPI(t, h, "GET", "/v1/runs/"+grant.ID, token, "", "", 200)
		var run store.Run
		if err := json.Unmarshal(result.Body.Bytes(), &run); err != nil {
			t.Fatal(err)
		}
		if run.Status == store.RunCompleted && run.CheckpointStep > 0 {
			break
		}
		if time.Now().After(until) || run.Status == store.RunFailed {
			t.Fatalf("run did not complete: %s", result.Body)
		}
		time.Sleep(10 * time.Millisecond)
	}
	requestAPI(t, h, "DELETE", "/v1/sessions/"+task.ID, token, "", "", 204)
	tasks := requestAPI(t, h, "GET", "/v1/subsessions", token, "", "", 200)
	var rows []workbenchSession
	if err := json.Unmarshal(tasks.Body.Bytes(), &rows); err != nil || len(rows) != 1 || rows[0].Status != "ARCHIVED" || rows[0].LatestRun == nil || rows[0].LatestRun.ID != grant.ID {
		t.Fatalf("archived window: %s", tasks.Body)
	}
	hist := requestAPI(t, h, "GET", "/v1/sessions/"+task.ID+"/events?limit=1&after_seq=1", token, "", "", 200)
	var events []eventInfo
	head, err := strconv.ParseUint(hist.Header().Get("X-Stream-Cursor"), 10, 64)
	if err != nil || hist.Header().Get("X-Lineage-Revision") != "0" || head < 2 || json.Unmarshal(hist.Body.Bytes(), &events) != nil || len(events) != 1 || events[0].Seq != 2 || events[0].Text != "check dates" {
		t.Fatalf("archived events: %s, stream cursor %d", hist.Body, head)
	}
	requestAPI(t, h, "GET", "/v1/sessions/"+task.ID+"/events", "bob-secret", "", "", 404)
	requestAPI(t, h, "GET", grant.Stream, "bob-secret", "", "text/event-stream", 404)
	requestAPI(t, h, "GET", grant.Stream+"?after_seq=-1", token, "", "text/event-stream", 400)
}

func TestWorkbenchResumesSSEOnAnotherGatewayAndRuntime(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	o := api.Scope{TenantID: "tenant", UserID: "person"}
	mem := store.NewMemory()
	_, session, err := mem.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	run, err := mem.CreateRun(ctx, store.Run{Owner: o, SessionID: session.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := mem.ClaimRun(ctx, "worker", time.Minute)
	if err != nil || claim == nil {
		t.Fatal("claim", err)
	}
	appendDelta := func(txt string) {
		data, _ := json.Marshal(map[string]string{"text": txt})
		if err := mem.AppendRunEvent(ctx, *claim, store.RunEvent{Type: "text.delta", Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	appendDelta("three")
	openPair := func() (*httptest.Server, func()) {
		token := strings.Repeat("r", 32)
		runtime := &service{roles: Roles{Harness: true}, config: Config{internalOnly: true}, repo: mem, runs: mem, workbenchHistory: mem, internalToken: token}
		back := httptest.NewServer(runtime.handler(func() bool { return true }))
		brain, err := newBrainClient(back.URL, token)
		if err != nil {
			t.Fatal(err)
		}
		credentials := &access{keys: []credentials{{owner: o, digest: sha256.Sum256([]byte("user"))}}}
		edge := &service{roles: Roles{Gateway: true}, access: credentials, brain: brain}
		front := httptest.NewServer(edge.handler(func() bool { return true }))
		return front, func() { front.Close(); edge.close(); back.Close() }
	}
	open := func(srv *httptest.Server, lastID string) (io.ReadCloser, *bufio.Scanner) {
		req, err := http.NewRequestWithContext(ctx, "GET", srv.URL+"/v1/sessions/"+session.ID+"/stream?after_seq=0", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer user")
		if lastID != "" {
			req.Header.Set("Last-Event-ID", lastID)
		}
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != 200 || res.Header.Get("Content-Type") != "text/event-stream" {
			res.Body.Close()
			t.Fatalf("stream HTTP %d", res.StatusCode)
		}
		return res.Body, bufio.NewScanner(res.Body)
	}
	read := func(s *bufio.Scanner, want int, wantType string) {
		t.Helper()
		var id, name string
		for s.Scan() {
			line := s.Text()
			if value, ok := strings.CutPrefix(line, "id: "); ok {
				id = value
			}
			if value, ok := strings.CutPrefix(line, "event: "); ok {
				name = value
			}
			if value, ok := strings.CutPrefix(line, "data: "); ok {
				var entry workbenchStreamEvent
				if err := json.Unmarshal([]byte(value), &entry); err != nil || id != strconv.Itoa(want) || entry.Seq != uint64(want) || name != wantType || entry.Type != name || entry.SessionID != session.ID || entry.RunID != run.ID {
					t.Fatalf("bad event %d: %s %s %s", want, id, name, value)
				}
				return
			}
		}
		t.Fatalf("SSE ended at %d: %v", want, s.Err())
	}
	first, stopFirst := openPair()
	func() {
		defer stopFirst()
		body, scanner := open(first, "")
		defer body.Close()
		read(scanner, 1, "run.status")
		read(scanner, 2, "run.status")
		read(scanner, 3, "text.delta")
	}()
	appendDelta("four")
	second, stopSecond := openPair()
	defer stopSecond()
	body, scanner := open(second, "3")
	defer body.Close()
	read(scanner, 4, "text.delta")
	appendDelta("five") // Produced after replay reaches its high-water mark.
	read(scanner, 5, "text.delta")
	rec := requestAPI(t, second.Config.Handler, "POST", "/v1/runs/"+run.ID+"/cancel", "user", "", "", 200)
	var canceled store.Run
	if err := json.Unmarshal(rec.Body.Bytes(), &canceled); err != nil || canceled.Status != store.RunCanceled {
		t.Fatal(rec.Body)
	}
	read(scanner, 6, "run.status")
}

func TestNeutralWorkspaceCheckpointOmitsPrivateMetadata(t *testing.T) {
	row := store.RunEvent{Type: "agent.workspace.checkpoint", Data: json.RawMessage(`{"checkpoint_id":"id","seq_no":8,"step_no":2,"target_kind":"CLIENT_EDGE","files_changed_count":1,"lines_added":3,"lines_deleted":0,"added_paths":["private.txt"],"manifest_digest":"private","target_id":"private"}`)}
	kind, raw := neutralEvent(row)
	var fields map[string]json.RawMessage
	if kind != row.Type || json.Unmarshal(raw, &fields) != nil || len(fields) != 7 || string(fields["seq_no"]) != "8" || strings.Contains(string(raw), "private") {
		t.Fatal("unexpected public workspace checkpoint", kind, string(raw))
	}
}

func TestForkCannotEscalateDesktopThroughWorkerProfile(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "desktop", UserID: "owner"}
	m := store.NewMemory()
	d, primary, err := m.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	manual, err := harness.Manual(d, newUUID(), harness.Task)
	if err != nil {
		t.Fatal(err)
	}
	if err = m.CreateTask(ctx, manual); err != nil {
		t.Fatal(err)
	}
	allow, deny := true, false
	svc := service{repo: m, agents: m.AgentRegistry(), config: Config{Profiles: ProfileConfig{Primary: ProfileSettings{Computer: &deny}, Worker: ProfileSettings{Computer: &allow}}}}
	for _, source := range []harness.Session{primary, manual} {
		fork, err := m.ForkSession(ctx, owner, source.ID, newUUID(), 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{source.ID, fork.ID} {
			_, err = svc.computerControlSession(ctx, controlRequest{Owner: owner, ID: id, ControlScope: "computer:personal:desktop"})
			if source.Kind == harness.Primary && !errors.Is(err, api.ErrUnauthorizedForAgent) || source.Kind == harness.Task && err != nil {
				t.Fatal(source.Kind, err)
			}
		}
	}
}
