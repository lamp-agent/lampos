package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/interop"
)

type backendFunc func(context.Context, interop.Caller, interop.Request) (interop.Reply, error)

func (f backendFunc) Execute(ctx context.Context, c interop.Caller, q interop.Request) (interop.Reply, error) {
	return f(ctx, c, q)
}

func testCaller() interop.Caller {
	return interop.Caller{Owner: api.Scope{TenantID: "tenant", UserID: "owner"}, AppID: "app", ActorID: "alice", ActorType: "HUMAN", AgentID: "agent", Protocol: "a2a",
		Name: "Reports", Description: "Generate reports", ServiceURL: "https://service.example/a2a/v1/agents/agent", Version: "12", Skills: []string{"reviews", "finance"}, PushEnabled: true}
}
func post(ctx context.Context, s *Server, body, cursor string) *httptest.ResponseRecorder {
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "https://service.example/a2a/v1/agents/agent", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json; charset=utf-8")
	if cursor != "" {
		r.Header.Set("Last-Event-ID", cursor)
	}
	w := httptest.NewRecorder()
	s.Serve(w, r, testCaller())
	return w
}

func rpc(method, params string) string {
	return `{"jsonrpc":"2.0","id":9007199254740993,"method":"` + method + `","params":` + params + `}`
}

type envelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Error   *rpcError       `json:"error"`
	Result  json.RawMessage `json:"result"`
}

func readResponse(t *testing.T, w *httptest.ResponseRecorder, code int) json.RawMessage {
	t.Helper()
	var e envelope
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/json" || json.Unmarshal(w.Body.Bytes(), &e) != nil || e.JSONRPC != "2.0" {
		t.Fatalf("bad response %s", w.Body)
	}
	if code != 0 {
		if e.Error == nil || e.Error.Code != code || e.Result != nil {
			t.Fatalf("expected RPC error %d, got %s", code, w.Body)
		}
	} else if e.Error != nil || string(e.ID) != "9007199254740993" || len(e.Result) == 0 {
		t.Fatalf("expected result and original numeric id, got %s", w.Body)
	}
	return e.Result
}
func TestAgentCardAndTaskProjection(t *testing.T) {
	c := testCaller()
	c.Skills = append(c.Skills, "reviews")
	c.PushEnabled = false
	s := New(nil)
	for _, path := range []string{"/.well-known/agent.json", "/a2a/v1/agents/agent/agent.json", "/interop/card"} {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("X-Forwarded-Host", "untrusted.example")
		w := httptest.NewRecorder()
		s.Serve(w, r, c)
		var card struct {
			Name, Description, URL, Version string
			Capabilities                    struct{ Streaming, PushNotifications, StateTransitionHistory bool }
			Authentication                  struct{ Schemes []string }
			Skills                          []struct{ ID, Name string }
		}
		if json.Unmarshal(w.Body.Bytes(), &card) != nil || card.URL != c.ServiceURL || card.Name != c.Name || card.Description != c.Description || card.Version != c.Version ||
			!card.Capabilities.Streaming || card.Capabilities.PushNotifications || !card.Capabilities.StateTransitionHistory || len(card.Skills) != 2 || card.Skills[0].ID != "reviews" || len(card.Authentication.Schemes) != 2 {
			t.Fatalf("invalid card %s", w.Body)
		}
	}
	for input, want := range map[string]string{"QUEUED": "submitted", "RUNNING": "working", "WAITING_TIMER": "working", "WAITING_REMOTE_JOB": "working", "WAITING_SUBAGENTS": "working", "WAITING_USER_INPUT": "input-required", "WAITING_APPROVAL": "input-required", "COMPLETED": "completed", "COMPLETED_SUPPRESSED": "completed", "FAILED": "failed", "POISON_PILL": "failed", "QUARANTINED_POISON_PILL": "failed", "CANCELED": "canceled"} {
		if state(input) != want || cycleDone(input) != (want != "working" && want != "submitted") {
			t.Error(input)
		}
	}
}

func TestCardExposesDeclaredSummariesWithStableIDs(t *testing.T) {
	c := testCaller()
	c.Skills = nil
	c.Policy.ExposedSkillsSummary = []string{"Create a report", "Review a report"}
	first := agentCard(c)["skills"].([]object)
	if len(first) != 2 || first[0]["id"] == first[1]["id"] || first[0]["name"] != "Create a report" || first[0]["description"] != first[0]["name"] {
		t.Fatal(first)
	}
	c.Skills = []string{"reviews", "reviews"}
	c.Policy.ExposedSkillsSummary = []string{"reviews", "Review a report", "Create a report", "Create a report"}
	second := agentCard(c)["skills"].([]object)
	if len(second) != 3 || second[0]["id"] != "reviews" || second[1]["id"] != first[1]["id"] || second[2]["id"] != first[0]["id"] {
		t.Fatal(second)
	}
}

const (
	prompt   = `{"id":"peer-task","message":{"role":"user","parts":[{"type":"text","text":"Draft a report"}]}}`
	question = `{"kind":"ask_user","interaction_id":"challenge","call_id":"call","question":"Which color?","allow_freeform":true,"options":[{"id":"blue","label":"Blue"}],"private_checkpoint":"do-not-send"}`
	answer   = `{"id":"peer-task","message":{"role":"user","parts":[{"type":"data","data":{"interaction_id":"challenge","call_id":"call","decision":"RESPOND","freeform":"blue"}}]}}`
)

func sampleTask(st string) interop.Task {
	return interop.Task{ID: "peer-task", SessionID: "session", RunID: "private-run", Status: st}
}
func completedTask() interop.Task {
	final := sampleTask("COMPLETED")
	final.Text = "done"
	final.History = []interop.Message{{Role: "system", Text: "do-not-send"}, {Role: "user", Text: "question"}, {Role: "assistant", Text: "done"}}
	final.Resources = []interop.Resource{
		{URI: "lamp://sessions/session/canvases/page", MIME: "text/markdown", Name: "page"},
		{URI: "lamp://artifacts/report", MIME: "application/pdf", Name: "report", Data: []byte("do-not-send")},
		{URI: "lamp://artifacts/report", MIME: "application/pdf", Name: "duplicate"},
		{URI: "lamp://sessions/other/canvases/page", MIME: "text/plain"},
		{URI: "lamp://artifacts/other", SessionID: "other"},
		{URI: "https://private.example/signed?token=do-not-send"},
	}
	return final
}

func TestSynchronousSendWaitsAndProjectsBoundedHistory(t *testing.T) {
	calls := 0
	s := New(backendFunc(func(ctx context.Context, c interop.Caller, q interop.Request) (interop.Reply, error) {
		if c.Key() != testCaller().Key() || q.TaskID != "peer-task" {
			t.Fatal("caller scope or task id changed")
		}
		calls++
		switch q.Action {
		case interop.Submit:
			if q.Text != "Draft a report" || q.SessionID != "" {
				t.Fatal(q)
			}
			return interop.Reply{Task: sampleTask("QUEUED")}, nil
		case interop.Get:
			return interop.Reply{Task: completedTask()}, nil
		case interop.Cancel:
			return interop.Reply{Task: sampleTask("CANCELED")}, nil
		default:
			t.Fatal(q)
			return interop.Reply{}, nil
		}
	}))
	w := post(t.Context(), s, rpc("tasks/send", prompt), "")
	var task task
	if json.Unmarshal(readResponse(t, w, 0), &task) != nil || task.Status.State != "completed" || task.SessionID != "session" || task.ID != "peer-task" || len(task.History) != 2 || task.History[1].Role != "agent" || len(task.Artifacts) != 3 || calls != 2 {
		t.Fatal(w.Body)
	}
	for _, secret := range []string{"do-not-send", "private-run", "private.example", "duplicate", "other", "ZG8tbm90LXNlbmQ="} {
		if strings.Contains(w.Body.String(), secret) {
			t.Error("non-public field in projection")
		}
	}
	for _, input := range []struct {
		params string
		count  int
	}{{`{"id":"peer-task","historyLength":1}`, 1}, {`{"id":"peer-task","historyLength":0}`, 0}} {
		task.History = nil
		w = post(t.Context(), s, rpc("tasks/get", input.params), "")
		if json.Unmarshal(readResponse(t, w, 0), &task) != nil || len(task.History) != input.count {
			t.Fatal(w.Body)
		}
	}
	w = post(t.Context(), s, rpc("tasks/cancel", `{"id":"peer-task"}`), "")
	if !strings.Contains(string(readResponse(t, w, 0)), `"state":"canceled"`) {
		t.Fatal(w.Body)
	}
}

func TestA2AExplicitChallengeBinding(t *testing.T) {
	challenge := sampleTask("WAITING_APPROVAL")
	challenge.Interaction = json.RawMessage(`{"kind":"hitl_required","interaction_id":"challenge","call_id":"call","tool_name":"publish","allowed_decisions":["APPROVE","REJECT"],"risk_reason":"external_mutation","security_warning":"Review this action"}`)
	replies := 0
	s := New(backendFunc(func(ctx context.Context, c interop.Caller, q interop.Request) (interop.Reply, error) {
		switch q.Action {
		case interop.Get:
			return interop.Reply{Task: challenge}, nil
		case interop.Submit:
			return interop.Reply{}, api.ErrConflict
		case interop.Respond:
			replies++
			if q.Decision.InteractionID != "challenge" || q.Decision.CallID != "call" || q.Decision.Decision != "APPROVE" {
				t.Fatal(q)
			}
			return interop.Reply{Task: completedTask()}, nil
		default:
			t.Fatal(q)
			return interop.Reply{}, nil
		}
	}))
	challengeResult := readResponse(t, post(t.Context(), s, rpc("tasks/get", `{"id":"peer-task"}`), ""), 0)
	if !strings.Contains(string(challengeResult), `"state":"input-required"`) || !strings.Contains(string(challengeResult), `"security_warning"`) {
		t.Fatal(string(challengeResult))
	}
	approve := strings.ReplaceAll(answer, `"decision":"RESPOND","freeform":"blue"`, `"decision":"APPROVE"`)
	for _, msg := range []string{answer, prompt, strings.Replace(approve, `"challenge"`, `"stale"`, 1), strings.Replace(approve, `"call"`, `"old"`, 1)} {
		readResponse(t, post(t.Context(), s, rpc("tasks/send", msg), ""), -32009)
	}
	readResponse(t, post(t.Context(), s, rpc("tasks/send", approve), ""), 0)
	if replies != 1 {
		t.Fatal("stale or implicit decisions dispatched")
	}
}

func TestA2APushRegistrationAndRedaction(t *testing.T) {
	key := strings.Repeat("s", 32)
	var saved *interop.PushConfig
	calls := 0
	s := New(backendFunc(func(ctx context.Context, c interop.Caller, q interop.Request) (interop.Reply, error) {
		calls++
		switch q.Action {
		case interop.PushSet:
			if q.Push != nil && (q.Push.Token != key || q.Push.URL != "https://hooks.example/test") {
				t.Fatal("unexpected callback")
			}
			saved = q.Push
		case interop.PushGet:
		default:
			t.Fatal(q.Action)
		}
		return interop.Reply{Push: saved}, nil
	}))
	for i, request := range []string{
		rpc("tasks/pushNotification/set", `{"id":"peer-task","pushNotificationConfig":{"url":"https://hooks.example/test","token":"`+key+`"}}`),
		rpc("tasks/pushNotification/get", `{"id":"peer-task"}`),
		rpc("tasks/pushNotification/set", `{"id":"peer-task","pushNotificationConfig":null}`),
		rpc("tasks/pushNotification/get", `{"id":"peer-task"}`),
	} {
		raw := string(readResponse(t, post(t.Context(), s, request, ""), 0))
		if strings.Contains(raw, key) || strings.Contains(raw, "token") || strings.Contains(raw, "https://hooks.example/test") != (i < 2) {
			t.Fatal("unexpected callback projection")
		}
	}
	readResponse(t, post(t.Context(), s, rpc("tasks/pushNotification/set", `{"id":"peer-task"}`), ""), -32602)
	if calls != 4 {
		t.Fatal("implicit callback deletion")
	}
}

func TestA2AInvalidRequestsAndSafeErrors(t *testing.T) {
	s := New(backendFunc(func(context.Context, interop.Caller, interop.Request) (interop.Reply, error) {
		t.Fatal("invalid request reached service")
		return interop.Reply{}, nil
	}))
	for _, tc := range []struct {
		body, cursor string
		code         int
	}{
		{"{", "", -32700},
		{`{"jsonrpc":"2.0","id":0,"method":"tasks/get","params":{"id":"a","\u0069d":"b"}}`, "", -32600},
		{`{"jsonrpc":"2.0","id":null,"method":"tasks/get"}`, "", -32600},
		{rpc("unknown", `{}`), "", -32601},
		{rpc("tasks/get", `{"id":"t","historyLength":-1}`), "", -32602},
		{rpc("tasks/resubscribe", `{"id":"t","after_seq":3}`), "5", -32602},
		{rpc("tasks/resubscribe", `{"id":"t"}`), "-1", -32602},
		{rpc("tasks/send", strings.Replace(prompt, "user", "agent", 1)), "", -32602},
		{rpc("tasks/send", strings.Replace(answer, `"call_id":"call",`, "", 1)), "", -32602},
		{rpc("tasks/send", strings.Replace(answer, `"decision":"RESPOND"`, `"decision":"RESPOND","Decision":"APPROVE"`, 1)), "", -32600},
		{rpc("tasks/send", `{"id":"t","message":{"role":"user","parts":[{"type":"file","file":{"uri":"https://invalid.example"}}]}}`), "", -32005},
	} {
		readResponse(t, post(t.Context(), s, tc.body, tc.cursor), tc.code)
	}
	for input, want := range map[error]int{fs.ErrNotExist: -32001, api.ErrForbidden: -32008, api.ErrQuotaExceeded: -32010, api.ErrConflict: -32002, errors.New("internal-diagnostic"): -32603} {
		backend := New(backendFunc(func(context.Context, interop.Caller, interop.Request) (interop.Reply, error) {
			return interop.Reply{}, input
		}))
		w := post(t.Context(), backend, rpc("tasks/cancel", `{"id":"t"}`), "")
		readResponse(t, w, want)
		if strings.Contains(w.Body.String(), "internal-diagnostic") {
			t.Fatal("backend error leaked")
		}
	}
}

func TestSynchronousCancellationLeavesDurableRunAlone(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	calls := 0
	s := New(backendFunc(func(ctx context.Context, c interop.Caller, q interop.Request) (interop.Reply, error) {
		calls++
		if q.Action != interop.Submit {
			t.Fatal(q)
		}
		return interop.Reply{Task: sampleTask("RUNNING")}, nil
	}))
	post(ctx, s, rpc("tasks/send", prompt), "")
	if ctx.Err() == nil || calls != 1 {
		t.Fatal("poll outlived request")
	}
}
