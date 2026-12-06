package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/gateway/interop"
)

func TestQuotaExhaustionAllowsOnlyReconnectAndExistingTaskControls(t *testing.T) {
	var calls []interop.Request
	s := New(serviceFunc(func(_ context.Context, c interop.Caller, q interop.Request) (interop.Reply, error) {
		calls = append(calls, q)
		return interop.Reply{Task: interop.Task{ID: q.TaskID, SessionID: "sid", Status: "CANCELED"}}, nil
	}))
	caller := principal()
	caller.QuotaExhausted = true
	session := ""
	request := func(body object, status int) *httptest.ResponseRecorder {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest("POST", "https://lamp.example/mcp", bytes.NewReader(raw))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Accept", "application/json, text/event-stream")
		if session != "" {
			r.Header.Set("Mcp-Session-Id", session)
			r.Header.Set("MCP-Protocol-Version", Version)
		}
		w := httptest.NewRecorder()
		s.Serve(w, r, caller)
		if w.Code != status {
			t.Fatalf("%v => %d, expected %d", body, w.Code, status)
		}
		return w
	}
	session = request(initRPC(), 200).Header().Get("Mcp-Session-Id")
	if session == "" {
		t.Fatal("missing handshake")
	}
	request(rpc(nil, "notifications/initialized", nil), 202)
	request(rpc(1, "ping", nil), 200)
	list := request(rpc(2, "tools/list", nil), 200)
	for _, forbidden := range []string{"ask_agent", "start_background_task", "APPROVE", "RESPOND", "modified_args", "freeform"} {
		if strings.Contains(list.Body.String(), forbidden) {
			t.Fatalf("advertised unavailable operation %q", forbidden)
		}
	}
	agentCall := func(id int, name string, args object) object {
		return rpc(id, "tools/call", object{"name": name, "arguments": args, "_meta": object{"progressToken": "no-stream"}})
	}
	decision := func(kind string) object {
		args := object{"task_id": "task", "call_id": "c", "interaction_id": "i", "decision": kind}
		if kind == "RESPOND" {
			args["freeform"] = "ok"
		}
		if kind == "MODIFY_AND_APPROVE" {
			args["modified_args"] = object{"updated": true}
		}
		return args
	}
	for _, body := range []object{
		agentCall(3, "ask_agent", object{"prompt": "blocked"}),
		agentCall(4, "start_background_task", object{"prompt": "blocked"}),
		agentCall(5, "respond_to_interaction", decision("RESPOND")),
		agentCall(6, "respond_to_interaction", decision("APPROVE")),
		agentCall(7, "respond_to_interaction", decision("MODIFY_AND_APPROVE")),
		rpc(8, "resources/list", nil), rpc(9, "resources/read", object{"uri": "lamp://artifacts/report"}),
		rpc(10, "prompts/list", nil), rpc(11, "prompts/get", object{"name": "report"}),
		rpc(12, "logging/setLevel", object{"level": "info"}),
	} {
		w := request(body, 429)
		if w.Header().Get("Content-Type") != "application/json" || !bytes.Contains(w.Body.Bytes(), []byte("quota exceeded")) {
			t.Fatalf("incorrect rejection: %s", w.Body.String())
		}
	}
	request(rpc(nil, "notifications/cancelled", object{"requestId": 3}), 429)
	if len(calls) > 0 {
		t.Fatal("quota-rejected operation reached backend")
	}
	for i, tc := range []struct {
		name, action string
		args         object
	}{
		{"poll_task_status", interop.Get, object{"task_id": "task"}},
		{"respond_to_interaction", interop.Respond, decision("REJECT")},
		{"cancel_task", interop.Cancel, object{"task_id": "task"}},
	} {
		if !strings.Contains(list.Body.String(), tc.name) {
			t.Fatal("control not advertised", tc.name)
		}
		request(agentCall(20+i, tc.name, tc.args), 200)
		if len(calls) != i+1 || calls[i].Action != tc.action || calls[i].TaskID != "task" || tc.action == interop.Respond && calls[i].Decision.Decision != "REJECT" {
			t.Fatal("unexpected backend call", calls)
		}
	}
	caller.ActorID = "someone-else"
	request(agentCall(25, "cancel_task", object{"task_id": "task"}), 404)
	caller = principal()
	if w := request(rpc(26, "tools/list", nil), http.StatusOK); !strings.Contains(w.Body.String(), "ask_agent") {
		t.Fatal("quota was pinned to the handshake")
	}
}
