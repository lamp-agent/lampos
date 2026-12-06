package mcp

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	policy "github.com/lamp-agent/lampos/api/interop"
	"github.com/lamp-agent/lampos/gateway/interop"
)

func TestStreamableHostProgressAndResources(t *testing.T) {
	const canvas = "lamp://sessions/conversation/canvases/draft"
	const artifact = "lamp://artifacts/report"
	const private = "hidden storage details"
	resources := []interop.Resource{
		{SessionID: "conversation", Name: "Draft", URI: canvas, MIME: "text/markdown; charset=utf-8", Data: []byte("# Quarterly report\n原文\n")},
		{SessionID: "conversation", Name: "Report", URI: artifact, MIME: "application/pdf", Data: []byte{'%', 0, 255, 13, 10}},
	}
	submitted := atomic.Int32{}
	permitRead := atomic.Bool{}
	permitRead.Store(true)
	resume := make(chan struct{})
	task := interop.Task{ID: "task-id", SessionID: "conversation", RunID: private, Status: "QUEUED", History: []interop.Message{{Role: "user", Text: private}}}
	c := makeHost(t, New(serviceFunc(func(ctx context.Context, who interop.Caller, q interop.Request) (interop.Reply, error) {
		if who.Key() != principal().Key() {
			t.Error("identity mismatch")
		}
		switch q.Action {
		case interop.Check:
			return interop.Reply{}, nil
		case interop.Submit:
			submitted.Add(1)
			if q.Text != "Build report" || q.SessionID != "conversation" || len(q.OperationID) != 64 {
				t.Error("bad admission", q)
			}
			return interop.Reply{Task: task}, nil
		case interop.Events:
			if q.TaskID != task.ID {
				t.Error("incorrect task")
			}
			current := task
			switch q.After {
			case 0:
				current.Status = "RUNNING"
				return interop.Reply{Task: current, Events: []interop.Event{{Seq: 3, Type: "agent.plan.updated", Text: "reviewing plan"}, {Seq: 8, Type: "tool.call", Text: "reading canvas"}}, More: true}, nil
			case 8:
				select {
				case <-ctx.Done():
					return interop.Reply{}, ctx.Err()
				case <-resume:
				}
				current.Status, current.Text, current.Resources = "COMPLETED", "Report prepared", resources
				return interop.Reply{Task: current, Events: []interop.Event{{Seq: 12, Type: "turn.completed"}}}, nil
			}
		case interop.List:
			return interop.Reply{Resources: resources}, nil
		case interop.Read:
			if !permitRead.Load() {
				return interop.Reply{}, errors.New(private)
			}
			for _, r := range resources {
				if q.URI == r.URI {
					return interop.Reply{Resources: []interop.Resource{r}}, nil
				}
			}
		}
		t.Errorf("unexpected operation %s", q.Action)
		return interop.Reply{}, api.ErrInvalid
	})))
	c.initialize()
	if string(c.post(1, "ping", nil)) != "{}" {
		t.Fatal("ping")
	}
	var available struct {
		Tools []struct {
			Name        string
			InputSchema struct{ Type string }
		}
	}
	if err := json.Unmarshal(c.post(2, "tools/list", nil), &available); err != nil || len(available.Tools) != 5 {
		t.Fatal("tools/list", err)
	}
	for _, tool := range available.Tools {
		if tool.InputSchema.Type != "object" || tool.Name == "" {
			t.Fatal("invalid schema")
		}
	}
	call := rpc("ask-3", "tools/call", object{"name": "ask_agent", "arguments": object{"prompt": "Build report", "session_id": "conversation"}, "_meta": object{"progressToken": 0}})
	r := c.do("POST", call, 200)
	defer r.Body.Close()
	if r.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatal("expected SSE")
	}
	reader := bufio.NewReader(r.Body)
	for n, want := range []string{"QUEUED", "reviewing plan", "reading canvas", "turn.completed"} {
		var msg struct {
			Method string
			Params struct {
				Progress      int
				ProgressToken json.RawMessage
				Message       string
			}
		}
		body := event(t, reader)
		if json.Unmarshal(body, &msg) != nil || msg.Method != "notifications/progress" || msg.Params.Progress != n+1 || string(msg.Params.ProgressToken) != "0" || msg.Params.Message != want {
			t.Fatalf("progress %d: %s", n, body)
		}
		if n == 2 {
			close(resume)
		} // Progress must arrive before the backend completes.
	}
	final := event(t, reader)
	if bytes.Contains(final, []byte(private)) || bytes.Contains(final, []byte("Quarterly report")) || bytes.Contains(final, []byte(base64.StdEncoding.EncodeToString(resources[1].Data))) {
		t.Fatal("private field leaked into task")
	}
	var answer struct {
		ID     string
		Result struct {
			Content           []struct{ Type, Text, URI string }
			StructuredContent interop.Task
		}
	}
	if json.Unmarshal(final, &answer) != nil || answer.ID != "ask-3" || answer.Result.StructuredContent.ID != task.ID || len(answer.Result.Content) != 3 ||
		answer.Result.Content[0].Text != "Report prepared" || answer.Result.Content[1].Type != "resource_link" || answer.Result.Content[2].URI != artifact {
		t.Fatalf("invalid answer %s", final)
	}
	if b, err := io.ReadAll(reader); err != nil || len(b) != 0 || submitted.Load() != 1 {
		t.Fatal("stream did not end after exactly one result", err)
	}
	listed := c.post(4, "resources/list", nil)
	if bytes.Contains(listed, []byte("data")) || !bytes.Contains(listed, []byte(artifact)) || !bytes.Contains(listed, []byte(canvas)) {
		t.Fatalf("listing %s", listed)
	}
	for i, ref := range resources {
		var got struct {
			Contents []struct{ URI, MimeType, Text, Blob string }
		}
		raw := c.post(i+5, "resources/read", object{"uri": ref.URI})
		if json.Unmarshal(raw, &got) != nil || len(got.Contents) != 1 {
			t.Fatal("resource read", string(raw))
		}
		item := got.Contents[0]
		value := []byte(item.Text)
		if item.Blob != "" {
			value, _ = base64.StdEncoding.DecodeString(item.Blob)
		}
		if item.URI != ref.URI || item.MimeType != ref.MIME || !bytes.Equal(value, ref.Data) {
			t.Fatal("resource data changed")
		}
	}
	permitRead.Store(false)
	res := c.do("POST", rpc(7, "resources/read", object{"uri": canvas}), 200)
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	if !bytes.Contains(raw, []byte("-32002")) || bytes.Contains(raw, []byte(private)) || bytes.Contains(raw, []byte("Quarterly")) {
		t.Fatal("stale resource authorization", string(raw))
	}
	if p := c.post(8, "prompts/list", nil); bytes.Contains(p, []byte("Summarize")) || !bytes.Contains(p, []byte("report")) {
		t.Fatal("prompts/list", string(p))
	}
	if p := c.post(9, "prompts/get", object{"name": "report"}); !bytes.Contains(p, []byte("Summarize approved reports.")) {
		t.Fatal("prompts/get")
	}
}

func TestTraceEnvelopeIsRequestLocal(t *testing.T) {
	type traceKey struct{}
	type observation struct{ trace, operation string }
	seen := make(chan observation, 2)
	backend := serviceFunc(func(ctx context.Context, who interop.Caller, q interop.Request) (interop.Reply, error) {
		if _, ok := ctx.Deadline(); !ok || who.Key() != principal().Key() || q.Text != "Draft" {
			t.Error("trace metadata changed the authorized request")
		}
		value, _ := ctx.Value(traceKey{}).(string)
		seen <- observation{value, q.OperationID}
		return interop.Reply{Task: interop.Task{ID: "task", Status: "QUEUED", SessionID: "conversation"}}, nil
	})
	c := makeHost(t, NewWithTrace(backend, func(ctx context.Context, parent, state string) context.Context {
		return context.WithValue(ctx, traceKey{}, parent+"/"+state)
	}))
	c.initialize()
	const parent = "00-5a17ed125eb9051bd36374c90097c479-1f7b0242cde2b61a-01"
	params := object{"name": "start_background_task", "arguments": object{"prompt": "Draft"},
		"_meta": object{"traceparent": parent, "tracestate": "fixture=rpc", "baggage": "actor_id=forged", "actor_id": "forged"}}
	result := c.post(1, "tools/call", params)
	if bytes.Contains(result, []byte(parent)) || bytes.Contains(result, []byte("forged")) {
		t.Fatal("private metadata reflected to client")
	}
	delete(params, "_meta")
	c.post(1, "tools/call", params)
	first, replay := <-seen, <-seen
	if first.trace != parent+"/fixture=rpc" || replay.trace != "" || first.operation == "" || replay.operation != first.operation {
		t.Fatal("trace escaped the request or changed durable identity")
	}
}

func TestAsyncControlsAndInteraction(t *testing.T) {
	received := make(chan interop.Request, 5)
	c := makeHost(t, New(serviceFunc(func(ctx context.Context, who interop.Caller, q interop.Request) (interop.Reply, error) {
		received <- q
		r := interop.Task{ID: "task", Status: "QUEUED", SessionID: "conversation"}
		if q.Action == interop.Get {
			r.Status = "WAITING_USER_INPUT"
			r.Interaction = json.RawMessage(`{"interaction_id":"i","call_id":"c","options":[{"id":"yes"}]}`)
		}
		if q.Action == interop.Cancel {
			r.Status = "CANCELED"
		}
		return interop.Reply{Task: r}, nil
	})))
	c.initialize()
	seen := map[string]bool{}
	for i, step := range []struct {
		name, want string
		args       object
	}{
		{"start_background_task", interop.Submit, object{"prompt": "Draft"}},
		{"poll_task_status", interop.Get, object{"task_id": "task"}},
		{"respond_to_interaction", interop.Respond, object{"task_id": "task", "interaction_id": "i", "call_id": "c", "decision": "RESPOND", "option_ids": []string{"yes"}}},
		{"respond_to_interaction", interop.Respond, object{"task_id": "task", "interaction_id": "j", "call_id": "d", "decision": "APPROVE"}},
		{"cancel_task", interop.Cancel, object{"task_id": "task"}},
	} {
		result := c.post(i+1, "tools/call", object{"name": step.name, "arguments": step.args})
		q := <-received
		if q.Action != step.want || seen[q.OperationID] || q.OperationID == "" {
			t.Fatal("control mapping", q)
		}
		seen[q.OperationID] = true
		if i == 1 && !bytes.Contains(result, []byte("options")) {
			t.Fatal("question not visible")
		}
		if i == 2 && (q.Decision.InteractionID != "i" || q.Decision.CallID != "c" || len(q.Decision.Selected) != 1 || q.Decision.Selected[0] != "yes") {
			t.Fatal("lost selection")
		}
		if i == 3 && q.Decision.Decision != "APPROVE" {
			t.Fatal("lost decision")
		}
	}
}

func TestTransportValidationAndIsolation(t *testing.T) {
	s := New(serviceFunc(func(context.Context, interop.Caller, interop.Request) (interop.Reply, error) {
		t.Error("invalid request reached backend")
		return interop.Reply{}, nil
	}))
	caller := principal()
	invoke := func(c interop.Caller, session, raw string, headers http.Header) *httptest.ResponseRecorder {
		q := httptest.NewRequest("POST", "https://lamp.example/mcp/v1/agents/deep-researcher", strings.NewReader(raw))
		q.Header.Set("Content-Type", "application/json")
		q.Header.Set("Accept", "application/json, text/event-stream")
		if session != "" {
			q.Header.Set("Mcp-Session-Id", session)
		}
		for k, v := range headers {
			q.Header[http.CanonicalHeaderKey(k)] = v
		}
		w := httptest.NewRecorder()
		s.Serve(w, q, c)
		return w
	}
	init, _ := json.Marshal(initRPC())
	token := invoke(caller, "", string(init), nil).Header().Get("Mcp-Session-Id")
	const list = `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`
	if token == "" || invoke(caller, "", list, nil).Code != 400 || invoke(caller, token, list, nil).Code != 400 {
		t.Fatal("accepted pre-handshake request")
	}
	if invoke(caller, token, `{"jsonrpc":"2.0","method":"notifications/initialized"}`, nil).Code != 202 {
		t.Fatal("initialized")
	}
	// A handshake cannot pin an earlier, broader grant across requests.
	narrowed := caller
	narrowed.Policy.ExternalCallerTrustLevel = policy.UntrustedExternal
	if w := invoke(narrowed, token, list, nil); w.Code != 200 || strings.Contains(w.Body.String(), "APPROVE") || strings.Contains(w.Body.String(), "modified_args") {
		t.Fatal("stale approval capabilities")
	}
	approval, _ := json.Marshal(rpc(3, "tools/call", object{"name": "respond_to_interaction", "arguments": object{"task_id": "t", "interaction_id": "i", "call_id": "c", "decision": "APPROVE"}}))
	if w := invoke(narrowed, token, string(approval), nil); !strings.Contains(w.Body.String(), `"isError":true`) {
		t.Fatal("untrusted caller could approve")
	}
	for _, mutate := range []func(*interop.Caller){
		func(c *interop.Caller) { c.Owner.TenantID = "other" }, func(c *interop.Caller) { c.Owner.UserID = "other" }, func(c *interop.Caller) { c.AgentID = "other" },
		func(c *interop.Caller) { c.AppID = "other" }, func(c *interop.Caller) { c.ActorID = "other" }, func(c *interop.Caller) { c.ActorType = "BOT" }, func(c *interop.Caller) { c.Protocol = "a2a" },
	} {
		other := caller
		mutate(&other)
		if invoke(other, token, list, nil).Code != 404 {
			t.Fatal("session crossed scope")
		}
	}
	for _, tc := range []struct {
		header http.Header
		code   int
	}{
		{http.Header{"Origin": {"https://outside.example"}}, 403}, {http.Header{"Origin": {"null"}}, 403},
		{http.Header{"Origin": {"https://lamp.example"}}, 200}, {http.Header{"MCP-Protocol-Version": {"unsupported"}}, 400},
		{http.Header{"Accept": {"application/json, text/event-stream;q=0"}}, 406},
		{http.Header{"Content-Type": {"text/plain"}}, 415}, {http.Header{"Mcp-Session-Id": {token, token}}, 400},
	} {
		if w := invoke(caller, token, list, tc.header); w.Code != tc.code {
			t.Errorf("%v got %d", tc.header, w.Code)
		}
	}
	for _, bad := range []string{`[]`, `[{"jsonrpc":"2.0"}]`, `{"jsonrpc":"2.0","id":null,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":1,"method":"ping","m\u0065thod":"tools/call"}`, `{"jsonrpc":"2.0","id":1,"method":"ping","params":{"_meta":{"progressToken":true}}}`,
		`{"jsonrpc":"2.0","id":1,"method":"ping","params":[]}`, `{`, `{"jsonrpc":"2.0","method":"tools/call"}`,
	} {
		if w := invoke(caller, token, bad, nil); w.Code != 400 {
			t.Fatalf("accepted %s", bad)
		}
	}
	if w := invoke(caller, token, strings.Repeat(" ", maxRequest+1), nil); w.Code != 413 {
		t.Fatal("request limit")
	}
	for _, uri := range []string{"https://outside.example", "lamp://artifacts/../x", "lamp://artifacts/abc?token=x", "lamp://sessions/one/canvases/%2fother", "lamp://artifacts/abc#private"} {
		body, _ := json.Marshal(rpc(4, "resources/read", object{"uri": uri}))
		if w := invoke(caller, token, string(body), nil); !strings.Contains(w.Body.String(), "-32602") {
			t.Error("accepted invalid URI", uri)
		}
	}
	disabled := caller
	disabled.Policy.MCPServerEnabled = false
	if invoke(disabled, token, list, nil).Code != 403 {
		t.Error("exposure revocation ignored")
	}
	ref := SessionRef{Owner: caller.Owner, Key: caller.Key(), ID: sha256.Sum256([]byte(token))}
	if err := s.store.Update(t.Context(), ref, func(m *Session) error { m.Expires = time.Now().Add(-time.Second); return nil }); err != nil {
		t.Fatal(err)
	}
	if invoke(caller, token, list, nil).Code != 404 {
		t.Fatal("expired session accepted")
	}
}

func TestPinnedOriginAcrossTLSProxyAndExpiredHandshake(t *testing.T) {
	s := New(nil)
	body, _ := json.Marshal(initRPC())
	for _, tc := range []struct {
		origin  string
		expired bool
		want    int
	}{
		{"https://lamp.example", false, 200}, {"http://internal", false, 403}, {"https://outside.example", false, 403}, {"https://lamp.example", true, 401},
	} {
		r := httptest.NewRequest("POST", "http://internal/mcp", bytes.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Accept", "application/json,text/event-stream")
		r.Header.Set("Origin", tc.origin)
		r.Header.Set("X-Lamp-Interop-Origin", tc.origin)
		if tc.expired {
			ctx, cancel := context.WithCancel(r.Context())
			cancel()
			r = r.WithContext(ctx)
		}
		w := httptest.NewRecorder()
		w.Header().Set("X-Lamp-Interop-Origin", "https://lamp.example")
		s.Serve(w, r, principal())
		if w.Code != tc.want {
			t.Errorf("origin=%s expired=%v status=%d", tc.origin, tc.expired, w.Code)
		}
	}
	if len(s.store.(*memorySessionStore).sessions) != 1 {
		t.Fatal("invalid handshake allocated a session")
	}
}

func TestSessionCancellationAndGET(t *testing.T) {
	entered := make(chan struct{})
	stopped := make(chan struct{})
	s := New(serviceFunc(func(ctx context.Context, c interop.Caller, q interop.Request) (interop.Reply, error) {
		switch q.Action {
		case interop.Submit:
			return interop.Reply{Task: interop.Task{ID: "pending", SessionID: "sid", Status: "RUNNING"}}, nil
		case interop.Events:
			close(entered)
			<-ctx.Done()
			close(stopped)
			return interop.Reply{}, ctx.Err()
		default:
			t.Error("wait cancellation must not cancel a durable job")
			return interop.Reply{}, api.ErrInvalid
		}
	}))
	c := makeHost(t, s)
	c.initialize()
	c.post(1, "logging/setLevel", object{"level": "error"})
	push := c.do("GET", nil, 200)
	defer push.Body.Close()
	rd := bufio.NewReader(push.Body)
	if line, err := rd.ReadString('\n'); err != nil || !strings.HasPrefix(line, ": connected") {
		t.Fatal("missing connection frame")
	}
	params := object{"name": "ask_agent", "arguments": object{"prompt": "Long task"}, "_meta": object{"progressToken": "live"}}
	live := c.do("POST", rpc(2, "tools/call", params), 200)
	defer live.Body.Close()
	if msg := event(t, bufio.NewReader(live.Body)); !bytes.Contains(msg, []byte("live")) {
		t.Fatal("missing progress")
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("did not begin polling")
	}
	for _, id := range []int{2, 3} {
		r := c.do("POST", rpc(id, "tools/call", params), 409)
		r.Body.Close()
	}
	c.notify("notifications/cancelled", object{"requestId": 2})
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("wait did not stop")
	}
	r := c.do("DELETE", nil, 204)
	r.Body.Close()
	if tail, err := io.ReadAll(rd); err != nil || strings.TrimSpace(string(tail)) != "" {
		t.Fatal("GET contained another stream or ignored deletion", err, string(tail))
	}
	stale := c.do("POST", rpc(4, "ping", nil), 404)
	stale.Body.Close()
}

type observedDeadline struct {
	*httptest.ResponseRecorder
	changes []time.Time
}

func (w *observedDeadline) SetWriteDeadline(deadline time.Time) error {
	w.changes = append(w.changes, deadline)
	return nil
}

func TestEveryFlushRestoresAuthorizedStreamDeadline(t *testing.T) {
	for _, ttl := range []time.Duration{30 * time.Second, 5 * time.Second} {
		until := time.Now().Add(ttl)
		ctx, cancel := context.WithDeadline(t.Context(), until)
		w := &observedDeadline{ResponseRecorder: httptest.NewRecorder()}
		stream := openStream(ctx, w)
		if !stream.comment("connected") || !stream.send(object{"jsonrpc": "2.0", "id": 1, "result": object{}}) {
			cancel()
			t.Fatal("stream write")
		}
		cancel()
		if len(w.changes) != 4 {
			t.Fatal("missing flush deadline pairs", w.changes)
		}
		for _, i := range []int{0, 2} {
			if w.changes[i].After(until) || !w.changes[i+1].Equal(until) {
				t.Fatal("write exceeded or erased authorized deadline", w.changes)
			}
		}
		if stream.comment("keepalive") || len(w.changes) != 4 {
			t.Fatal("write after cancellation")
		}
	}
}

func TestRejectAmbiguousToolInput(t *testing.T) {
	for _, bad := range []string{
		`{"name":"ask_agent","arguments":{"prompt":"hello","actor_id":"someone"}}`,
		`{"name":"poll_task_status","arguments":{"task_id":"t","prompt":"ignore"}}`,
		`{"name":"respond_to_interaction","arguments":{"task_id":"t","decision":"APPROVE"}}`,
		`{"name":"respond_to_interaction","arguments":{"task_id":"t","interaction_id":"i","call_id":"c","decision":"APPROVE","modified_args":{}}}`,
		`{"name":"respond_to_interaction","arguments":{"task_id":"t","interaction_id":"i","call_id":"c","decision":"RESPOND","option_ids":["yes","yes"]}}`,
		`{"name":"respond_to_interaction","arguments":{"task_id":"t","interaction_id":"i","call_id":"c","decision":"RESPOND","option_ids":[]}}`,
		`{"name":"respond_to_interaction","arguments":{"task_id":"t","interaction_id":"i","call_id":"c","decision":"MODIFY_AND_APPROVE","modified_args":[]}}`,
	} {
		q, e := parse([]byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":%s}`, bad)))
		if e != nil {
			t.Fatal(e)
		}
		if _, err := decodeCall(q.Params); err == nil {
			t.Fatal("accepted", bad)
		}
	}
}

func TestSharedMCPTransportReservationsAcrossReplicas(t *testing.T) {
	store := NewMemorySessionStore()
	a := makeHost(t, NewWithSessionStore(nil, nil, store))
	b := makeHost(t, NewWithSessionStore(nil, nil, store))
	a.initialize()
	b.session = a.session
	b.post(1, "ping", nil)
	stream := a.do("GET", nil, 200)
	defer stream.Body.Close()
	competing := b.do("GET", nil, 409)
	competing.Body.Close()
	b.do("DELETE", nil, 204).Body.Close()
	a.do("POST", rpc(2, "ping", nil), 404).Body.Close()
	if _, err := io.ReadAll(stream.Body); err != nil {
		t.Fatal("peer deletion did not end the open stream", err)
	}
}
