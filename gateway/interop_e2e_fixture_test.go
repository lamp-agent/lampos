package gateway

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	policy "github.com/lamp-agent/lampos/api/interop"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const (
	interopAgent       = "interop-researcher"
	interopPolicyPath  = "/v1/agent-api/agents/" + interopAgent + "/interop"
	interopMCPPath     = "/mcp/v1/agents/" + interopAgent
	interopA2APath     = "/a2a/v1/agents/" + interopAgent
	interopRequest     = "Write the quarterly review."
	interopQuestion    = "What color should the dashboard use?"
	interopAnswer      = "Blue"
	interopFinal       = "Quarterly review complete."
	interopTraceID     = "5a17ed125eb9051bd36374c90097c479"
	interopCallerSpan  = "1f7b0242cde2b61a"
	interopTraceParent = "00-" + interopTraceID + "-" + interopCallerSpan + "-01"
	interopTraceState  = "fixture=interop"
)

type interopModel struct {
	ask      bool
	document string
	calls    atomic.Int32
	released chan struct{}
	once     sync.Once
}

func (m *interopModel) release() { m.once.Do(func() { close(m.released) }) }

// Exercise the actual provider adapter. Only ask for a read after seeing the
// canvas ID in a tool receipt. The read is big enough to trigger real offload.
func (m *interopModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var q canvasModelRequest
	if r.URL.Path != "/v1/chat/completions" || json.NewDecoder(r.Body).Decode(&q) != nil || !q.Stream || len(q.Messages) == 0 {
		http.Error(w, "unexpected model request", 400)
		return
	}
	turn := int(m.calls.Add(1))
	last := q.Messages[len(q.Messages)-1]
	var text string
	if err := json.Unmarshal(last.Content, &text); err != nil {
		http.Error(w, "expected text input", 400)
		return
	}
	if turn == 1 && (last.Role != "user" || !strings.Contains(text, interopRequest) || !strings.Contains(text, "<lamp_untrusted_data_")) {
		http.Error(w, "expected an IFC-wrapped external prompt", 400)
		return
	}
	var tool string
	var args any
	if m.ask {
		turn--
	}
	switch turn {
	case 0:
		tool = "ask_user"
		args = map[string]any{"question": interopQuestion, "options": []map[string]string{{"id": "green", "label": "Green"}}, "allow_multiple": false, "allow_freeform": true}
	case 1:
		if m.ask && (last.Role != "tool" || !strings.Contains(text, interopAnswer)) {
			http.Error(w, "missing interaction answer", 400)
			return
		}
		tool = "canvas_create"
		args = map[string]string{"title": "Quarterly review", "kind": "markdown", "content": m.document}
	case 2:
		match := regexp.MustCompile(`"canvas_id"\s*:\s*"([0-9a-f-]{36})"`).FindStringSubmatch(text)
		if last.Role != "tool" || len(match) != 2 {
			http.Error(w, "missing canvas receipt", 400)
			return
		}
		tool = "canvas_read"
		args = map[string]string{"canvas_id": match[1]}
	case 3:
		if last.Role != "tool" || !strings.Contains(text, "artifact://") {
			http.Error(w, "missing offload receipt", 400)
			return
		}
		// MCP must deliver a progress notification before the model can finish.
		select {
		case <-m.released:
		case <-r.Context().Done():
			return
		}
	default:
		http.Error(w, "unexpected extra model call", 400)
		return
	}
	msg := map[string]any{}
	finish := "stop"
	if tool != "" {
		if !bytes.Contains(q.Tools, []byte(`"`+tool+`"`)) {
			http.Error(w, "missing authorized tool", 400)
			return
		}
		raw, _ := json.Marshal(args)
		msg["tool_calls"] = []map[string]any{{"index": 0, "id": fmt.Sprintf("action-%d", turn), "type": "function", "function": map[string]string{"name": tool, "arguments": string(raw)}}}
		finish = "tool_calls"
	} else {
		msg["content"] = interopFinal
	}
	raw, _ := json.Marshal(map[string]any{"choices": []map[string]any{{"index": 0, "delta": msg, "finish_reason": finish}}, "usage": map[string]int{"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120}})
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", raw)
}

type interopFixture struct {
	a, b, other splitAgentClient
	model       *interopModel
	cfg         policy.Config
	db          *sql.DB
	obs         *telemetry.Provider
}

// These replicas share only PostgreSQL, Valkey and the object store. A request
// sent to b crosses both a different public gateway and a different runtime.
func newInteropFixture(t *testing.T, ask bool) *interopFixture {
	t.Helper()
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	obs, err := telemetry.Init(t.Context(), "lamp-interop-test", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := obs.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	m := &interopModel{ask: ask, document: "# Review\n\n" + strings.Repeat("Quarterly change: +3.10%.\n", 360) + "\nEnd of review.\n", released: make(chan struct{})}
	if ask {
		m.release()
	}
	server := httptest.NewServer(m)
	t.Cleanup(server.Close)
	setup := &splitReplicaFixture{workerTools: []string{"canvas_create", "canvas_read", "read_artifact"}}
	base, token, foreign, _ := splitAgentReplicaServers(t, server.URL, false, nil, setup)
	t.Cleanup(m.release)
	db, err := sql.Open("postgres", os.Getenv("LAMP_POSTGRES_DSN"))
	if err != nil {
		t.Fatal("invalid isolated PostgreSQL fixture")
	}
	t.Cleanup(func() { db.Close() })
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var status, phase string
		var step, lease int
		err := db.QueryRowContext(ctx, `SELECT status,coalesce(checkpoint->>'phase',''),checkpoint_step,lease_epoch FROM agent_runs ORDER BY created_at DESC LIMIT 1`).Scan(&status, &phase, &step, &lease)
		t.Logf("latest durable run status=%s phase=%s checkpoint=%d epoch=%d provider requests=%d query error=%v", status, phase, step, lease, m.calls.Load(), err)
	})
	f := &interopFixture{
		a: splitAgentClient{t, base, token}, b: splitAgentClient{t, setup.secondURL, token}, other: splitAgentClient{t, setup.secondURL, foreign}, model: m, db: db, obs: obs,
		cfg: policy.Config{MCPServerEnabled: !ask, A2AEnabled: ask, ExternalCallerTrustLevel: policy.UntrustedExternal,
			ExposedSkillsSummary: []string{"Quarterly review"}, RateLimitRPM: 120, Prompts: []policy.Prompt{{Name: "review", Description: "Write a short review", Template: interopRequest}}},
	}
	f.a.request("POST", "/v1/me/bootstrap", "", nil, nil, 200)
	f.other.request("POST", "/v1/me/bootstrap", "", nil, nil, 200)
	var research registry.Snapshot
	f.a.request("GET", "/v1/agents/deep-researcher", "", nil, &research, 200)
	if len(research.Version.MountedSkills) != 1 {
		t.Fatal("expected the built-in research skill")
	}
	f.a.request("POST", "/v1/agent-api/agents", "", map[string]any{
		"agent_id": interopAgent, "visibility": "PRIVATE", "archetype": "TASK_SPECIALIST",
		"version": map[string]any{"system_prompt": "Internal strategy fixture. Produce a review.", "model_role_overrides": map[string]string{"chat": "subagent.worker"},
			"mounted_skills": research.Version.MountedSkills, "sandbox_policy": registry.EphemeralOnly,
			"tool_policy": map[string]any{"always_loaded_tools": setup.workerTools, "allowed_tools": setup.workerTools}}}, nil, 201)
	f.a.request("POST", "/v1/me/agents/"+interopAgent+"/install", "", map[string]any{}, nil, 200)
	var before policy.Config
	f.a.request("GET", interopPolicyPath, "", nil, &before, 200)
	if before.MCPServerEnabled || before.A2AEnabled {
		t.Fatal("new agent unexpectedly exposed")
	}
	f.other.request("PUT", interopPolicyPath, "", f.cfg, nil, 403, 404)
	return f
}

func (f *interopFixture) enable() {
	t := f.a.t
	t.Helper()
	f.a.request("PUT", interopPolicyPath, "", f.cfg, nil, 200)
	var got policy.Config
	f.b.request("GET", interopPolicyPath, "", nil, &got, 200)
	if got.MCPServerEnabled != f.cfg.MCPServerEnabled || got.A2AEnabled != f.cfg.A2AEnabled || got.ExternalCallerTrustLevel != policy.UntrustedExternal || !slices.Equal(got.Prompts, f.cfg.Prompts) {
		t.Fatal("peer gateway did not observe requested interop policy")
	}
}

func (f *interopFixture) checkRun(wantCalls int) {
	t := f.a.t
	t.Helper()
	var total, traced, tainted int
	err := f.db.QueryRowContext(t.Context(), `SELECT count(*),
		count(*) FILTER (WHERE r.status='COMPLETED' AND r.trace_parent LIKE $2 AND r.trace_state=$3),
		count(*) FILTER (WHERE r.taint_state->>'is_tainted'='true' AND r.taint_state->'taint_sources' ? 'interop_external')
		FROM agent_runs r JOIN sessions s ON s.id=r.session_id WHERE s.agent_id=$1`, interopAgent, "00-"+interopTraceID+"-%", interopTraceState).Scan(&total, &traced, &tainted)
	if err != nil {
		t.Fatal(err)
	}
	if total != 1 || traced != 1 || tainted != 1 || int(f.model.calls.Load()) != wantCalls {
		t.Fatalf("want one traced and tainted completed run with %d provider calls, got total=%d traced=%d tainted=%d calls=%d", wantCalls, total, traced, tainted, f.model.calls.Load())
	}
	// A matching TraceID alone can hide orphan spans. Follow each invocation,
	// including resumptions, back through the runtime RPC to the external peer.
	operation := "mcp.execute"
	if f.cfg.A2AEnabled {
		operation = "a2a.execute"
	}
	type node struct{ name, parent string }
	graph := map[string]node{}
	var invocations []string
	for _, span := range f.obs.Recorder.Started() {
		if span.SpanContext().TraceID().String() != interopTraceID {
			if span.Name() == "invoke_agent "+interopAgent {
				t.Fatal("delegated invocation escaped the external trace")
			}
			continue
		}
		id := span.SpanContext().SpanID().String()
		graph[id] = node{span.Name(), span.Parent().SpanID().String()}
		if span.Name() == "invoke_agent "+interopAgent {
			invocations = append(invocations, id)
		}
	}
	if len(invocations) == 0 {
		t.Fatal("no invocation under the external trace")
	}
	for _, id := range invocations {
		var path []string
		for id != interopCallerSpan && len(path) < len(graph) {
			n, ok := graph[id]
			if !ok {
				break
			}
			path = append(path, n.name)
			id = n.parent
		}
		if id != interopCallerSpan || !slices.Contains(path, "runtime.request") || !slices.Contains(path, operation) {
			t.Fatalf("incomplete %s delegation path %v", operation, path)
		}
	}
}

type interopFrame struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      string          `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
	Result  json.RawMessage `json:"result"`
	Error   *struct {
		Code int `json:"code"`
	} `json:"error"`
	cursor string
}
type interopClient struct {
	splitAgentClient
	path, session string
}

func (c interopClient) post(method, id string, params any, stream bool, cursor string, status ...int) *http.Response {
	t := c.t
	t.Helper()
	q := map[string]any{"jsonrpc": "2.0", "method": method, "params": params}
	if id != "" {
		q["id"] = id
	}
	raw, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), "POST", c.base+c.path, bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	req.Header.Set("Content-Type", "application/json")
	// Exercise disjoint carriers. MCP must stitch through the envelope alone.
	if !strings.HasPrefix(c.path, "/mcp/") {
		req.Header.Set("Traceparent", interopTraceParent)
		req.Header.Set("Tracestate", interopTraceState)
	}
	if strings.HasPrefix(c.path, "/mcp/") {
		req.Header.Set("Accept", "application/json, text/event-stream")
		if c.session != "" {
			req.Header.Set("Mcp-Session-Id", c.session)
			req.Header.Set("MCP-Protocol-Version", "2025-11-25")
		}
	} else if stream {
		req.Header.Set("Accept", "text/event-stream")
	} else {
		req.Header.Set("Accept", "application/json")
	}
	if cursor != "" {
		req.Header.Set("Last-Event-ID", cursor)
	}
	res, err := (&http.Client{Timeout: 25 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(status, res.StatusCode) {
		res.Body.Close()
		t.Fatalf("%s returned HTTP %d, want %v", method, res.StatusCode, status)
	}
	return res
}
func (c interopClient) rpc(method, id string, params, out any) {
	t := c.t
	t.Helper()
	res := c.post(method, id, params, false, "", 200)
	defer res.Body.Close()
	var frame interopFrame
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&frame); err != nil {
		t.Fatal(method, err)
	}
	if frame.JSONRPC != "2.0" || frame.Error != nil || frame.ID != id || frame.Result == nil {
		t.Fatalf("invalid %s result: error=%v", method, frame.Error)
	}
	if out != nil {
		if err := json.Unmarshal(frame.Result, out); err != nil {
			t.Fatal(method, err)
		}
	}
}

func (c interopClient) stream(method, id string, params any, cursor string, visit func(interopFrame)) {
	t := c.t
	t.Helper()
	res := c.post(method, id, params, true, cursor, 200)
	defer res.Body.Close()
	typ, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if typ != "text/event-stream" {
		t.Fatalf("%s: expected SSE, got %s", method, typ)
	}
	// Parse complete events, ignoring comments, including multi-line data blocks.
	scan := bufio.NewScanner(res.Body)
	scan.Buffer(make([]byte, 4096), 2<<20)
	var lines []string
	var seq string
	for scan.Scan() {
		s := scan.Text()
		switch {
		case strings.HasPrefix(s, "id:"):
			seq = strings.TrimSpace(s[3:])
		case strings.HasPrefix(s, "data:"):
			lines = append(lines, strings.TrimPrefix(s[5:], " "))
		case s == "" && len(lines) > 0:
			var frame interopFrame
			if err := json.Unmarshal([]byte(strings.Join(lines, "\n")), &frame); err != nil {
				t.Fatal(method, err)
			}
			if frame.JSONRPC != "2.0" || frame.Error != nil || frame.Method == "" && frame.ID != id {
				t.Fatalf("invalid %s stream frame: error=%v", method, frame.Error)
			}
			frame.cursor = seq
			visit(frame)
			lines = nil
			seq = ""
		}
	}
	if err := scan.Err(); err != nil {
		t.Fatal(method, err)
	}
	if len(lines) != 0 {
		t.Fatalf("%s: unterminated SSE event", method)
	}
}
