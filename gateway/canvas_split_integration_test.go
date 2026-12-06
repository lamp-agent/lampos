package gateway

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	wire "github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/api/rewind"
)

type canvasModelRequest struct {
	Stream   bool
	Tools    json.RawMessage
	Messages []struct {
		Role    string
		Content json.RawMessage
	}
}

// Pausing the actual provider HTTP request keeps the run's session admission
// occupied while another replica serves the human save.
type canvasModelProbe struct {
	mu           sync.Mutex
	calls        []canvasModelRequest
	document, id string
	wait         [2]chan struct{}
	proceed      [2]chan struct{}
}

func (p *canvasModelProbe) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var q canvasModelRequest
	if r.URL.Path != "/v1/chat/completions" || json.NewDecoder(r.Body).Decode(&q) != nil {
		http.Error(w, "unexpected model request", 400)
		return
	}
	p.mu.Lock()
	n := len(p.calls)
	p.calls = append(p.calls, q)
	id := p.id
	p.mu.Unlock()
	var name, answer string
	var args any
	switch n {
	case 0:
		name, args = "canvas_create", map[string]string{"title": "Draft", "kind": "markdown", "content": p.document}
	case 1:
		answer = "Created."
	case 2, 4:
		i := (n - 2) / 2
		close(p.wait[i])
		select {
		case <-p.proceed[i]:
		case <-r.Context().Done():
			return
		}
		name = "canvas_patch"
		base, line, replacement := 1, 18, "Agent line eighteen"
		if n == 4 {
			base, line, replacement = 3, 10, "Agent first attempt"
		}
		args = map[string]any{"canvas_id": id, "base_revision": base, "operations": []map[string]any{{"start_line": line, "end_line": line, "replacement": replacement}}}
	case 3:
		answer = "Rebased."
	case 5:
		name, args = "canvas_patch", map[string]any{"canvas_id": id, "base_revision": 4, "operations": []map[string]string{{"old_str": "Human conflict resolution", "new_str": "Human conflict resolution with agent addition"}}}
	case 6:
		answer = "Reconciled."
	default:
		answer = "Unexpected extra provider call."
	}
	writeCanvasCompletion(w, q.Stream, n, name, args, answer)
}

func writeCanvasCompletion(w http.ResponseWriter, stream bool, n int, name string, args any, answer string) {
	msg := map[string]any{"role": "assistant"}
	finish := "stop"
	if name != "" {
		raw, _ := json.Marshal(args)
		msg["tool_calls"] = []map[string]any{{"index": 0, "type": "function", "id": fmt.Sprintf("canvas-call-%d", n), "function": map[string]any{"name": name, "arguments": string(raw)}}}
		finish = "tool_calls"
	} else {
		msg["content"] = answer
	}
	field := "message"
	if stream {
		field = "delta"
	}
	raw, _ := json.Marshal(map[string]any{"choices": []map[string]any{{"index": 0, field: msg, "finish_reason": finish}}})
	if stream {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", raw)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(raw)
}

func TestSplitCanvasConcurrentHumanSaveAndLineage(t *testing.T) {
	lines := make([]string, 20)
	for i := range lines {
		lines[i] = fmt.Sprintf("draft line %02d", i+1)
	}
	p := &canvasModelProbe{document: strings.Join(lines, "\n")}
	for i := range p.wait {
		p.wait[i] = make(chan struct{})
		p.proceed[i] = make(chan struct{})
	}
	provider := httptest.NewServer(p)
	t.Cleanup(provider.Close)
	var release [2]sync.Once
	unblock := func(i int) { release[i].Do(func() { close(p.proceed[i]) }) }
	defer unblock(0)
	defer unblock(1)
	setup := &splitReplicaFixture{workerTools: []string{"canvas_create", "canvas_read", "canvas_patch"}}
	base, token, foreign, _ := splitAgentReplicaServers(t, provider.URL, false, nil, setup)
	a, b := splitAgentClient{t, base, token}, splitAgentClient{t, setup.secondURL, token}
	outsider := splitAgentClient{t, setup.secondURL, foreign}
	const agent = "canvas-editor"
	a.request("POST", "/v1/me/bootstrap", "", nil, nil, 200)
	a.request("POST", "/v1/agents", "", map[string]any{"agent_id": agent, "visibility": "PRIVATE", "archetype": "TASK_SPECIALIST", "version": map[string]any{"system_prompt": "Edit the requested lines.", "tool_policy": map[string]any{"allowed_tools": setup.workerTools, "always_loaded_tools": setup.workerTools}}}, nil, 201)
	a.request("POST", "/v1/me/agents/"+agent+"/install", "", map[string]any{}, nil, 200)
	open := func() string {
		t.Helper()
		var session sessionInfo
		a.request("POST", "/v1/agents/"+agent+"/sessions", "", map[string]string{"title": "Canvas editing"}, &session, 201)
		return session.ID
	}
	sid := open()
	sessionPath := "/v1/agent-api/sessions/" + sid
	submit := func(op, text string, selection *wire.Selection) agentRunReceipt {
		t.Helper()
		body := map[string]any{"text": text}
		if selection != nil {
			body["canvas_selection"] = selection
		}
		var receipt agentRunReceipt
		a.request("POST", sessionPath+"/messages", op, body, &receipt, 202)
		return receipt
	}
	create := submit("canvas-create", "Create a draft.", nil)
	a.verifyTurns(create, "Created.")
	// Discover the ID from the durable tool receipt that the model received.
	p.mu.Lock()
	calls := append([]canvasModelRequest(nil), p.calls...)
	p.mu.Unlock()
	if len(calls) != 2 {
		t.Fatalf("create used %d provider turns", len(calls))
	}
	re := regexp.MustCompile(`"canvas_id"\s*:\s*"([a-f0-9-]{36})"`)
	var id string
	for _, m := range calls[1].Messages {
		if m.Role != "tool" {
			continue
		}
		var reply string
		if json.Unmarshal(m.Content, &reply) == nil {
			if match := re.FindStringSubmatch(reply); match != nil {
				id = match[1]
			}
		}
	}
	if id == "" {
		t.Fatal("no canvas identifier in model-visible create receipt")
	}
	p.mu.Lock()
	p.id = id
	p.mu.Unlock()
	canvasPath := "/v1/agent-api/canvases/" + id + "?session_id="
	read := func(session string) wire.Document {
		t.Helper()
		var d wire.Document
		b.request("GET", canvasPath+session, "", nil, &d, 200)
		return d
	}
	if d := read(sid); d.CurrentRevision != 1 || d.Content != p.document {
		t.Fatal("initial document diverged")
	}
	var checkpoint timelinePreview
	b.request("GET", sessionPath+"/checkpoints", "", nil, &checkpoint, 200)
	initialHead := checkpoint.Active
	if initialHead == 0 {
		t.Fatal("missing initial history")
	}
	outsider.request("GET", canvasPath+sid, "", nil, nil, 403, 404)
	a.request("GET", canvasPath+open(), "", nil, nil, 403, 404)
	await := func(i int) {
		t.Helper()
		select {
		case <-p.wait[i]:
		case <-time.After(6 * time.Second):
			t.Fatalf("provider did not receive turn %d", i)
		}
	}
	saveDuringModel := func(key string, rev int, content string) wire.Document {
		t.Helper()
		body, _ := json.Marshal(map[string]any{"expected_revision": rev, "content": content})
		ctx, end := context.WithTimeout(t.Context(), 3*time.Second)
		defer end()
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, b.base+canvasPath+sid, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("human save waited for held provider request: %v", err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			t.Fatal(err)
		}
		var d wire.Document
		if resp.StatusCode != 200 || json.Unmarshal(raw, &d) != nil {
			t.Fatalf("human save status %d: %.200s", resp.StatusCode, raw)
		}
		return d
	}
	edit := submit("canvas-selection", "Update line eighteen.", &wire.Selection{CanvasID: id, BaseRevision: 1, StartLine: 18, EndLine: 18, SelectedText: lines[17]})
	await(0)
	updated := strings.Replace(p.document, lines[1], "Human line two\nInserted by human", 1)
	if d := saveDuringModel("human-r2", 1, updated); d.CurrentRevision != 2 {
		t.Fatalf("human revision %d", d.CurrentRevision)
	}
	unblock(0)
	b.verifyTurns(edit, "Created.", "Rebased.")
	r3 := read(sid)
	if r3.CurrentRevision != 3 || r3.Content != strings.Replace(updated, lines[17], "Agent line eighteen", 1) {
		t.Fatal("rebase failed to retain user change and line offset")
	}
	var replay wire.Document
	a.request("PUT", canvasPath+sid, "human-r2", map[string]any{"expected_revision": 1, "content": updated}, &replay, 200)
	if replay.CurrentRevision != 2 || read(sid).CurrentRevision != 3 {
		t.Fatal("replayed PUT changed head or lost original receipt")
	}
	a.request("PUT", canvasPath+sid, "human-r2", map[string]any{"expected_revision": 1, "content": "changed intent"}, nil, 409)
	selected := strings.Split(r3.Content, "\n")[9]
	edit = submit("canvas-overlap", "Coordinate the line ten edit.", &wire.Selection{CanvasID: id, BaseRevision: 3, StartLine: 10, EndLine: 10, SelectedText: selected})
	await(1)
	overlap := strings.Replace(r3.Content, selected, "Human conflict resolution", 1)
	if d := saveDuringModel("human-r4", 3, overlap); d.CurrentRevision != 4 {
		t.Fatal(d.CurrentRevision)
	}
	unblock(1)
	b.verifyTurns(edit, "Created.", "Rebased.", "Reconciled.")
	if d := read(sid); d.CurrentRevision != 5 || d.Content != strings.Replace(overlap, "Human conflict resolution", "Human conflict resolution with agent addition", 1) {
		t.Fatal("overlap silently lost human edit or created a spurious revision")
	}
	p.mu.Lock()
	calls = append([]canvasModelRequest(nil), p.calls...)
	p.mu.Unlock()
	if len(calls) != 7 {
		t.Fatalf("expected 7 model turns including conflict reconciliation, got %d", len(calls))
	}
	static := func(q canvasModelRequest) string {
		var prefix strings.Builder
		for _, m := range q.Messages {
			if m.Role != "system" {
				break
			}
			prefix.Write(m.Content)
		}
		return prefix.String()
	}
	if static(calls[0]) == "" || static(calls[0]) != static(calls[2]) || !bytes.Equal(calls[0].Tools, calls[2].Tools) {
		t.Fatal("selection changed static provider prefix")
	}
	for _, m := range calls[2].Messages {
		if m.Role == "system" && bytes.Contains(m.Content, []byte("Selected lines 18-18")) {
			t.Fatal("selection entered static system prompt")
		}
	}
	tail, _ := json.Marshal(calls[2].Messages)
	if !bytes.Contains(tail, []byte("18 | draft line 18")) {
		t.Fatal("missing numbered selection in provider request")
	}
	conflict := false
	for _, m := range calls[5].Messages {
		if m.Role == "tool" && bytes.Contains(m.Content, []byte("CONFLICT")) && bytes.Contains(m.Content, []byte("Human conflict resolution")) {
			conflict = true
		}
	}
	if !conflict {
		t.Fatal("provider never received the structured overlapping edit with fresh context")
	}
	var branch rewind.Operation
	b.request("POST", sessionPath+"/fork", "", map[string]any{"operation_id": "fork-canvas", "seq_no": initialHead}, &branch, 200)
	child := branch.ChildSessionID
	if d := read(child); d.Content != p.document || d.CurrentRevision != 1 {
		t.Fatal("branch read beyond its fork point")
	}
	var childDoc wire.Document
	b.request("PUT", canvasPath+child, "child-write", map[string]any{"expected_revision": 1, "content": "Separate draft"}, &childDoc, 200)
	if childDoc.CurrentRevision <= 5 || read(sid).CurrentRevision != 5 {
		t.Fatal("child edit changed source or reused revision number")
	}
	a.request("POST", sessionPath+"/rewind", "", map[string]any{"operation_id": "rewind-canvas", "mode": "CONVERSATION_ONLY", "target_seq_no": initialHead}, nil, 200)
	if d := read(sid); d.Content != p.document || d.CurrentRevision != 1 {
		t.Fatal("rewind did not restore visible canvas lineage")
	}
	b.request("GET", canvasPath+sid+"&revision=5", "", nil, nil, 403, 404)
	if d := read(child); d.Content != "Separate draft" {
		t.Fatal("parent rewind changed independent child")
	}
	db, err := sql.Open("postgres", os.Getenv("LAMP_POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var runs, healthy int
	err = db.QueryRowContext(t.Context(), `SELECT count(*),count(*) FILTER(WHERE lease_epoch=1 AND crash_takeover_count=0) FROM agent_runs WHERE session_id=$1`, sid).Scan(&runs, &healthy)
	if err != nil || runs != 3 || healthy != runs {
		t.Fatalf("expected three runs under their original leases, got %d of %d: %v", healthy, runs, err)
	}
}
