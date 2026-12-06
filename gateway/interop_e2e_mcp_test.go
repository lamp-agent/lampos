package gateway

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api/canvas"
)

func interopInit() map[string]any {
	return map[string]any{"protocolVersion": "2025-11-25", "clientInfo": map[string]string{"name": "lamp-integration", "version": "1"}, "capabilities": map[string]any{}}
}

// Durable task IDs and interaction receipts survive both explicit transport
// session termination and a switch of replicas.
func TestInteropSplitMCPBackgroundControls(t *testing.T) {
	for _, action := range []string{"cancel_task", "respond_to_interaction"} {
		t.Run(action, func(t *testing.T) {
			f := newInteropFixture(t, true)
			f.cfg.MCPServerEnabled, f.cfg.A2AEnabled = true, false
			f.enable()
			a := (interopClient{splitAgentClient: f.a, path: interopMCPPath}).initialize()
			b := (interopClient{splitAgentClient: f.b, path: interopMCPPath}).initialize()
			type receipt struct {
				Task        string `json:"task_id"`
				Status      string
				Text        string
				Interaction struct {
					ID       string `json:"interaction_id"`
					Call     string `json:"call_id"`
					Question string
				}
			}
			rpcID := 0
			call := func(c interopClient, name string, args map[string]string) receipt {
				t.Helper()
				rpcID++
				var result struct {
					IsError bool
					Data    receipt `json:"structuredContent"`
				}
				meta := map[string]string{"traceparent": interopTraceParent, "tracestate": interopTraceState}
				c.rpc("tools/call", fmt.Sprint(rpcID), map[string]any{"name": name, "arguments": args, "_meta": meta}, &result)
				if result.IsError || result.Data.Task == "" || args["task_id"] != "" && result.Data.Task != args["task_id"] {
					t.Fatalf("invalid %s receipt", name)
				}
				return result.Data
			}
			start := call(a, "start_background_task", map[string]string{"prompt": interopRequest})
			a.terminate()
			task := map[string]string{"task_id": start.Task}
			await := func(want string) receipt {
				t.Helper()
				end := time.Now().Add(12 * time.Second)
				for {
					got := call(b, "poll_task_status", task)
					if got.Status == want {
						return got
					}
					if !slices.Contains([]string{"QUEUED", "RUNNING", "WAITING_USER_INPUT"}, got.Status) || time.Now().After(end) {
						t.Fatalf("task %s, expected %s", got.Status, want)
					}
					time.Sleep(150 * time.Millisecond)
				}
			}
			prompt := await("WAITING_USER_INPUT").Interaction
			if prompt.Question != interopQuestion || prompt.ID == "" || prompt.Call == "" {
				t.Fatal("missing durable question")
			}
			if action == "cancel_task" {
				call(b, action, task)
				await("CANCELED")
				if f.model.calls.Load() != 1 {
					t.Fatal("canceled run resumed inference")
				}
				return
			}
			call(b, action, map[string]string{"task_id": start.Task, "interaction_id": prompt.ID, "call_id": prompt.Call, "decision": "RESPOND", "freeform": interopAnswer})
			if await("COMPLETED").Text != interopFinal {
				t.Fatal("wrong background task answer")
			}
			f.checkRun(4)
		})
	}
}

func (c interopClient) initialize() interopClient {
	t := c.t
	t.Helper()
	res := c.post("initialize", "init", interopInit(), false, "", 200)
	defer res.Body.Close()
	c.session = res.Header.Get("Mcp-Session-Id")
	var init struct {
		JSONRPC, ID string
		Result      struct {
			ProtocolVersion string
			Capabilities    map[string]json.RawMessage
		}
	}
	if err := json.NewDecoder(res.Body).Decode(&init); err != nil || init.JSONRPC != "2.0" || init.ID != "init" || init.Result.ProtocolVersion != "2025-11-25" || c.session == "" {
		t.Fatalf("invalid MCP handshake: %v", err)
	}
	for _, name := range []string{"tools", "resources", "prompts", "logging"} {
		if init.Result.Capabilities[name] == nil {
			t.Fatalf("missing %s capability", name)
		}
	}
	ack := c.post("notifications/initialized", "", map[string]any{}, false, "", 202)
	defer ack.Body.Close()
	if n, err := io.Copy(io.Discard, ack.Body); err != nil || n != 0 {
		t.Fatalf("initialized notification returned a body (%d bytes): %v", n, err)
	}
	return c
}

func (c interopClient) checkTools() {
	t := c.t
	t.Helper()
	var tools struct {
		Tools []struct {
			Name        string
			InputSchema json.RawMessage
		}
	}
	c.rpc("tools/list", "tools", map[string]any{}, &tools)
	for _, name := range []string{"ask_agent", "start_background_task", "poll_task_status", "cancel_task", "respond_to_interaction"} {
		found := false
		for _, d := range tools.Tools {
			if d.Name == name && len(d.InputSchema) > 0 {
				found = true
			}
		}
		if !found {
			t.Fatalf("missing MCP tool or schema %s", name)
		}
	}
}

func (c interopClient) terminate() {
	c.t.Helper()
	req, err := http.NewRequestWithContext(c.t.Context(), http.MethodDelete, c.base+c.path, nil)
	if err != nil {
		c.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Mcp-Session-Id", c.session)
	req.Header.Set("MCP-Protocol-Version", "2025-11-25")
	res, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		c.t.Fatalf("terminate returned %d", res.StatusCode)
	}
	c.post("ping", "expired", map[string]any{}, false, "", 404).Body.Close()
}

type interopResource struct {
	URI  string `json:"uri"`
	MIME string `json:"mimeType"`
	Text string `json:"text"`
}

func TestInteropSplitMCPProgressAndResources(t *testing.T) {
	f := newInteropFixture(t, false)
	const builtin = "/mcp/v1/agents/deep-researcher"
	c := interopClient{splitAgentClient: f.a, path: interopMCPPath}
	anon := c
	anon.token = ""
	anon.post("initialize", "init", interopInit(), false, "", 401).Body.Close()
	c.post("initialize", "init", interopInit(), false, "", 403, 404).Body.Close()
	// Built-ins have no tenant owner. A platform fixture can explicitly opt
	// one in, but a user cannot change a system Agent's policy or tool grants.
	research := interopClient{splitAgentClient: f.a, path: builtin}
	f.a.request("POST", "/v1/me/agents/deep-researcher/install", "", map[string]any{}, nil, 200)
	research.post("initialize", "init", interopInit(), false, "", 403, 404).Body.Close()
	f.a.request("PUT", "/v1/agent-api/agents/deep-researcher/interop", "", f.cfg, nil, 403, 404)
	if _, err := f.db.ExecContext(t.Context(), `UPDATE agent_definitions SET interop_config=jsonb_set(interop_config,'{mcp_server_enabled}','true') WHERE id='deep-researcher' AND visibility='SYSTEM'`); err != nil {
		t.Fatal(err)
	}
	research = research.initialize()
	research.checkTools()

	// The creator-owned specialist grants canvas_create/read. Its settings
	// must become visible to both gateway/runtime pairs.
	f.enable()
	f.a.request("GET", interopA2APath+"/agent.json", "", nil, nil, 403, 404)
	c = c.initialize()
	c.checkTools()
	c.rpc("ping", "ping", map[string]any{}, nil)
	var prompts struct{ Prompts []struct{ Name string } }
	c.rpc("prompts/list", "prompts", map[string]any{}, &prompts)
	if len(prompts.Prompts) != 1 || prompts.Prompts[0].Name != "review" {
		t.Fatal("curated starter missing")
	}
	var prompt struct {
		Messages []struct {
			Role    string
			Content struct{ Text string }
		}
	}
	c.rpc("prompts/get", "prompt", map[string]string{"name": "review"}, &prompt)
	if len(prompt.Messages) != 1 || prompt.Messages[0].Role != "user" || prompt.Messages[0].Content.Text != interopRequest {
		t.Fatal("wrong starter message")
	}

	const progressToken = "report-progress"
	meta := map[string]string{"progressToken": progressToken, "traceparent": interopTraceParent, "tracestate": interopTraceState}
	params := map[string]any{"name": "ask_agent", "arguments": map[string]string{"prompt": interopRequest}, "_meta": meta}
	var result struct {
		Content    []struct{ Type, Text, URI string }
		IsError    bool
		Structured struct {
			Session   string `json:"session_id"`
			Task      string `json:"task_id"`
			Status    string
			Resources []interopResource
		} `json:"structuredContent"`
	}
	var finished bool
	var progress int
	var sawTool bool
	c.stream("tools/call", "ask", params, "", func(frame interopFrame) {
		if finished {
			t.Fatal("SSE event after tool result")
		}
		if frame.Method == "notifications/progress" {
			var p struct {
				ProgressToken string
				Progress      *float64
				Message       string
			}
			if err := json.Unmarshal(frame.Params, &p); err != nil || p.ProgressToken != progressToken || p.Progress == nil || *p.Progress <= float64(progress) || frame.ID != "" {
				t.Fatal("invalid progress notification")
			}
			progress++
			if strings.Contains(p.Message, "canvas_create") {
				sawTool = true
				f.model.release()
			}
			return
		}
		if frame.Method != "" || !sawTool || json.Unmarshal(frame.Result, &result) != nil || result.IsError || result.Structured.Session == "" || result.Structured.Task == "" {
			t.Fatal("missing progress, task identity or valid tool result")
		}
		finished = true
	})
	if !finished || result.Structured.Status != "COMPLETED" || len(result.Structured.Resources) != 2 || !slices.ContainsFunc(result.Content, func(v struct{ Type, Text, URI string }) bool {
		return v.Type == "text" && strings.Contains(v.Text, interopFinal)
	}) {
		t.Fatal("no grounded MCP final answer")
	}
	f.checkRun(3)
	c.terminate()
	// After explicit termination, a new handshake can read canonical resources.
	peer := (interopClient{splitAgentClient: f.b, path: interopMCPPath}).initialize()
	var index struct{ Resources []interopResource }
	peer.rpc("resources/list", "list", map[string]any{}, &index)
	var canvasID, docID string
	for i, r := range index.Resources {
		if !slices.ContainsFunc(result.Content, func(item struct{ Type, Text, URI string }) bool {
			return item.Type == "resource_link" && item.URI == r.URI
		}) {
			t.Fatal("listed resource missing from MCP tool response")
		}
		if research.rpcError("resources/read", "unrelated-"+r.MIME, map[string]string{"uri": r.URI}) != -32002 {
			t.Fatal("resource not hidden from another Agent")
		}
		var read struct{ Contents []interopResource }
		peer.rpc("resources/read", "read-"+r.MIME, map[string]string{"uri": r.URI}, &read)
		if len(read.Contents) != 1 || read.Contents[0].URI != r.URI || read.Contents[0].MIME != r.MIME {
			t.Fatalf("resource %d metadata mismatch", i)
		}
		text := read.Contents[0].Text
		switch {
		case strings.HasPrefix(r.URI, "lamp://sessions/"+result.Structured.Session+"/canvases/"):
			canvasID = strings.TrimPrefix(r.URI, "lamp://sessions/"+result.Structured.Session+"/canvases/")
			if r.MIME != "text/markdown" || text != f.model.document {
				t.Fatal("canvas MIME or data mismatch")
			}
		case strings.HasPrefix(r.URI, "lamp://artifacts/"):
			var doc canvas.Document
			if r.MIME != "application/json" || json.Unmarshal([]byte(text), &doc) != nil || doc.Content != f.model.document || doc.SessionID != result.Structured.Session || doc.AgentID != interopAgent {
				t.Fatal("offloaded artifact MIME, scope or data mismatch")
			}
			docID = doc.ID
		default:
			t.Fatal("unexpected resource outside this session")
		}
	}
	if len(index.Resources) != 2 || canvasID == "" || docID != canvasID {
		t.Fatal("expected one canvas and its offloaded artifact")
	}

	outsider := peer
	outsider.token = f.other.token
	outsider.post("resources/read", "denied", map[string]string{"uri": index.Resources[0].URI}, false, "", 403, 404).Body.Close()
	// A valid session of the same owner for another Agent grants no access.
	var hidden struct{ Resources []interopResource }
	research.rpc("resources/list", "other-agent", map[string]any{}, &hidden)
	if len(hidden.Resources) != 0 {
		t.Fatal("another Agent exposed the test resources")
	}
	f.cfg.MCPServerEnabled = false
	f.a.request("PUT", interopPolicyPath, "", f.cfg, nil, http.StatusOK)
	peer.post("resources/read", "revoked", map[string]string{"uri": index.Resources[0].URI}, false, "", 403, 404).Body.Close()
}
