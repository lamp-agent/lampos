package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	policy "github.com/lamp-agent/lampos/api/interop"
	"github.com/lamp-agent/lampos/gateway/interop"
)

// Test the actual HTTP binding. This small independent host deliberately
// shares no message framing or decoding helpers with the server.
type host struct {
	t            *testing.T
	http         *http.Client
	url, session string
}
type serviceFunc func(context.Context, interop.Caller, interop.Request) (interop.Reply, error)

func (f serviceFunc) Execute(ctx context.Context, c interop.Caller, q interop.Request) (interop.Reply, error) {
	return f(ctx, c, q)
}

func principal() interop.Caller {
	return interop.Caller{
		Owner: api.Scope{TenantID: "tenant", UserID: "user"}, AgentID: "deep-researcher", AppID: "app", ActorID: "a", ActorType: "HUMAN", Protocol: "mcp",
		Policy: policy.Config{MCPServerEnabled: true, ExternalCallerTrustLevel: policy.TrustedDelegate, Prompts: []policy.Prompt{{Name: "report", Description: "Review the evidence", Template: "Summarize approved reports."}}},
	}
}

func makeHost(t *testing.T, server *Server) *host {
	t.Helper()
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		server.Serve(w, r, principal())
	}))
	t.Cleanup(h.Close)
	client := h.Client()
	client.Timeout = 5 * time.Second
	return &host{t: t, http: client, url: h.URL + "/mcp/v1/agents/deep-researcher"}
}

func (c *host) do(verb string, body any, status int) *http.Response {
	c.t.Helper()
	var payload io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			c.t.Fatal(err)
		}
		payload = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(c.t.Context(), verb, c.url, payload)
	if err != nil {
		c.t.Fatal(err)
	}
	req.Header.Set("Accept", "application/json, text/event-stream")
	if verb == "POST" {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.session != "" {
		req.Header.Set("Mcp-Session-Id", c.session)
		req.Header.Set("Mcp-Protocol-Version", "2025-11-25")
	}
	r, err := c.http.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	if r.StatusCode != status {
		r.Body.Close()
		c.t.Fatalf("expected %d, got %d", status, r.StatusCode)
	}
	return r
}
func rpc(id any, method string, params object) object {
	m := object{"jsonrpc": "2.0", "method": method}
	if id != nil {
		m["id"] = id
	}
	if params != nil {
		m["params"] = params
	}
	return m
}
func (c *host) post(id any, method string, params object) json.RawMessage {
	c.t.Helper()
	r := c.do("POST", rpc(id, method, params), 200)
	defer r.Body.Close()
	var out struct {
		ID      json.RawMessage
		JSONRPC string
		Result  json.RawMessage
		Error   any
	}
	expected, _ := json.Marshal(id)
	if err := json.NewDecoder(r.Body).Decode(&out); err != nil || r.Header.Get("Content-Type") != "application/json" || out.Error != nil || out.JSONRPC != "2.0" || !bytes.Equal(out.ID, expected) || len(out.Result) == 0 {
		c.t.Fatalf("invalid %s reply: %v %#v", method, err, out)
	}
	return out.Result
}
func (c *host) notify(method string, params object) {
	c.t.Helper()
	r := c.do("POST", rpc(nil, method, params), 202)
	defer r.Body.Close()
	if b, err := io.ReadAll(r.Body); err != nil || len(b) > 0 {
		c.t.Fatal("notification body", err, string(b))
	}
}
func initRPC() object {
	return rpc(0, "initialize", object{"protocolVersion": "2025-11-25", "clientInfo": object{"name": "ide", "version": "1"}, "capabilities": object{}})
}
func (c *host) initialize() {
	c.t.Helper()
	r := c.do("POST", initRPC(), 200)
	defer r.Body.Close()
	c.session = r.Header.Get("Mcp-Session-Id")
	var out struct {
		Result struct {
			ProtocolVersion string
			Capabilities    map[string]any
		}
	}
	if err := json.NewDecoder(r.Body).Decode(&out); err != nil || c.session == "" || out.Result.ProtocolVersion != "2025-11-25" {
		c.t.Fatal("bad handshake", err)
	}
	for _, k := range []string{"tools", "prompts", "resources", "logging"} {
		if out.Result.Capabilities[k] == nil {
			c.t.Fatalf("missing %s capability", k)
		}
	}
	c.notify("notifications/initialized", nil)
}
func event(t *testing.T, r *bufio.Reader) []byte {
	t.Helper()
	var data []string
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatal("incomplete event", err)
		}
		line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
		if line == "" && len(data) > 0 {
			return []byte(strings.Join(data, "\n"))
		}
		if rest, ok := strings.CutPrefix(line, "data:"); ok {
			data = append(data, strings.TrimPrefix(rest, " "))
		}
	}
}
