package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"go.uber.org/goleak"
)

const workerTraceParent = "00-5a17ed125eb9051bd36374c90097c479-1f7b0242cde2b61a-01"

// TestMCPStdioChild runs inside a fresh copy of the test binary. All child
// arguments come from the test's deployment configuration, never from a frame.
func TestMCPStdioChild(t *testing.T) {
	if !slices.Contains(os.Args, "--lamp-clock-child") {
		return
	}
	for _, name := range []string{"LAMP_MCP_WORKER_TOKEN", "LAMP_LANGFUSE_SECRET_KEY", "LANGFUSE_SECRET_KEY", "OTEL_EXPORTER_OTLP_TRACES_HEADERS", "LAMP_DEBUG_SESSION_IDS"} {
		if os.Getenv(name) != "" {
			os.Exit(2)
		}
	}
	reader := bufio.NewReader(os.Stdin)
	first, err := reader.ReadBytes('\n')
	var init struct {
		Params struct {
			Meta map[string]string `json:"_meta"`
		} `json:"params"`
	}
	if err != nil || json.Unmarshal(first, &init) != nil || init.Params.Meta["traceparent"] != workerTraceParent ||
		init.Params.Meta["tracestate"] != "fixture=stdio" || len(init.Params.Meta) != 2 {
		os.Exit(3)
	}
	if err := clockServer(io.MultiReader(bytes.NewReader(first), reader), os.Stdout); err != nil {
		os.Exit(1)
	}
	os.Exit(0)
}

func TestMCPWorkerIsolatedStdio(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	t.Setenv("LAMP_MCP_WORKER_TOKEN", "worker-secret")
	t.Setenv("LAMP_LANGFUSE_SECRET_KEY", "fixture-secret")
	t.Setenv("LANGFUSE_SECRET_KEY", "fixture-secret")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_HEADERS", "Authorization=fixture")
	t.Setenv("LAMP_DEBUG_SESSION_IDS", "fixture-session")
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	owner := base64.RawURLEncoding.EncodeToString([]byte(`["example","personal"]`))
	handler := &bridge{
		tokenHash: sha256.Sum256([]byte("worker-secret")),
		owner:     owner,
		argv:      []string{executable, "-test.run=^TestMCPStdioChild$", "--", "--lamp-clock-child"},
		slots:     make(chan struct{}, 1),
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_DRAIN_WINDOW", "20ms")
	serving, stop := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		if err := lifecycle.Serve(serving, &http.Server{Handler: handler}, listener, lifecycle.Options{DefaultProbes: true}); err != nil {
			t.Error(err)
		}
	}()
	defer func() { stop(); <-stopped }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	endpoint := "ws://" + listener.Addr().String() + "/mcp/stdio"
	dial := func(token, identity string) (*websocket.Conn, *http.Response, error) {
		headers := http.Header{}
		headers.Set("Authorization", "Bearer "+token)
		headers.Set("X-Lamp-MCP-Owner", identity)
		return websocket.Dial(ctx, endpoint, &websocket.DialOptions{
			HTTPHeader: headers, Subprotocols: []string{subprotocol},
		})
	}
	for _, invalid := range [][2]string{{"wrong", owner}, {"worker-secret", "wrong-owner"}} {
		conn, res, err := dial(invalid[0], invalid[1])
		if conn != nil {
			conn.CloseNow()
		}
		if err == nil || res == nil || res.StatusCode != http.StatusUnauthorized {
			t.Fatalf("unauthorized connection: response=%v err=%v", res, err)
		}
		res.Body.Close()
	}
	conn, _, err := dial("worker-secret", owner)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if conn.Subprotocol() != subprotocol {
		t.Fatal("stdio subprotocol was not negotiated")
	}
	send := func(frame string) {
		t.Helper()
		if err := conn.Write(ctx, websocket.MessageText, []byte(frame+"\n")); err != nil {
			t.Fatal(err)
		}
	}
	read := func(id int) json.RawMessage {
		t.Helper()
		kind, line, err := conn.Read(ctx)
		if err != nil || kind != websocket.MessageText || len(line) == 0 || line[len(line)-1] != '\n' {
			t.Fatalf("invalid stdio response frame: %v", err)
		}
		var msg struct {
			ID     int             `json:"id"`
			Result json.RawMessage `json:"result"`
		}
		if json.Unmarshal(line, &msg) != nil || msg.ID != id || len(msg.Result) == 0 {
			t.Fatalf("unexpected frame %s", line)
		}
		return msg.Result
	}
	send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"test","version":"1"},"_meta":{"traceparent":"` + workerTraceParent + `","tracestate":"fixture=stdio"}}}`)
	if !strings.Contains(string(read(1)), "2025-11-25") {
		t.Fatal("wrong protocol")
	}
	send(`{"jsonrpc":"2.0","method":"notifications/initialized"}`)
	send(`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`)
	if !strings.Contains(string(read(2)), "utc_time") {
		t.Fatal("clock tool was not discovered")
	}
	send(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"utc_time","arguments":{}}}`)
	var result struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(read(3), &result); err != nil || len(result.Content) != 1 {
		t.Fatal(result, err)
	}
	if _, err := time.Parse(time.RFC3339, result.Content[0].Text); err != nil {
		t.Fatal(err)
	}
	// Keep the socket open and the child blocked on its next input when the
	// worker starts draining. The handler and both pumps must finish at shutdown.
	stop()
	select {
	case <-stopped:
		if len(handler.slots) != 0 {
			t.Fatal("worker returned before the active bridge released its slot")
		}
	case <-ctx.Done():
		t.Fatal("drain blocked on an idle stdio child")
	}
}
