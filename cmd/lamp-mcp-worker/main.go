// Command lamp-mcp-worker runs in a separate owner-dedicated worker container.
// The deployment chooses its executable and argv. Network messages carry only MCP frames.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const maxFrame = 2 << 20
const subprotocol = "lamp.mcp.stdio.v1"

type bridge struct {
	tokenHash [32]byte
	owner     string
	argv      []string
	slots     chan struct{}
}

func (b *bridge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	hash := sha256.Sum256([]byte(raw))
	if !ok || subtle.ConstantTimeCompare(hash[:], b.tokenHash[:]) != 1 || r.Header.Get("X-Lamp-MCP-Owner") != b.owner {
		fault.WriteHTTP(w, fault.HTTP(http.StatusUnauthorized, "unauthorized", nil))
		return
	}
	select {
	case b.slots <- struct{}{}:
		defer func() {
			<-b.slots
		}()
	default:
		fault.WriteHTTP(w, fault.Limit(time.Second, nil))
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{subprotocol}})
	if err != nil {
		return
	}
	defer conn.CloseNow()
	if conn.Subprotocol() != subprotocol {
		_ = conn.Close(websocket.StatusProtocolError, "subprotocol required")
		return
	}
	conn.SetReadLimit(maxFrame + 1)
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, b.argv[0], b.argv[1:]...)
	// The program receives trace context per RPC. Keep the bridge's bearer,
	// collector credentials and diagnostic selectors out of the child.
	cmd.Env = slices.DeleteFunc(os.Environ(), func(s string) bool {
		name, _, _ := strings.Cut(s, "=")
		name = strings.ToUpper(name)
		return strings.HasPrefix(name, "LAMP_MCP_WORKER_") || strings.HasPrefix(name, "OTEL_EXPORTER_") ||
			strings.HasPrefix(name, "LAMP_LANGFUSE_") || strings.HasPrefix(name, "LANGFUSE_") ||
			name == "LAMP_ADMIN_TOKEN" || name == "LAMP_DEBUG_APP_IDS" || name == "LAMP_DEBUG_SESSION_IDS"
	})
	cmd.WaitDelay = 2 * time.Second
	// Never mix diagnostics with MCP messages or expose child stderr to the client.
	cmd.Stderr = io.Discard
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		stdin.Close()
		return
	}
	if err = cmd.Start(); err != nil {
		stdin.Close()
		stdout.Close()
		return
	}
	var pumps sync.WaitGroup
	pumps.Add(2)
	go func() {
		defer pumps.Done()
		defer cancel()
		for {
			kind, data, err := conn.Read(ctx)
			if err != nil || kind != websocket.MessageText || len(data) > maxFrame+1 {
				return
			}
			var compact bytes.Buffer
			if err := json.Compact(&compact, data); err != nil {
				return
			}
			compact.WriteByte('\n')
			if _, err := stdin.Write(compact.Bytes()); err != nil {
				return
			}
		}
	}()
	go func() {
		defer pumps.Done()
		defer cancel()
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 4096), maxFrame+1)
		for scanner.Scan() {
			line := scanner.Bytes()
			if len(line) > maxFrame || !json.Valid(line) {
				return
			}
			data := append(bytes.Clone(line), '\n')
			if err := conn.Write(ctx, websocket.MessageText, data); err != nil {
				return
			}
		}
	}()
	<-ctx.Done()
	_ = conn.CloseNow()
	_ = stdin.Close()
	_ = stdout.Close()
	pumps.Wait()
	_ = cmd.Wait()
}

func run(ctx context.Context, args []string) error {
	if len(args) == 1 && args[0] == "--clock-stdio" {
		// A stdio fixture may be idle in Read when process shutdown starts.
		stop := context.AfterFunc(ctx, func() { _ = os.Stdin.Close() })
		defer stop()
		err := clockServer(os.Stdin, os.Stdout)
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	if len(args) == 0 || !strings.HasPrefix(args[0], "/") {
		return errors.New("a fixed absolute worker executable path is required")
	}
	token := os.Getenv("LAMP_MCP_WORKER_TOKEN")
	tenant, user := os.Getenv("LAMP_MCP_WORKER_TENANT"), os.Getenv("LAMP_MCP_WORKER_USER")
	if token == "" || tenant == "" || user == "" {
		return errors.New("worker token and owner required")
	}
	identity, _ := json.Marshal([]string{tenant, user})
	mux := http.NewServeMux()
	mux.Handle("GET /mcp/stdio", &bridge{tokenHash: sha256.Sum256([]byte(token)), owner: base64.RawURLEncoding.EncodeToString(identity), argv: args, slots: make(chan struct{}, 8)})
	addr := os.Getenv("LAMP_MCP_WORKER_LISTEN")
	if addr == "" {
		addr = "127.0.0.1:9071"
	}
	if err := lifecycle.TCPListen(addr, true); err != nil {
		return err
	}
	window, err := lifecycle.Window(0, os.Getenv)
	if err != nil {
		return err
	}
	stopTelemetry, err := telemetry.StartService(ctx, "lamp-mcp-worker", telemetry.Config{})
	if err != nil {
		return err
	}
	defer stopTelemetry()
	server := &http.Server{Addr: addr, Handler: telemetry.Middleware("mcp.worker", mux), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return lifecycle.Serve(ctx, server, ln, lifecycle.Options{DefaultProbes: true, Window: window})
}

func main() {
	telemetry.InstallLogging()
	ctx, stop := lifecycle.ProcessContext()
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		slog.Error("MCP worker stopped", "error", err)
		os.Exit(1)
	}
}
