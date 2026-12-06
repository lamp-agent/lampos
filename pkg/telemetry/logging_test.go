package telemetry

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
)

func TestLogHandlerFollowsSpanAndScope(t *testing.T) {
	memorySpans(t, false)
	ctx, root := Start(t.Context(), "invoke_agent", User("user"), App("app"), Session("session"), Run("run"), Agent("agent"), Version(7))
	defer End(root, nil)
	step, child := Start(ctx, "execute_tool", Step(2))
	defer End(child, nil)
	var buf bytes.Buffer
	log := slog.New(NewLogHandler(&buf, nil)).With("component", "worker", "run_id", "forged").WithGroup("tool").With("name", "lookup")
	log.InfoContext(step, "tool invocation", "trace_id", "forged", "headers", slog.GroupValue(slog.String("foo", "never-print")),
		"error", errors.New("never-print"), "opaque", []byte("never-print"), "extra", "https://private.example/?key=never-print")
	log.WithGroup("credentials").InfoContext(ctx, "agent invocation finished", "private", "never-print")
	if strings.Contains(buf.String(), "never-print") || strings.Contains(buf.String(), "forged") {
		t.Fatal("log disclosed sensitive or forged fields")
	}
	lines := bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n"))
	if len(lines) != 2 {
		t.Fatalf("got %d lines", len(lines))
	}
	for i, b := range lines {
		var row map[string]any
		if err := json.Unmarshal(b, &row); err != nil {
			t.Fatal(err)
		}
		sc := root.SpanContext()
		if i == 0 {
			sc = child.SpanContext()
		}
		for k, want := range map[string]any{"trace_id": sc.TraceID().String(), "span_id": sc.SpanID().String(), "app_id": "app", "user_id": "user", "agent_id": "agent", "agent_version": float64(7), "session_id": "session", "run_id": "run", "component": "worker"} {
			if row[k] != want {
				t.Fatalf("row %d field %s = %v, want %v", i, k, row[k], want)
			}
		}
		if i == 0 && row["step_no"] != float64(2) || i == 1 && row["step_no"] != nil {
			t.Fatal("step metadata leaked between records")
		}
		group, ok := row["tool"].(map[string]any)
		if !ok || group["name"] != "lookup" || group["credentials"] != nil {
			t.Fatalf("invalid group %#v", group)
		}
	}
}

func TestLogHandlerParallelSessionsWithoutSDK(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(NewLogHandler(&buf, nil)).WithGroup("operation").With("name", "agent")
	var wg sync.WaitGroup
	for _, id := range []string{"a", "b", "c", "d"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := WithCorrelation(t.Context(), Correlation{SessionID: id})
			log.With("owner", id).InfoContext(ctx, "checking session")
		}()
	}
	wg.Wait()
	lines := bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n"))
	if len(lines) != 4 {
		t.Fatalf("got %d sessions", len(lines))
	}
	for _, line := range lines {
		var row struct {
			Session   string `json:"session_id"`
			Operation struct{ Owner string }
		}
		if err := json.Unmarshal(line, &row); err != nil || row.Session == "" || row.Session != row.Operation.Owner {
			t.Fatalf("crossed session fields %s", line)
		}
	}
}
