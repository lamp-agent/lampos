package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/providers"
)

func TestDirectAndScriptShareSchemaAndTrace(t *testing.T) {
	p := DefaultPrimaryProfile()
	p.CodeModeEnabled = true
	p.ToolNames = []string{"inspect", "run_tool_script"}
	exec, err := codemode.New(codemode.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	f := &fixtures{}
	h, s := setup(t, Config{Primary: p, Tools: f, CodeMode: exec, Logger: slog.New(slog.NewJSONHandler(&logs, nil)), Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	ctx := context.Background()
	defs, err := h.definitions(ctx, s, p)
	if err != nil {
		t.Fatal(err)
	}
	for i := range defs {
		if defs[i].Name == "inspect" {
			defs[i].Parameters = []byte(`{"type":"object","properties":{"zone":{"type":"string"}},"required":["zone"],"additionalProperties":false}`)
		}
	}
	origin := harness.SessionEvent{}
	if _, err = h.invoke(ctx, s, origin, p, defs, call("native", "inspect", `{"zone":2}`)); !errors.Is(err, api.ErrInvalid) {
		t.Fatal(err)
	}
	if _, err = h.invoke(ctx, s, origin, p, defs, call("script", "run_tool_script", `{"script":"return tools.inspect({zone:2})"}`)); err == nil {
		t.Fatal("script ignored schema")
	}
	if f.ops.Load() != 0 {
		t.Fatal("invalid arguments reached an operational tool")
	}
	if _, err = h.invoke(ctx, s, origin, p, defs, call("good", "run_tool_script", `{"script":"return tools.inspect({zone:'UTC'})"}`)); err != nil {
		t.Fatal(err)
	}
	if f.ops.Load() != 1 {
		t.Fatal("valid script invocation failed")
	}
	records := strings.Split(strings.TrimSpace(logs.String()), "\n")
	ids := map[string]bool{}
	for _, line := range records {
		var fields map[string]any
		if err = json.Unmarshal([]byte(line), &fields); err != nil {
			t.Fatal(err)
		}
		id, _ := fields["call_sha256"].(string)
		if fields["call_id"] != nil || len(id) != 64 || ids[id] || fields["session_id"] != s.ID {
			t.Fatal("missing or duplicate trace identity", fields)
		}
		ids[id] = true
	}
	for _, call := range []string{"native", "script", "good"} {
		if !ids[toolCallDigest(call)] {
			t.Fatalf("missing outer call receipt for %q", call)
		}
	}
	if len(ids) != 5 {
		t.Fatalf("expected 3 outer + 2 nested invocations, got %d", len(ids))
	}
}

func TestRemoteSchemaReferencesFailClosed(t *testing.T) {
	var c tools.SchemaCache
	err := c.Validate(providers.ToolDefinition{Name: "inspect", Parameters: []byte(`{"$ref":"https://example.invalid/tool"}`)}, []byte("{}"))
	if !errors.Is(err, api.ErrInvalid) {
		t.Fatal(err)
	}
}
