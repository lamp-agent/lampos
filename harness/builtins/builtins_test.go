package builtins

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

func TestParseArgsRejectsUnknownAndTrailingFields(t *testing.T) {
	var q struct{ Query string }
	for _, raw := range []string{`{"query":"ok","extra":true}`, `{"query":"ok"} {}`, `{} !`, `{"query":0}`} {
		if err := ParseArgs(raw, &q); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("accepted invalid arguments %q: %v", raw, err)
		}
	}
	if err := ParseArgs(`{"query":"ok"}  `, &q); err != nil || q.Query != "ok" {
		t.Fatalf("valid query: %+v, %v", q, err)
	}
}

func TestDefinitionsKeepNamesOrderAndTrust(t *testing.T) {
	for _, tc := range []struct {
		defs  []providers.ToolDefinition
		names []string
	}{
		{PlanTools(), []string{"plan_write", "plan_update"}},
		{CanvasTools(), []string{"canvas_create", "canvas_read", "canvas_patch"}},
		{WakeupTools(), []string{"schedule_wakeup", "list_wakeups", "cancel_wakeup"}},
		{EdgeDefinitions(), []string{"edge_list_files", "edge_read_file", "edge_write_file", "edge_delete_file", "edge_exec_command", "edge_expose_port"}},
		{SearchMemoryDefinitions(), []string{"search_memory", "memory_search"}},
		{[]providers.ToolDefinition{SaveMemoryDefinition()}, []string{"save_memory"}},
	} {
		if len(tc.defs) != len(tc.names) {
			t.Fatalf("expected %s, got %d definitions", tc.names, len(tc.defs))
		}
		for i, def := range tc.defs {
			if def.Name != tc.names[i] || !json.Valid(def.Parameters) {
				t.Fatalf("invalid definition for %s", tc.names[i])
			}
			if IsCanvasTool(def.Name) != (tc.names[0] == "canvas_create") || IsWakeupTool(def.Name) != (tc.names[0] == "schedule_wakeup") {
				t.Fatalf("wrong dispatch for %s", def.Name)
			}
			if def.UntrustedOutput != (tc.names[0] == "edge_list_files" && def.Name != "edge_expose_port") {
				t.Fatalf("wrong trust setting for %s", def.Name)
			}
		}
	}
	search := SearchMemoryDefinitions()
	if !bytes.Equal(search[0].Parameters, search[1].Parameters) || search[0].Description != search[1].Description {
		t.Fatal("memory search aliases diverged")
	}
}

func TestPlanHelpersPreserveRevisionsAndReminderAuthority(t *testing.T) {
	initial, err := ApplyWrite(nil, "s", "r", `{"expected_revision":0,"goal":"verify","items":[{"item_id":"first","title":"check"}]}`)
	if err != nil {
		t.Fatal(err)
	}
	const update = `{"expected_revision":1,"changes":[{"item_id":"first","status":"completed"}]}`
	next, err := ApplyUpdate(initial, update)
	if err != nil || next.Revision != 2 || next.Open() || !initial.Open() {
		t.Fatalf("plan update: %+v, %v", next, err)
	}
	if _, err = ApplyUpdate(next, update); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("stale update: %v", err)
	}
	reminder := ReminderMessage(initial, false, nil)
	if len(reminder) != 1 || reminder[0].Role != api.User || reminder[0].TrustLevel != api.TrustedSystem || reminder[0].Parts[0].Text != initial.ReminderWithReport(false, nil) {
		t.Fatalf("invalid reminder: %+v", reminder)
	}
}
