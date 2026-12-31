package store_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestCompactionExcludesLeasedInstructionBodies(t *testing.T) {
	req := providers.Message{Role: api.Assistant, ToolCalls: []providers.ToolCall{{ID: "tool-id", Name: "load_skills", Arguments: "{}"}}}
	result := providers.Message{Role: api.Tool, ToolCallID: "tool-id", Parts: []providers.Part{{Text: "private-ephemeral-instruction"}}}
	call, _ := json.Marshal(req)
	loaded, _ := json.Marshal(result)
	w := harness.Window{Head: 4, Events: []harness.SessionEvent{
		{Seq: 1, Role: api.User, Modality: api.Text, Text: "old", Tool: json.RawMessage(`{"lamp_projection":"private-internal-checkpoint"}`)},
		{Seq: 2, Role: api.Assistant, Modality: api.ToolUse, Tool: call},
		{Seq: 3, Role: api.Tool, Modality: api.ToolUse, Tool: loaded},
		{Seq: 4, Role: api.User, Modality: api.Text, Text: "new"},
	}}
	m := &summarizer{}
	s := harness.Session{Owner: api.Scope{TenantID: "org", UserID: "user"}, DotID: "dot", ID: "session", Kind: harness.Primary}
	_, err := (store.Compactor{Model: m}).Compact(context.Background(), s, w, harness.WindowPolicy{PrimaryTurns: 1, PrimaryTokens: 8000, KeepTurns: 1})
	if err != nil || len(m.seen) != 1 {
		t.Fatal(err, m.seen)
	}
	original := string(w.Events[2].Tool)
	input := m.seen[0].Messages[1].Parts[0].Text
	if !strings.Contains(original, "private-ephemeral-instruction") || strings.Contains(input, "private-ephemeral-instruction") || strings.Contains(input, "private-internal-checkpoint") || !strings.Contains(input, "tool-id") {
		t.Fatal(input)
	}
}

func TestCompactionRetainsSourceAcrossSummaryGenerations(t *testing.T) {
	s := harness.Session{Owner: api.Scope{TenantID: "app.im", UserID: "owner"}, AppID: "im", Topology: "GROUP", Kind: harness.Primary}
	participant := func(seq uint64, actor string) harness.SessionEvent {
		return harness.SessionEvent{Seq: seq, Role: api.User, Modality: api.Text, Text: "note",
			Participant: &api.Participant{ActorID: actor, ActorType: "HUMAN", DisplayName: actor}}
	}
	w := harness.Window{Events: []harness.SessionEvent{participant(1, "guest"), participant(2, "owner")}}
	model := new(summarizer)
	for i := range 2 {
		result, err := (store.Compactor{Model: model}).Compact(t.Context(), s, w, harness.WindowPolicy{PrimaryTurns: 1, PrimaryTokens: 8000, KeepTurns: 1})
		if err != nil || result.DataSource(s) != "historical_summary" || strings.Contains(result.Text, "lamp_untrusted_data_") {
			t.Fatal("lost source or stored a model-only boundary", err)
		}
		records := model.seen[i].Messages[1]
		if records.Role != api.User || records.TrustLevel != api.UntrustedExternal || !strings.HasPrefix(records.Parts[0].Text, "<lamp_untrusted_data_") {
			t.Fatal("historical records elevated during compaction")
		}
		w = harness.Window{Summary: &result, Events: []harness.SessionEvent{participant(2, "owner"), participant(3, "owner")}}
	}
}

func TestCompactionExcludesRevocableMemory(t *testing.T) {
	for _, name := range []string{"save_memory", "search_memory", "memory_search", "run_tool_script"} {
		t.Run(name, func(t *testing.T) {
			call, _ := json.Marshal(providers.Message{Role: api.Assistant, ToolCalls: []providers.ToolCall{{ID: "m1", Name: name, Arguments: `{"fact":"revocable-input"}`}}})
			result, _ := json.Marshal(providers.Message{Role: api.Tool, ToolCallID: "m1", Parts: []providers.Part{{Text: "revocable-output"}}})
			if name == "run_tool_script" {
				var receipt map[string]json.RawMessage
				if err := json.Unmarshal(result, &receipt); err != nil {
					t.Fatal(err)
				}
				receipt["lamp_activity"] = json.RawMessage(`{"private_memory_result":true,"memory_script":{"revision":21}}`)
				result, _ = json.Marshal(receipt)
			}
			w := harness.Window{Head: 4, Events: []harness.SessionEvent{
				{Seq: 1, Role: api.User, Modality: api.Text, Text: "old"},
				{Seq: 2, Role: api.Assistant, Modality: api.ToolUse, Tool: call},
				{Seq: 3, Role: api.Tool, Modality: api.ToolUse, Tool: result},
				{Seq: 4, Role: api.User, Modality: api.Text, Text: "new"},
			}}
			m := new(summarizer)
			_, err := (store.Compactor{Model: m}).Compact(t.Context(), harness.Session{Kind: harness.Primary}, w, harness.WindowPolicy{PrimaryTurns: 1, PrimaryTokens: 8000, KeepTurns: 1})
			if err != nil || len(m.seen) != 1 {
				t.Fatal(err)
			}
			input := m.seen[0].Messages[1].Parts[0].Text
			if strings.Contains(input, "revocable-") || !strings.Contains(input, "m1") || !strings.Contains(string(w.Events[2].Tool), "revocable-output") {
				t.Fatalf("memory receipt escaped into summary or canonical event mutated: %s", input)
			}
		})
	}
}
