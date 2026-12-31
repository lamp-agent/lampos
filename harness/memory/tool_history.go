package memory

import (
	"bytes"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

// PrivateTool is the complete set of built-ins that can carry a saved fact.
func PrivateTool(name string) bool {
	return name == "search_memory" || name == "memory_search" || name == "save_memory"
}

// Keep the tool identity for progress and receipt pairing. The only trusted
// path from a fact to its answer is the current, owner-authorized lookup.
const PrivateResult = `{"status":"PRIVATE_MEMORY"}`

type callKey struct{ session, source, batch, call string }

// ToolHistory belongs to one ordered public page. A modern result identifies
// its own provenance even when the proposal fell on the previous page. For
// older batches without that marker we can also pair a local proposal.
type ToolHistory map[callKey]bool

func (h ToolHistory) Project(e harness.SessionEvent) json.RawMessage {
	if e.Modality != api.ToolUse || len(e.Tool) == 0 {
		return e.Tool
	}
	var payload struct {
		Batch      string `json:"lamp_batch_id"`
		ToolCallID string
		ToolCalls  []struct{ ID, Name string }
		Activity   struct {
			VerifiedTool string `json:"verified_tool"`
			Private      bool   `json:"private_memory_result"`
		} `json:"lamp_activity"`
	}
	if json.Unmarshal(e.Tool, &payload) != nil {
		return nil
	}
	key := callKey{e.SessionID, e.SourceSessionID, payload.Batch, payload.ToolCallID}
	var raw map[string]json.RawMessage
	switch e.Role {
	case api.Assistant:
		var calls []map[string]json.RawMessage
		for i, c := range payload.ToolCalls {
			key.call = c.ID
			// A script can compute an inner tool name. Never try to infer its
			// access by parsing JavaScript or matching the returned text.
			private := PrivateTool(c.Name)
			if h != nil {
				h[key] = private
			}
			if !private && c.Name != "run_tool_script" {
				continue
			}
			if raw == nil {
				if json.Unmarshal(e.Tool, &raw) != nil || json.Unmarshal(raw["ToolCalls"], &calls) != nil || len(calls) != len(payload.ToolCalls) {
					return nil
				}
			}
			calls[i]["Arguments"] = json.RawMessage(`"{}"`)
		}
		if raw != nil {
			raw["ToolCalls"], _ = json.Marshal(calls)
		}
	case api.Tool:
		paired := h[key]
		delete(h, key)
		if !paired && !payload.Activity.Private && !PrivateTool(payload.Activity.VerifiedTool) {
			return e.Tool
		}
		if json.Unmarshal(e.Tool, &raw) != nil {
			return nil
		}
		raw["Parts"], _ = json.Marshal([]map[string]string{{"Text": PrivateResult}})
		var metadata map[string]json.RawMessage
		if json.Unmarshal(raw["lamp_activity"], &metadata) == nil {
			delete(metadata, "memory_script")
			delete(metadata, "private_memory_result")
			if len(metadata) > 0 {
				raw["lamp_activity"], _ = json.Marshal(metadata)
			} else {
				delete(raw, "lamp_activity")
			}
		}
	}
	if raw == nil {
		return e.Tool
	}
	out, _ := json.Marshal(raw)
	return out
}

// Pre-tracking run journals can still contain inline results. Never forward
// a stored memory search through the raw or neutral resumable stream.
func PublicJournal(data json.RawMessage) json.RawMessage {
	if !bytes.Contains(data, []byte("memory")) {
		return data
	}
	var header struct {
		Name string `json:"tool_name"`
	}
	if json.Unmarshal(data, &header) != nil {
		return nil
	}
	if !PrivateTool(header.Name) {
		return data
	}
	var raw map[string]json.RawMessage
	if json.Unmarshal(data, &raw) != nil {
		return nil
	}
	raw["result"] = json.RawMessage(PrivateResult)
	delete(raw, "output_artifact")
	out, _ := json.Marshal(raw)
	return out
}
