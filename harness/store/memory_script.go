package store

import (
	"bytes"
	"encoding/json"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/providers"
)

// ScriptMemory records a host-observed nested read. The revision is absent
// for an empty search or a reader without versioned results.
type ScriptMemory struct {
	Revision *uint64 `json:"revision,omitempty"`
}

// MaskMemoryScripts handles scripts that transform a saved fact into a
// different shape. Only the host knows their dependencies. A summary can
// never retain them. An active step may keep a still-authorized result.
// Preserve the immutable events and the original batch and call identities.
func MaskMemoryScripts(events []harness.SessionEvent, keep func(harness.SessionEvent, ScriptMemory) bool) []harness.SessionEvent {
	out := events
	copied := false
	proposal := -1
	for i, e := range events {
		if e.Modality != api.ToolUse {
			continue
		}
		if e.Role == api.Assistant {
			proposal = i
			continue
		}
		if e.Role != api.Tool || !bytes.Contains(e.Tool, []byte(`"memory_script"`)) {
			continue
		}
		var receipt struct {
			ToolCallID string
			Batch      string `json:"lamp_batch_id"`
			Activity   struct {
				Script *ScriptMemory `json:"memory_script"`
			} `json:"lamp_activity"`
		}
		if json.Unmarshal(e.Tool, &receipt) != nil || receipt.Activity.Script == nil || (keep != nil && keep(e, *receipt.Activity.Script)) {
			continue
		}
		if !copied {
			out = slices.Clone(events)
			copied = true
		}
		var result map[string]json.RawMessage
		if json.Unmarshal(e.Tool, &result) != nil {
			continue
		}
		result["Parts"], _ = json.Marshal([]providers.Part{{Text: "Script result expired. Search memory for current evidence."}})
		out[i].Tool, _ = json.Marshal(result)
		if proposal < 0 || out[proposal].SourceSessionID != e.SourceSessionID || out[proposal].SessionID != e.SessionID {
			continue
		}
		var call struct {
			Batch     string `json:"lamp_batch_id"`
			ToolCalls []providers.ToolCall
		}
		if json.Unmarshal(out[proposal].Tool, &call) != nil || call.Batch != receipt.Batch {
			continue
		}
		for j, c := range call.ToolCalls {
			if c.Name != "run_tool_script" || c.ID != receipt.ToolCallID {
				continue
			}
			call.ToolCalls[j].Arguments = "{}"
			var batch map[string]json.RawMessage
			if json.Unmarshal(out[proposal].Tool, &batch) == nil {
				batch["ToolCalls"], _ = json.Marshal(call.ToolCalls)
				out[proposal].Tool, _ = json.Marshal(batch)
			}
			break
		}
	}
	return out
}
