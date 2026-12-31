package mutator

import (
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/providers"
)

// Keep the architect input bounded even when many tools have generated
// examples. Never truncate advice and then allow the omitted part to be
// overwritten. An empty value authorizes an addition, never a deletion.
func editableTools(base blueprint, generated map[string]string) map[string]string {
	const totalBytes = 16 << 10
	remaining := totalBytes
	out := make(map[string]string)
	for _, tool := range base.RemoteTools {
		if !base.grants(tool.Name) {
			continue
		}
		text := generated[tool.Name]
		if text != "" {
			prefix, found := strings.CutSuffix(tool.Description, "\n"+text)
			if !found || strings.TrimSpace(prefix) == "" || !textOK(text, 4096) || len(text) > remaining {
				continue
			}
		}
		out[tool.Name] = text
		remaining -= len(text)
	}
	return out
}

func toolGuidance(next map[string]json.RawMessage, b blueprint, change patch, generated map[string]string) (bytesAdded, tokensAdded int, reason string) {
	modified := len(change.Tools) + len(change.ToolSections)
	var tools []map[string]json.RawMessage
	if modified == 0 || json.Unmarshal(next["remote_tools"], &tools) != nil || len(tools) != len(b.RemoteTools) {
		return 0, 0, "remote_tool_not_allowed"
	}
	editable := editableTools(b, generated)
	applied := 0
	for i, t := range b.RemoteTools {
		text, appendText := change.Tools[t.Name]
		section, replace := change.ToolSections[t.Name]
		if !appendText && !replace {
			continue
		}
		current, granted := editable[t.Name]
		if !granted {
			return 0, 0, "remote_tool_not_allowed"
		}
		if replace {
			if section == nil || (*section != "" && (!textOK(*section, 2048) || *section != strings.TrimSpace(*section))) {
				return 0, 0, "invalid_tool_guidance"
			}
			text = *section
			if text == current {
				return 0, 0, "unchanged_tool_guidance"
			}
		} else {
			if current != "" || !textOK(text, 2048) {
				return 0, 0, "invalid_tool_guidance"
			}
			text = strings.TrimSpace(text)
		}
		description := t.Description
		if current != "" {
			// editableTools has verified this exact suffix and its prefix.
			description = strings.TrimSuffix(description, "\n"+current)
		}
		if text != "" {
			description += "\n" + text
		}
		if len(description) > 4096 {
			return 0, 0, "tool_description_too_long"
		}
		tools[i]["description"], _ = json.Marshal(description)
		applied++
		// Shortening one tool must never buy growth for a different tool.
		bytesAdded += max(0, len(description)-len(t.Description))
		tokensAdded += max(0, providers.EstimateTextTokens(description)-providers.EstimateTextTokens(t.Description))
	}
	if applied != modified {
		return 0, 0, "remote_tool_not_allowed"
	}
	next["remote_tools"], _ = json.Marshal(tools)
	return bytesAdded, tokensAdded, ""
}
