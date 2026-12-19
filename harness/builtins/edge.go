package builtins

import (
	"encoding/json"

	"github.com/lamp-agent/lampos/providers"
)

const edgePathSchema = `{"type":"object","properties":{"path":{"type":"string","minLength":1,"maxLength":1024}},"required":["path"],"additionalProperties":false}`

// EdgeDefinitions returns the paired workspace tools in model-facing order.
func EdgeDefinitions() []providers.ToolDefinition {
	return []providers.ToolDefinition{
		{Name: "edge_list_files", Description: "List a paired workspace directory. Use . for the root.", Parameters: json.RawMessage(edgePathSchema), UntrustedOutput: true},
		{Name: "edge_read_file", Description: "Read up to 256 KiB from a relative workspace path.", Parameters: json.RawMessage(edgePathSchema), UntrustedOutput: true},
		{Name: "edge_write_file", Description: "Atomically replace or create a workspace file with UTF-8 content. The device checkpoints the file before the edit.", Parameters: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string","minLength":1,"maxLength":1024},"content":{"type":"string","maxLength":2097152}},"required":["path","content"],"additionalProperties":false}`), UntrustedOutput: true},
		{Name: "edge_delete_file", Description: "Delete one workspace file after a device safety checkpoint.", Parameters: json.RawMessage(edgePathSchema), UntrustedOutput: true},
		{Name: "edge_exec_command", Description: "Request human approval to run an executable with this exact argument vector on the paired device. Use . for the workspace root.", Parameters: json.RawMessage(`{"type":"object","properties":{"argv":{"type":"array","minItems":1,"maxItems":256,"items":{"type":"string"}},"cwd":{"type":"string","minLength":1,"maxLength":1024},"timeout_seconds":{"type":"integer","minimum":1,"maximum":300}},"required":["argv","cwd"],"additionalProperties":false}`), UntrustedOutput: true},
		{Name: "edge_expose_port", Description: "Open a private preview of an allowed loopback HTTP service on the paired device.", Parameters: json.RawMessage(`{"type":"object","properties":{"port":{"type":"integer","minimum":1024,"maximum":65535},"label":{"type":"string","minLength":1,"maxLength":128}},"required":["port"],"additionalProperties":false}`)},
	}
}
