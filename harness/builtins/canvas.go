package builtins

import (
	"encoding/json"
	"fmt"

	wire "github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness/canvas"
	"github.com/lamp-agent/lampos/providers"
)

// CanvasTools returns definitions for creating, reading and editing canvases.
func CanvasTools() []providers.ToolDefinition {
	return []providers.ToolDefinition{
		{Name: "canvas_create", Description: "Create an editable document for this conversation. Return its canvas tag to the user.", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["title","kind","content"],"properties":{"title":{"type":"string"},"kind":{"type":"string","enum":["markdown","code","html","mermaid","svg"]},"language":{"type":"string"},"content":{"type":"string"}}}`)},
		{Name: "canvas_read", Description: "Read an editable document in this conversation. Omit revision to read the latest version.", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["canvas_id"],"properties":{"canvas_id":{"type":"string"},"revision":{"type":"integer","minimum":1}}}`)},
		{Name: "canvas_patch", Description: "Apply ordered edits to one base revision. Use unique exact text or inclusive one-based line ranges. On conflict read the latest revision before retrying.", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["canvas_id","base_revision","operations"],"properties":{"canvas_id":{"type":"string"},"base_revision":{"type":"integer","minimum":1},"patch_summary":{"type":"string"},"operations":{"type":"array","minItems":1,"maxItems":32,"items":{"oneOf":[{"type":"object","additionalProperties":false,"required":["old_str","new_str"],"properties":{"type":{"const":"search_replace"},"old_str":{"type":"string"},"new_str":{"type":"string"}}},{"type":"object","additionalProperties":false,"required":["start_line","end_line","replacement"],"properties":{"type":{"const":"line_range"},"start_line":{"type":"integer","minimum":1},"end_line":{"type":"integer","minimum":1},"replacement":{"type":"string"}}}]}}}}`)},
	}
}

// IsCanvasTool identifies tools dispatched against the session canvas store.
func IsCanvasTool(name string) bool {
	return name == "canvas_create" || name == "canvas_read" || name == "canvas_patch"
}

// SelectionContext verifies the selection against its visible revision and
// renders it alongside the current canvas metadata.
func SelectionContext(current, selected wire.Document, selection wire.Selection) (string, error) {
	numbered, err := canvas.SelectionContext(selected, selection)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("Active canvas title=%q language=%q current_revision=%d.\n%s", current.Title, current.Language, current.CurrentRevision, numbered), nil
}
