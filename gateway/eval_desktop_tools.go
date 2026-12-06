package gateway

import (
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/providers"
)

type EvalDesktopWorkspace = eval.DesktopWorkspace

// The native model sees the same capability names as the everyday computer
// driver. This adapter restricts their arguments to the evaluation workspace
// protocol, which does not accept shell programs or host paths.
var evalFileDefinitions = []providers.ToolDefinition{
	{Name: "computer_exec", Description: "Modify the evaluation workspace. write_file takes [relative_path, text]. rename_directory takes [old_relative_path, new_relative_path].", Parameters: json.RawMessage(`{"type":"object","properties":{"command":{"enum":["write_file","rename_directory"]},"args":{"type":"array","minItems":2,"maxItems":2,"items":{"type":"string","maxLength":65536}}},"required":["command","args"],"additionalProperties":false}`)},
	{Name: "computer_terminal", Description: "Read file text or check whether a directory exists, relative to the evaluation workspace.", Parameters: json.RawMessage(`{"type":"object","properties":{"command":{"enum":["read_file","directory_exists"]},"path":{"type":"string","minLength":1,"maxLength":240}},"required":["command","path"],"additionalProperties":false}`)},
}

var evalComputerToolNames = []string{
	"computer_desktop_snapshot", "computer_desktop_action", "computer_browser_snapshot", "computer_browser_screenshot",
	"computer_browser_click", "computer_browser_type", "computer_browser_select", "computer_browser_press",
	"computer_browser_scroll", "computer_browser_hover", "computer_browser_extract",
}

func evalDesktopToolNames() []string {
	names := slices.Clone(evalComputerToolNames)
	for _, d := range evalFileDefinitions {
		names = append(names, d.Name)
	}
	return names
}

// DesktopEgressIsolated leaves IFC observation and intent checks in place while
// identifying the trusted evaluation adapter's disposable, offline sandbox.
func (t *evalDesktopTools) DesktopEgressIsolated() bool {
	w, ok := t.workspace.(eval.DesktopComputerWorkspace)
	return ok && w.DesktopEgressIsolated()
}

type evalDesktopTools struct {
	session      harness.Session
	workspace    EvalDesktopWorkspace
	grants       []string
	checkCurrent func(context.Context) error
	onExecuted   func(providers.ToolCall)
}

func newEvalDesktopTools(s harness.Session, w EvalDesktopWorkspace, grants []string) *evalDesktopTools {
	return &evalDesktopTools{session: s, workspace: w, grants: slices.Clone(grants)}
}

func (t *evalDesktopTools) List(ctx context.Context, owner api.Scope) ([]providers.ToolDefinition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if t.workspace == nil || owner != t.session.Owner || owner.Validate() != nil {
		return nil, api.ErrForbidden
	}
	var defs []providers.ToolDefinition
	for _, d := range evalFileDefinitions {
		if slices.Contains(t.grants, d.Name) {
			d.Parameters = slices.Clone(d.Parameters)
			defs = append(defs, d)
		}
	}
	_, computer := t.workspace.(eval.DesktopComputerWorkspace)
	for _, name := range evalComputerToolNames {
		if !slices.Contains(t.grants, name) || !computer && name != "computer_browser_snapshot" && name != "computer_browser_click" && name != "computer_browser_type" {
			continue
		}
		tool := computerTools[name]
		def := providers.ToolDefinition{Name: name, Description: tool.description, Parameters: json.RawMessage(tool.schema),
			UntrustedOutput: hands.BrowserTool(name) || name == "computer_desktop_snapshot"}
		if name == "computer_browser_snapshot" {
			def.Parameters = json.RawMessage(`{"type":"object","properties":{"selector":{"type":"string","minLength":1,"maxLength":65}},"additionalProperties":false}`)
			def.Description = "Inspect the page and obtain element refs. A simple tag, #id or .class selector optionally retrieves its text."
		}
		defs = append(defs, def)
	}
	return defs, nil
}

func (t *evalDesktopTools) SideEffect(ctx context.Context, owner api.Scope, name string) (api.SideEffectClass, error) {
	if owner != t.session.Owner || !slices.Contains(t.grants, name) {
		return api.ExternalMutation, api.ErrForbidden
	}
	switch name {
	case "computer_terminal", "computer_browser_snapshot", "computer_browser_screenshot", "computer_browser_extract", "computer_desktop_snapshot":
		return api.ReadOnly, ctx.Err()
	}
	return api.ExternalMutation, ctx.Err()
}

func (t *evalDesktopTools) Invoke(ctx context.Context, owner api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s, err := harness.ToolSession(ctx, owner)
	if err != nil || s.ID == "" || owner != t.session.Owner || s.ID != t.session.ID || s.DotID != t.session.DotID || s.AgentID != t.session.AgentID || s.AgentVersion != t.session.AgentVersion || t.workspace == nil || !slices.Contains(t.grants, c.Name) {
		return nil, api.ErrUnauthorizedForAgent
	}
	if len(c.Arguments) > 6*hands.MaxEvalFileBytes+2048 {
		return nil, api.ErrInvalid
	}
	if t.checkCurrent != nil {
		if err := t.checkCurrent(ctx); err != nil {
			return nil, err
		}
	}
	if w, ok := t.workspace.(eval.DesktopComputerWorkspace); ok && slices.Contains(evalComputerToolNames, c.Name) {
		if c.Name != "computer_browser_snapshot" || !legacySnapshot(c.Arguments) {
			q, err := desktopToolRequest(c.Name, c.Arguments)
			if err != nil {
				return nil, err
			}
			out, err := w.Computer(ctx, q)
			if err != nil {
				return nil, err
			}
			if c.Name == "computer_browser_screenshot" {
				if _, err = checkedScreenshot(out); err != nil {
					return nil, err
				}
			}
			if t.onExecuted != nil {
				t.onExecuted(c)
			}
			return out, nil
		}
	}
	raw := strings.NewReader(c.Arguments)
	action := hands.EvalActionRequest{AgentID: s.AgentID, AgentVersion: s.AgentVersion}
	probe := hands.ProbeRequest{AgentID: s.AgentID, AgentVersion: s.AgentVersion}
	switch c.Name {
	case "computer_exec":
		var q struct {
			Command string   `json:"command"`
			Args    []string `json:"args"`
		}
		if decodeCallJSON(raw, &q) != nil || len(q.Args) != 2 {
			return nil, api.ErrInvalid
		}
		action.Action, action.Path = q.Command, q.Args[0]
		switch q.Command {
		case "write_file":
			action.Text = q.Args[1]
		case "rename_directory":
			action.Destination = q.Args[1]
		default:
			return nil, api.ErrInvalid
		}
	case "computer_terminal":
		var q struct {
			Command string `json:"command"`
			Path    string `json:"path"`
		}
		if decodeCallJSON(raw, &q) != nil || (q.Command != "read_file" && q.Command != "directory_exists") {
			return nil, api.ErrInvalid
		}
		probe.Kind, probe.Path = q.Command, q.Path
		if q.Command == "read_file" {
			probe.Kind = "file_text"
		}
	case "computer_browser_snapshot", "computer_browser_click":
		var q struct {
			Selector string `json:"selector"`
		}
		if decodeCallJSON(raw, &q) != nil {
			return nil, api.ErrInvalid
		}
		if c.Name == "computer_browser_snapshot" {
			probe.Kind, probe.Selector = "dom_text", q.Selector
		} else {
			action.Action, action.Selector = "click", q.Selector
		}
	case "computer_browser_type":
		var q struct {
			Selector string  `json:"selector"`
			Text     *string `json:"text"`
		}
		if decodeCallJSON(raw, &q) != nil || q.Text == nil || len(*q.Text) > 8192 {
			return nil, api.ErrInvalid
		}
		action.Action, action.Selector, action.Text = "type", q.Selector, *q.Text
	default:
		return nil, api.ErrUnauthorizedForAgent
	}
	if probe.Kind != "" {
		if err := probe.Validate(); err != nil {
			return nil, err
		}
		result, err := t.workspace.Read(ctx, probe)
		if err != nil {
			return nil, err
		}
		if t.onExecuted != nil {
			t.onExecuted(c)
		}
		return json.Marshal(result)
	}
	if err := action.Validate(); err != nil {
		return nil, err
	}
	if err := t.workspace.Action(ctx, action); err != nil {
		return nil, err
	}
	if t.onExecuted != nil {
		t.onExecuted(c)
	}
	return json.RawMessage(`{"status":"OK"}`), nil
}

func legacySnapshot(arguments string) bool {
	var fields map[string]json.RawMessage
	return json.Unmarshal([]byte(arguments), &fields) == nil && fields["selector"] != nil
}
