package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"path"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

// Each computer operation is a separate grant and runs on the owner's desktop.
type operationalTools struct {
	web        *webTools
	hands      *handsAdapter
	connectors *connectorTools
}

func (clockTools) SideEffect(ctx context.Context, owner api.Scope, name string) (api.SideEffectClass, error) {
	return (operationalTools{}).SideEffect(ctx, owner, name)
}

// This is the synchronous Invoke path. The durable driver's separately
// authenticated AttachOrStartJob path can deduplicate changes to the desktop.
func (o operationalTools) SideEffect(ctx context.Context, owner api.Scope, name string) (api.SideEffectClass, error) {
	if err := ctx.Err(); err != nil {
		return api.ExternalMutation, err
	}
	if err := owner.Validate(); err != nil {
		return api.ExternalMutation, err
	}
	if name == "current_time" || o.web.enabled(name) {
		return api.ReadOnly, nil
	}
	if tool, ok := o.connectors.lookup(name); ok {
		return tool.effect, nil
	}
	if _, ok := computerTools[name]; !ok || o.hands == nil {
		return api.ExternalMutation, api.ErrForbidden
	}
	switch name {
	case "expose_port":
		return api.Idempotent, nil
	case "list_ports":
		return api.ReadOnly, nil
	case "computer_browser_snapshot", "computer_browser_screenshot", "computer_browser_extract", "computer_desktop_snapshot":
		return api.ReadOnly, nil
	default:
		return api.ExternalMutation, nil
	}
}

type computerTool struct {
	action      string
	description string
	schema      string
}

const browserTargetProperties = `"ref":{"type":"string","pattern":"^@e[1-9][0-9]{0,3}$"},"selector":{"type":"string","description":"CSS selector or aria=Accessible Name.","minLength":1,"maxLength":2048},"x":{"type":"number","minimum":0,"maximum":32768},"y":{"type":"number","minimum":0,"maximum":32768}`

func browserTargetSchema(extraProperties, required string) string {
	return `{"type":"object","properties":{` + browserTargetProperties + extraProperties +
		`},"required":[` + required + `],"oneOf":[{"required":["ref"]},{"required":["selector"]},{"required":["x","y"]}],"dependentRequired":{"x":["y"],"y":["x"]},"additionalProperties":false}`
}

var computerTools = map[string]computerTool{
	"list_ports":                  {"list_ports", "List the local web service ports available for private preview on your personal computer.", `{"type":"object","properties":{},"additionalProperties":false}`},
	"expose_port":                 {"expose_port", "Open a private live preview of a listening web server on your personal computer. Call this tool directly to display its preview pane.", `{"type":"object","properties":{"port":{"type":"integer","minimum":1024,"maximum":65535},"label":{"type":"string","minLength":1,"maxLength":128},"visibility":{"enum":["private"]}},"required":["port","label"],"additionalProperties":false}`},
	"computer_browser_navigate":   {"navigate", "Open an HTTP or HTTPS page in your personal computer's browser.", `{"type":"object","properties":{"url":{"type":"string","maxLength":4096}},"required":["url"],"additionalProperties":false}`},
	"computer_browser_snapshot":   {"snapshot", "Read the current browser's compact accessibility tree and element map. Use an @eN ref from the latest snapshot to target an element.", `{"type":"object","properties":{},"additionalProperties":false}`},
	"computer_browser_click":      {"click", "Click a latest snapshot ref, CSS or aria selector, or viewport point (x, y in CSS pixels).", browserTargetSchema("", "")},
	"computer_browser_type":       {"type", "Replace text at a latest snapshot ref, CSS or aria selector, or viewport point.", browserTargetSchema(`,"text":{"type":"string","maxLength":8192}`, `"text"`)},
	"computer_browser_select":     {"select", "Select an option by value in a dropdown targeted by ref, selector, or viewport point.", browserTargetSchema(`,"value":{"type":"string","minLength":1,"maxLength":8192}`, `"value"`)},
	"computer_browser_press":      {"press", "Press a navigation key at the target ref, selector, or viewport point.", browserTargetSchema(`,"key":{"enum":["Enter","Tab","Escape","ArrowDown","ArrowUp","ArrowLeft","ArrowRight","Space"]}`, `"key"`)},
	"computer_browser_hover":      {"hover", "Move the browser pointer to the target ref, selector, or viewport point.", browserTargetSchema("", "")},
	"computer_browser_scroll":     {"scroll", "Scroll at a ref, selector, or viewport point with a nonzero delta in CSS pixels.", browserTargetSchema(`,"delta_x":{"type":"number","minimum":-10000,"maximum":10000},"delta_y":{"type":"number","minimum":-10000,"maximum":10000}`, "")},
	"computer_browser_download":   {"download", "Activate a download link on the current page.", `{"type":"object","properties":{"selector":{"type":"string","minLength":1,"maxLength":2048}},"required":["selector"],"additionalProperties":false}`},
	"computer_browser_extract":    {"extract", "Read the visible text of a matching page element.", `{"type":"object","properties":{"selector":{"type":"string","minLength":1,"maxLength":2048}},"required":["selector"],"additionalProperties":false}`},
	"computer_terminal":           {"exec", "Inspect your personal computer's working directory. Run pwd, ls, whoami, or date. ls accepts one relative path.", `{"type":"object","properties":{"command":{"enum":["pwd","ls","whoami","date"]},"path":{"type":"string","maxLength":512}},"required":["command"],"additionalProperties":false}`},
	"computer_exec":               {"exec", "Run an executable and literal arguments inside your personal computer's workspace. For shell syntax, specify the shell as the executable.", `{"type":"object","properties":{"command":{"type":"string","minLength":1,"maxLength":4096},"args":{"type":"array","maxItems":128,"items":{"type":"string","maxLength":8192}}},"required":["command"],"additionalProperties":false}`},
	"computer_install":            {"install", "Install Python packages in the user's workspace. Pass package names or exact name==version specifications.", `{"type":"object","properties":{"args":{"type":"array","minItems":1,"maxItems":32,"items":{"type":"string","minLength":1,"maxLength":128}}},"required":["args"],"additionalProperties":false}`},
	"computer_browser_screenshot": {"screenshot", "Capture the current browser viewport. Set annotate_som to label elements with the refs from the latest snapshot.", `{"type":"object","properties":{"annotate_som":{"type":"boolean"}},"additionalProperties":false}`},
	"computer_desktop_snapshot":   {"desktop_snapshot", "Capture the entire desktop as a PNG. Optionally include accessibility, a coordinate grid, or widget labels. GUI actions use native screen pixels even if the image is scaled.", `{"type":"object","properties":{"width":{"type":"integer","minimum":1,"maximum":4096},"height":{"type":"integer","minimum":1,"maximum":4096},"include_accessibility":{"type":"boolean"},"annotate_grid":{"type":"boolean"},"annotate_som":{"type":"boolean"}},"additionalProperties":false}`},
	"computer_desktop_action":     {"desktop_action", "Control the desktop in native screen pixels. Drag takes x, y, to_x, to_y. Scroll takes nonzero detents and can move the pointer first. Type takes text. Hotkey takes lowercase keys with modifiers first. Wait takes duration_ms.", `{"type":"object","properties":{"action":{"enum":["click","double_click","right_click","move","drag","scroll","type","hotkey","wait"]},"x":{"type":"integer","minimum":0,"maximum":8191},"y":{"type":"integer","minimum":0,"maximum":8191},"to_x":{"type":"integer","minimum":0,"maximum":8191},"to_y":{"type":"integer","minimum":0,"maximum":8191},"delta_x":{"type":"integer","minimum":-20,"maximum":20},"delta_y":{"type":"integer","minimum":-20,"maximum":20},"text":{"type":"string","minLength":1,"maxLength":4096},"keys":{"type":"array","minItems":1,"maxItems":4,"items":{"type":"string","pattern":"^(ctrl|shift|alt|super|[a-z0-9]|f([1-9]|1[0-2])|enter|tab|escape|backspace|delete|home|end|page_up|page_down|left|right|up|down|space|insert)$"}},"duration_ms":{"type":"integer","minimum":1,"maximum":3000}},"required":["action"],"additionalProperties":false}`},
}

var orderedComputerTools = []string{
	"computer_browser_navigate", "computer_browser_snapshot", "computer_browser_click", "computer_browser_type",
	"computer_browser_select", "computer_browser_press", "computer_browser_download", "computer_browser_extract",
	"computer_browser_scroll", "computer_browser_hover", "computer_desktop_snapshot", "computer_desktop_action",
	"computer_terminal", "computer_exec", "computer_install", "computer_browser_screenshot",
	"expose_port", "list_ports",
}

func (o operationalTools) List(ctx context.Context, owner api.Scope) ([]providers.ToolDefinition, error) {
	defs, err := (clockTools{}).List(ctx, owner)
	if err != nil {
		return nil, err
	}
	defs = append(defs, o.web.definitions()...)
	for _, tool := range o.connectors.enabled() {
		defs = append(defs, tool.definition)
	}
	if o.hands == nil {
		return defs, nil
	}
	for _, name := range orderedComputerTools {
		if (name == "expose_port" || name == "list_ports") && !o.hands.signed {
			continue
		}
		tool := computerTools[name]
		defs = append(defs, providers.ToolDefinition{
			Name: name, Description: tool.description, Parameters: json.RawMessage(tool.schema),
			UntrustedOutput: hands.BrowserTool(name) || name == "computer_desktop_snapshot",
		})
	}
	return defs, nil
}

type desktopArguments struct {
	Command string `json:"command"`
	Path    string `json:"path"`
}

func desktopToolRequest(name, arguments string) (hands.DesktopRequest, error) {
	tool, ok := computerTools[name]
	if !ok {
		return hands.DesktopRequest{}, api.ErrForbidden
	}
	trimmed := strings.TrimSpace(arguments)
	if len(arguments) > 32<<10 || !strings.HasPrefix(trimmed, "{") {
		return hands.DesktopRequest{}, api.ErrInvalid
	}
	req := hands.DesktopRequest{Action: tool.action}
	reader := strings.NewReader(trimmed)
	switch name {
	case "computer_exec":
		var input struct {
			Command string   `json:"command"`
			Args    []string `json:"args"`
		}
		if decodeCallJSON(reader, &input) != nil || strings.TrimSpace(input.Command) == "" ||
			len(input.Command) > 4096 || strings.ContainsRune(input.Command, 0) || len(input.Args) > 128 {
			return req, api.ErrInvalid
		}
		for _, arg := range input.Args {
			if len(arg) > 8192 || strings.ContainsRune(arg, 0) {
				return req, api.ErrInvalid
			}
		}
		req.Command, req.Args = input.Command, input.Args
		return req, nil
	case "computer_install":
		var input struct {
			Args []string `json:"args"`
		}
		if decodeCallJSON(reader, &input) != nil || len(input.Args) < 1 || len(input.Args) > 32 {
			return req, api.ErrInvalid
		}
		for _, spec := range input.Args {
			if !hands.ValidPackageSpec(spec) {
				return req, api.ErrInvalid
			}
		}
		req.Args = input.Args
		return req, nil
	case "computer_browser_snapshot":
		if decodeCallJSON(reader, &struct{}{}) != nil {
			return req, api.ErrInvalid
		}
		return req, nil
	case "computer_browser_screenshot":
		var input struct {
			AnnotateSoM bool `json:"annotate_som"`
		}
		if decodeCallJSON(reader, &input) != nil {
			return req, api.ErrInvalid
		}
		req.AnnotateSoM = input.AnnotateSoM
		return req, nil
	case "computer_desktop_snapshot":
		var input hands.DesktopSnapshotOptions
		if decodeCallJSON(reader, &input) != nil || input.Validate() != nil {
			return req, api.ErrInvalid
		}
		req.DesktopSnapshot = &input
		return req, nil
	case "computer_desktop_action":
		var input hands.DesktopActionRequest
		if decodeCallJSON(reader, &input) != nil || input.Validate() != nil {
			return req, api.ErrInvalid
		}
		req.DesktopAction = &input
		return req, nil
	}
	switch req.Action {
	case "navigate":
		var input struct {
			URL string `json:"url"`
		}
		if decodeCallJSON(reader, &input) != nil {
			return req, api.ErrInvalid
		}
		u, err := url.Parse(input.URL)
		if err != nil || len(input.URL) > 4096 || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil {
			return req, api.ErrInvalid
		}
		req.URL = input.URL
	case "click", "type", "select", "press", "download", "extract", "hover", "scroll":
		var input struct {
			Selector string   `json:"selector"`
			Text     *string  `json:"text"`
			Value    *string  `json:"value"`
			Key      *string  `json:"key"`
			Ref      string   `json:"ref"`
			X        *float64 `json:"x"`
			Y        *float64 `json:"y"`
			DeltaX   *float64 `json:"delta_x"`
			DeltaY   *float64 `json:"delta_y"`
		}
		if decodeCallJSON(reader, &input) != nil || len(input.Selector) > 2048 || (req.Action == "type") != (input.Text != nil) ||
			(req.Action == "select") != (input.Value != nil) || (req.Action == "press") != (input.Key != nil) {
			return req, api.ErrInvalid
		}
		if req.Action != "scroll" && (input.DeltaX != nil || input.DeltaY != nil) ||
			(req.Action == "download" || req.Action == "extract") && (input.Ref != "" || input.X != nil || input.Y != nil) ||
			strings.TrimSpace(input.Selector) == "" && input.Ref == "" && input.X == nil && input.Y == nil {
			return req, api.ErrInvalid
		}
		req.Selector, req.Ref, req.X, req.Y = input.Selector, input.Ref, input.X, input.Y
		if input.DeltaX != nil {
			req.DeltaX = *input.DeltaX
		}
		if input.DeltaY != nil {
			req.DeltaY = *input.DeltaY
		}
		switch req.Action {
		case "type":
			req.Text = *input.Text
		case "select":
			req.Text = *input.Value
			if req.Text == "" {
				return req, api.ErrInvalid
			}
		case "press":
			req.Text = *input.Key
			if !browserflow.ValidKey(req.Text) {
				return req, api.ErrInvalid
			}
		}
		if len(req.Text) > 8192 || strings.ContainsRune(req.Text, 0) || req.ValidateBrowserTarget() != nil {
			return req, api.ErrInvalid
		}
	case "exec":
		var input desktopArguments
		if decodeCallJSON(reader, &input) != nil {
			return req, api.ErrInvalid
		}
		req.Command = input.Command
		switch input.Command {
		case "pwd", "whoami", "date":
			if input.Path != "" {
				return req, api.ErrInvalid
			}
		case "ls":
			if input.Path != "" {
				p := path.Clean(input.Path)
				if len(p) > 512 || path.IsAbs(p) || p == ".." || strings.HasPrefix(p, "../") || strings.ContainsAny(p, "\x00\\") {
					return req, api.ErrInvalid
				}
				req.Args = []string{"--", p}
			}
		default:
			return req, api.ErrForbidden
		}
	}
	return req, nil
}

func (o operationalTools) Invoke(ctx context.Context, owner api.Scope, call providers.ToolCall) (json.RawMessage, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	if o.web.enabled(call.Name) {
		return o.web.invoke(ctx, owner, call)
	}
	if tool, ok := o.connectors.lookup(call.Name); ok {
		return o.connectors.invoke(ctx, owner, tool, call.Arguments)
	}
	if call.Name == "current_time" {
		return (clockTools{}).Invoke(ctx, owner, call)
	}
	if o.hands == nil {
		return nil, fmt.Errorf("%w: computer tool unavailable", api.ErrForbidden)
	}
	if call.Name == "expose_port" || call.Name == "list_ports" {
		return o.previewPorts(ctx, owner, call)
	}
	req, err := desktopToolRequest(call.Name, call.Arguments)
	if err != nil {
		return nil, err
	}
	result, err := o.hands.desktop(ctx, owner, req)
	if err != nil {
		return nil, err
	}
	if req.Action == "screenshot" {
		return checkedScreenshot(result.Data)
	}
	if hands.IsDesktopGUIAction(req.Action) {
		if err := req.ValidateDesktopGUIResult(result.Data); err != nil {
			return nil, err
		}
		return result.Data, nil
	}
	if result.Result != nil {
		return json.Marshal(result.Result)
	}
	if len(result.Data) != 0 {
		return result.Data, nil
	}
	return json.Marshal(map[string]string{"state": result.State})
}

func (o operationalTools) previewPorts(ctx context.Context, owner api.Scope, call providers.ToolCall) (json.RawMessage, error) {
	if !o.hands.signed || api.ToolIdempotencyKeyFromContext(ctx) == "" {
		return nil, api.ErrForbidden
	}
	session, err := executionSession(ctx, owner, "")
	if err != nil {
		return nil, err
	}
	_, bound, err := identity.PassportFromContext(ctx)
	if err != nil || bound != session.ID {
		return nil, api.ErrForbidden
	}
	var input struct {
		Port       int    `json:"port"`
		Label      string `json:"label"`
		Visibility string `json:"visibility"`
	}
	if call.Name == "expose_port" {
		if err := decodeCallJSON(strings.NewReader(call.Arguments), &input); err != nil || !hands.ValidPreviewPort(input.Port) || !hands.ValidPreviewLabel(input.Label) || input.Visibility != "" && input.Visibility != "private" {
			return nil, api.ErrInvalid
		}
	} else if err := decodeCallJSON(strings.NewReader(call.Arguments), &struct{}{}); err != nil {
		return nil, api.ErrInvalid
	}
	if err = pinPersonalComputer(ctx, owner); err != nil {
		return nil, err
	}
	client, err := o.hands.forOwner(owner)
	if err != nil {
		return nil, err
	}
	found, err := client.PreviewPorts(ctx, owner, session.ID, input.Port)
	if err != nil {
		return nil, err
	}
	if found.SandboxID != hands.OwnerKey(owner) {
		return nil, api.ErrForbidden
	}
	if call.Name == "list_ports" {
		return json.Marshal(struct {
			Ports []int `json:"ports"`
		}{found.Ports})
	}
	if !slices.Contains(found.Ports, input.Port) {
		return nil, fmt.Errorf("%w: requested port is not listening", api.ErrInvalid)
	}
	return json.Marshal(hands.PreviewReceipt{SandboxID: found.SandboxID, Port: input.Port, Label: input.Label, Visibility: "private"})
}

// The Hands browser helper caps its JSON stdout at 2 MiB. Decode only the PNG
// header to validate its dimensions before the shared tool-output artifact path.
func checkedScreenshot(raw json.RawMessage) (json.RawMessage, error) {
	if len(raw) > 2<<20 {
		return nil, fmt.Errorf("%w: screenshot exceeds size limit", api.ErrInvalid)
	}
	var frame struct {
		MIME string `json:"mime_type"`
		Data string `json:"data"`
	}
	if err := decodeCallJSON(bytes.NewReader(raw), &frame); err != nil || frame.MIME != "image/png" {
		return nil, fmt.Errorf("%w: invalid screenshot result", api.ErrInvalid)
	}
	data, err := base64.StdEncoding.Strict().DecodeString(frame.Data)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid screenshot encoding", api.ErrInvalid)
	}
	if _, err = boundary.InspectAndSanitize(bytes.NewReader(data), boundary.Policy{MaxBytes: 2 << 20, MaxWidth: 8192, MaxHeight: 8192, MaxPixels: 8192 * 8192, AllowedMIME: []string{"image/png"}}); err != nil {
		return nil, fmt.Errorf("%w: invalid screenshot dimensions", api.ErrInvalid)
	}
	return raw, nil
}

var _ harness.ToolRegistry = operationalTools{}

// Catalog keeps authorized web schemas directly available in both model drivers.
func (o operationalTools) Catalog(ctx context.Context, owner api.Scope) ([]tools.Descriptor, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	var out []tools.Descriptor
	for _, def := range o.web.definitions() {
		out = append(out, tools.Descriptor{Name: def.Name, Summary: def.Description, AlwaysLoaded: true})
	}
	for _, tool := range o.connectors.enabled() {
		out = append(out, tools.Descriptor{Name: tool.definition.Name, Summary: tool.definition.Description, SideEffectClass: tool.effect})
	}
	return out, ctx.Err()
}
