package gateway

import (
	"context"
	"encoding/json"
	"time"

	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// EvalFrame uses the same presentation projection as the live session stream.
func EvalFrame(frame store.RunEvent) (string, json.RawMessage) { return neutralEvent(frame) }

// EvalRunScopes derives the passport ceiling from a resolved trial profile.
func EvalRunScopes(profile engine.HarnessProfile) []string { return runScopes(profile) }

// MeterChat measures a role-specific provider in the current trial.
func (e *EvalTrial) MeterChat(client providers.ChatProvider, role providers.Role) providers.ChatProvider {
	return &meteredEvalChat{client: client, episode: e, role: role}
}

// EvalDesktopTool returns fresh schema bytes for a tool from the production catalog.
func EvalDesktopTool(name string) providers.ToolDefinition {
	tool := computerTools[name]
	return providers.ToolDefinition{Name: name, Description: tool.description, Parameters: json.RawMessage(tool.schema),
		UntrustedOutput: hands.BrowserTool(name) || name == "computer_desktop_snapshot"}
}

// EvalDesktopCall applies the ordinary argument and screenshot checks to
// a call already authorized for a trial's isolated desktop.
func EvalDesktopCall(ctx context.Context, workspace eval.DesktopComputerWorkspace, call providers.ToolCall) (json.RawMessage, error) {
	q, err := desktopToolRequest(call.Name, call.Arguments)
	if err != nil {
		return nil, err
	}
	out, err := workspace.Computer(ctx, q)
	if err != nil {
		return nil, err
	}
	if call.Name == "computer_browser_screenshot" {
		if _, err = checkedScreenshot(out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// VideoIngress uses the live frame sampler with an episode-local clock.
func (e *EvalTrial) VideoIngress(id string, now func() time.Time) func(context.Context, providers.RealtimeEvent) (providers.RealtimeEvent, bool, error) {
	media := newCallMedia(e.Owner, e.Session.ID, id, providers.Video, false, nil)
	media.now = now
	return media.Input
}
