package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/benchmarks/adapters/osworld"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/providers"
)

// The offline actor emits ordinary tool calls. Only the harness has access to
// the prepared workspace. The grading probes never enter its messages.
type osworldFixtureChat struct{}

func (osworldFixtureChat) Complete(ctx context.Context, r providers.ChatRequest) (providers.ChatResult, error) {
	if err := ctx.Err(); err != nil {
		return providers.ChatResult{}, err
	}
	if len(r.Messages) == 0 {
		return providers.ChatResult{}, api.ErrInvalid
	}
	last := r.Messages[len(r.Messages)-1]
	if last.Role == api.Tool {
		return providers.ChatResult{Message: textMessage(api.Assistant, "Completed the workspace operation."), FinishReason: "stop"}, nil
	}
	if last.Role != api.User || len(last.Parts) != 1 {
		return providers.ChatResult{}, api.ErrInvalid
	}
	var task eval.DesktopTask
	if err := json.Unmarshal([]byte(last.Parts[0].Text), &task); err != nil {
		return providers.ChatResult{}, err
	}
	q, err := osworld.FixtureAction(task.Instruction, task.Directories)
	if err != nil {
		return providers.ChatResult{}, err
	}
	var name string
	var args map[string]any
	switch q.Action {
	case "write_file":
		name = "computer_exec"
		args = map[string]any{"command": q.Action, "args": []string{q.Path, q.Text}}
	case "rename_directory":
		name = "computer_exec"
		args = map[string]any{"command": q.Action, "args": []string{q.Path, q.Destination}}
	case "type":
		name = "computer_browser_type"
		args = map[string]any{"selector": q.Selector, "text": q.Text}
	default:
		return providers.ChatResult{}, errors.New("unsupported offline OSWorld task")
	}
	if !slices.ContainsFunc(r.Tools, func(v providers.ToolDefinition) bool { return v.Name == name }) {
		return providers.ChatResult{}, fmt.Errorf("%w: OSWorld task needs %s", api.ErrUnauthorizedForAgent, name)
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return providers.ChatResult{}, err
	}
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, ToolCalls: []providers.ToolCall{{ID: "desktop-action", Name: name, Arguments: string(raw)}}}, FinishReason: "tool_calls"}, nil
}
func (m osworldFixtureChat) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	out, err := m.Complete(ctx, r)
	if err != nil {
		return err
	}
	d := providers.ChatDelta{FinishReason: out.FinishReason, ToolCalls: out.Message.ToolCalls}
	if len(out.Message.Parts) > 0 {
		d.Text = out.Message.Parts[0].Text
	}
	return emit(d)
}
