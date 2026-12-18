package main

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/benchmarks/adapters/osworld"
	"github.com/lamp-agent/lampos/benchmarks/adapters/swebench"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/internal/evalhost"
	"github.com/lamp-agent/lampos/providers"
	"os"
	"strings"
)

func bindSWEBench(ctx context.Context, dir string, env *evalhost.EvalEnvironment, target eval.AgentTarget) (eval.SuiteLoader, eval.EpisodeDriver, eval.EpisodeGrader, func() error, error) {
	if !target.Valid() || target.AgentID == "" {
		return nil, nil, nil, nil, api.ErrInvalid
	}
	if dir != "" && (os.Getenv("LAMP_EVAL_HANDS_URL") == "" || env.Chat == nil) {
		return nil, nil, nil, nil, errors.New("external SWE-bench needs a configured coding model and an evaluation computerd with a preloaded instance manifest")
	}
	var bindings osworld.Driver
	release, err := configureOSWorldHands(ctx, &bindings)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	client, ok := bindings.Client.(swebench.Client)
	if !ok {
		release()
		return nil, nil, nil, nil, errors.New("evaluation Hands do not support SWE-bench")
	}
	native := env.Native()
	if dir == "" && env.Chat == nil {
		native = native.WithChatFixture("swebench-miniature", sweFixtureChat{})
	}
	suite := &swebench.Suite{Candidate: native, Client: client, BindCandidate: bindings.BindCandidate, Mini: dir == ""}
	return suite, suite, suite, func() error { release(); return nil }, nil
}

// The offline candidate sees the issue and base source through normal harness
// tool calls. Held-out assertions are provided to the grader only.
type sweFixtureChat struct{}

func (sweFixtureChat) Complete(ctx context.Context, r providers.ChatRequest) (providers.ChatResult, error) {
	if err := ctx.Err(); err != nil {
		return providers.ChatResult{}, err
	}
	if len(r.Messages) == 0 {
		return providers.ChatResult{}, api.ErrInvalid
	}
	var tool string
	var args any
	last := r.Messages[len(r.Messages)-1]
	if last.Role == api.User {
		tool = "computer_terminal"
		args = map[string]any{"command": "read_file", "path": "src/scale.js"}
	} else if last.Role == api.Tool && len(last.Parts) == 1 && strings.Contains(last.Parts[0].Text, "return n + 1;") {
		tool = "computer_exec"
		patch := "diff --git a/src/scale.js b/src/scale.js\n--- a/src/scale.js\n+++ b/src/scale.js\n@@ -1,3 +1,3 @@\n function twice(n) {\n-  return n + 1;\n+  return n + n;\n }\n"
		args = map[string]any{"command": "write_file", "args": []string{".lamp-patch", patch}}
	} else if last.Role == api.Tool {
		return providers.ChatResult{Message: textMessage(api.Assistant, "Submitted the change."), FinishReason: "stop"}, nil
	} else {
		return providers.ChatResult{}, api.ErrInvalid
	}
	b, err := json.Marshal(args)
	if err != nil {
		return providers.ChatResult{}, err
	}
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, ToolCalls: []providers.ToolCall{{ID: "swe-" + tool, Name: tool, Arguments: string(b)}}}, FinishReason: "tool_calls"}, nil
}
func (m sweFixtureChat) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	result, err := m.Complete(ctx, r)
	if err != nil {
		return err
	}
	delta := providers.ChatDelta{FinishReason: result.FinishReason, ToolCalls: result.Message.ToolCalls}
	if len(result.Message.Parts) > 0 {
		delta.Text = result.Message.Parts[0].Text
	}
	return emit(delta)
}
