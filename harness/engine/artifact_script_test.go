package engine

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/providers"
)

func TestNestedCodeModeUsesArtifactBeforeVMResultBudget(t *testing.T) {
	raw, _ := json.Marshal(strings.Repeat("nested secret data ", 10000))
	f := &fixtures{invoke: func(context.Context, providers.ToolCall) (json.RawMessage, error) {
			return raw, nil
		}}
	js, err := codemode.New(codemode.Limits{MaxOutputBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	p := DefaultPrimaryProfile()
	p.CodeModeEnabled = true
	p.ToolNames = []string{"inspect", "run_tool_script"}
	steps := 0
	model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta)error)error {
			steps++
			if steps == 1 {
				return batch(emit, call("script", "run_tool_script", `{"script":"return tools.inspect({}).artifact_uri"}`))
			}
			var result codemode.Result
			last := r.Messages[len(r.Messages) - 1].Parts[0].Text
			if err := json.Unmarshal([]byte(last), &result); err != nil || !strings.Contains(string(result.Value), "artifact://") || result.Calls != 1 {
				t.Fatal(last, err)
			}
			return finish(emit)
		}}
	h, s := setup(t, Config{Primary: p, Tools: f, CodeMode: js, Artifacts: artifacts.NewMemory(), Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return model, nil
		}})
	if err := h.RunTurn(context.Background(), s.Owner, s.ID, TurnInput{Text: "generate report"}, nil); err != nil {
		t.Fatal(err)
	}
}
