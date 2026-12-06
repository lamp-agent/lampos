package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/middleware"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
	"github.com/lamp-agent/lampos/providers"
)

type customerPack struct {
	plugin.Base
	calls atomic.Int32
}

func (*customerPack) Tools(context.Context) ([]tools.Definition, error) {
	return []tools.Definition{{ToolDefinition: providers.ToolDefinition{Name: "report", Description: "Read my report", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false}`)}, Effect: api.ReadOnly}}, nil
}
func (p *customerPack) InvokeTool(_ context.Context, v tools.Invocation) (json.RawMessage, error) {
	if v.Owner.UserID != "two" || v.Call.Name != "report" || v.Call.Arguments != "{}" {
		return nil, api.ErrForbidden
	}
	p.calls.Add(1)
	return json.RawMessage(`{"title":"quarterly"}`), nil
}
func TestCompiledToolPackHonorsProfileAndCodeMode(t *testing.T) {
	r := plugin.NewRegistry()
	if err := middleware.RegisterBuiltins(r); err != nil {
		t.Fatal(err)
	}
	if err := tools.RegisterBuiltins(r); err != nil {
		t.Fatal(err)
	}
	pack := &customerPack{Base: plugin.Base{Name: "reports", Slot: plugin.SlotToolAndPack}}
	if err := r.Register(pack, nil); err != nil {
		t.Fatal(err)
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	vm, err := codemode.New(codemode.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"report", "run_tool_script"}
	p.CodeModeEnabled = true
	steps := 0
	model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		steps++
		offered := slices.ContainsFunc(r.Tools, func(d providers.ToolDefinition) bool { return d.Name == "report" })
		last := r.Messages[len(r.Messages)-1]
		switch steps {
		case 1:
			if offered {
				return errors.New("request restriction ignored")
			}
			return finish(emit)
		case 2:
			if !offered {
				return errors.New("missing compiled pack")
			}
			return batch(emit, call("a", "report", "{}"))
		case 3:
			if !strings.Contains(last.Parts[0].Text, "quarterly") {
				return errors.New("missing direct result")
			}
			return batch(emit, call("b", "run_tool_script", `{"script":"return tools.report({}).title"}`))
		case 4:
			if !strings.Contains(last.Parts[0].Text, "quarterly") {
				return errors.New("missing scripted result")
			}
			return finish(emit)
		default:
			return api.ErrInvalid
		}
	}}
	h, s := setup(t, Config{Primary: p, Plugins: r, CodeMode: vm, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
	for _, in := range []TurnInput{{Text: "No tools", Overrides: RunOverrides{ToolNames: []string{}}}, {Text: "Read reports"}} {
		if err := h.RunTurn(t.Context(), s.Owner, s.ID, in, nil); err != nil {
			t.Fatal(err)
		}
	}
	if steps != 4 || pack.calls.Load() != 2 {
		t.Fatal(steps, pack.calls.Load())
	}
}

func TestOnlyProposedBindingsFenceExtensionRecovery(t *testing.T) {
	tool := func(name string) tools.RuntimeTool {
		return tools.RuntimeTool{Package: "orders", Version: "1.0.0", Tool: extension.Tool{RemoteToolSpec: api.RemoteToolSpec{
			Type: api.RemoteHTTP, Name: name, EndpointURL: "https://example.org/read", Description: "Read", ParametersSchema: json.RawMessage(`{"type":"object"}`), SigningSecret: "ORDERS", SideEffectClass: api.ReadOnly,
		}}}
	}
	p := HarnessProfile{extensionBindings: map[string]tools.RuntimeTool{"read_one": tool("read_one"), "read_two": tool("read_two")}}
	digest := func(name string) string {
		t.Helper()
		d, err := p.extensionDigest([]providers.ToolCall{{Name: name}}, []string{"read_one", "read_two"})
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	first, script := digest("read_one"), digest("run_tool_script")
	delete(p.extensionBindings, "read_two")
	if first == "" || digest("read_one") != first || digest("run_tool_script") == script || digest("ask_user") != "" {
		t.Fatal("wrong extension fence")
	}
}
