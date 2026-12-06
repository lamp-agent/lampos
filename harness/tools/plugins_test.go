package tools_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
	"github.com/lamp-agent/lampos/providers"
)

type pack struct {
	plugin.Base
	name   string
	schema json.RawMessage
}

func (p *pack) Tools(context.Context) ([]tools.Definition, error) {
	return []tools.Definition{{ToolDefinition: providers.ToolDefinition{Name: p.name, Description: "Read my report.", Parameters: p.schema}, Effect: api.ReadOnly}}, nil
}
func (p *pack) InvokeTool(_ context.Context, req tools.Invocation) (json.RawMessage, error) {
	if req.Call.Arguments == "{}" {
		panic("panic is contained")
	}
	return json.Marshal(req.Owner.UserID)
}

func newPack(t *testing.T, name string) (*tools.Packs, error) {
	t.Helper()
	ctx := t.Context()
	r := plugin.NewRegistry()
	if err := tools.RegisterBuiltins(r); err != nil {
		t.Fatal(err)
	}
	p := &pack{Base: plugin.Base{Name: "external.report", Slot: plugin.SlotToolAndPack}, name: name, schema: json.RawMessage(`{"type":"object"}`)}
	if err := r.Register(p, nil); err != nil {
		t.Fatal(err)
	}
	if err := r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	catalog, err := tools.NewPacks(ctx, r)
	p.Name = "not-registered"
	p.schema[0] = '!'
	return catalog, err
}

func TestToolPackUsesFrozenDefinitionsAndRegistryDispatch(t *testing.T) {
	c, err := newPack(t, "report")
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "org", UserID: "reader"}
	if effect, ok := c.Effect("report"); !ok || effect != api.ReadOnly {
		t.Fatal("wrong effect")
	}
	def := c.Definitions()
	if len(def) != 1 || !json.Valid(def[0].Parameters) {
		t.Fatal("schema mutated after startup")
	}
	def[0].Parameters[0] = '!'
	if !json.Valid(c.Definitions()[0].Parameters) {
		t.Fatal("caller mutated the shared pack")
	}
	input := providers.ToolCall{ID: "1", Name: "report", Arguments: "{}"}
	if _, err := c.Invoke(t.Context(), owner, input); !errors.Is(err, plugin.ErrPanic) {
		t.Fatalf("unexpected panic result: %v", err)
	}
	input.Arguments = `{"id":"1"}`
	if raw, err := c.Invoke(t.Context(), owner, input); err != nil || string(raw) != `"reader"` {
		t.Fatalf("bad delivery: %v", err)
	}
	var called int
	for _, id := range []string{tools.Go, tools.Skill, tools.MCP, tools.HTTP, tools.GRPC} {
		_, err := c.Dispatch(t.Context(), id, owner, input, func(context.Context) (json.RawMessage, error) { called++; return json.RawMessage("true"), nil })
		if err != nil {
			t.Fatal(err)
		}
	}
	if called != 5 {
		t.Fatal("wrong number of host adapter invocations")
	}
	if _, err := c.Dispatch(t.Context(), "external.report", owner, input, nil); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("compiled tool replaced a host binding")
	}
}

func TestToolPackCannotReplaceKernel(t *testing.T) {
	for _, name := range []string{"load_skills", "web_search", "mcp_server__run", "computer_exec", "current_time"} {
		if _, err := newPack(t, name); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("reserved name %s accepted: %v", name, err)
		}
	}
}

func TestRuntimeDigestFencesPackageBodyAndVersion(t *testing.T) {
	binding := func(name string) tools.RuntimeTool {
		return tools.RuntimeTool{Package: "orders", Version: "1.0.0", Tool: extension.Tool{RemoteToolSpec: api.RemoteToolSpec{
			Type: api.RemoteHTTP, Name: name, EndpointURL: "https://example.org/lookup", Description: "Read order", ParametersSchema: json.RawMessage(`{"type":"object"}`), SigningSecret: "ORDERS", SideEffectClass: api.ReadOnly,
		}}}
	}
	one, two := binding("one"), binding("two")
	hash := func(bindings ...tools.RuntimeTool) string {
		t.Helper()
		d, err := tools.RuntimeDigest(bindings)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	first := hash(one, two)
	if len(first) != 64 || first != hash(two, one) || first == hash(one) {
		t.Fatal("unstable or incomplete fingerprint")
	}
	changed := two
	changed.Transform = "({label:input.status})"
	if first == hash(one, changed) {
		t.Fatal("transformation replaced without changing fence")
	}
	changed = two
	changed.Version = "1.0.1"
	if first == hash(one, changed) {
		t.Fatal("version changed without changing fence")
	}
	if _, err := tools.RuntimeDigest([]tools.RuntimeTool{one, one}); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("duplicate runtime tools accepted")
	}
}
