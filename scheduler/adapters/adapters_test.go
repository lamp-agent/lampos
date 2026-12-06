package adapters_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
	"github.com/lamp-agent/lampos/scheduler/adapters"
)

type example struct{ plugin.Base }

func (a example) Normalize(ctx context.Context, in adapters.Input) (json.RawMessage, error) {
	switch a.Name {
	case "acme.panic":
		panic("boom")
	case "acme.slow":
		<-ctx.Done()
		return nil, ctx.Err()
	case "acme.invalid":
		return []byte("bad json"), nil
	case "acme.large":
		return []byte(`"` + strings.Repeat("a", 65536) + `"`), nil
	default:
		in.Payload[0] = 'x'
		return []byte(`{"answer":42}`), nil
	}
}

func registry(t *testing.T) *plugin.Registry {
	t.Helper()
	r := plugin.NewRegistry()
	if err := adapters.RegisterBuiltins(r); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"acme.panic", "acme.slow", "acme.invalid", "acme.large", "acme.normal"} {
		a := example{plugin.Base{Name: id, Slot: plugin.SlotTriggerAdapter}}
		if err := r.Register(a, nil, plugin.WithTimeout(100*time.Millisecond)); err != nil {
			t.Fatal(err)
		}
	}
	if err := adapters.Check(r); err != nil {
		t.Fatal(err)
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return r
}

func TestCompiledAdapterParityAndBounds(t *testing.T) {
	r := registry(t)
	ctx := t.Context()
	payload := json.RawMessage(`{"one":1}`)
	for _, bad := range []string{"acme.panic", "acme.slow", "acme.invalid", "acme.large", "acme.missing", "trigger.extension", "extension.tampered", adapters.Cron} {
		if out, err := adapters.Event(ctx, r, bad, payload); err == nil || len(out) != 0 {
			t.Errorf("%s returned %d bytes and %v", bad, len(out), err)
		}
	}
	out, err := adapters.Event(ctx, r, "acme.normal", payload)
	if err != nil || string(out) != `{"answer":42}` || string(payload) != `{"one":1}` {
		t.Fatal(string(out), err, string(payload))
	}
	out, err = adapters.Event(ctx, r, "", payload)
	if err != nil || string(out) != string(payload) {
		t.Fatal(string(out), err)
	}
	for _, id := range []string{adapters.GitHub, adapters.Slack} {
		if _, err := adapters.Event(ctx, r, id, payload); !errors.Is(err, api.ErrInvalid) {
			t.Fatal(id, err)
		}
	}
}

func TestBuiltinProjectionsAndRuntimeSelection(t *testing.T) {
	r := registry(t)
	ctx := t.Context()
	for id, tc := range map[string]struct{ body, key, want string }{
		adapters.GitHub: {`{"action":"opened","repository":{"full_name":"lamp/issue"},"sender":{"login":"sam"},"ignore":"drop"}`, "repository", "lamp/issue"},
		adapters.Slack:  {`{"team_id":"T","event":{"type":"message","channel":"general","text":"lamp"},"ignore":"drop"}`, "text", "lamp"},
	} {
		out, err := adapters.Event(ctx, r, id, []byte(tc.body))
		var normalized map[string]string
		if err != nil || json.Unmarshal(out, &normalized) != nil || normalized[tc.key] != tc.want || normalized["ignore"] != "" {
			t.Fatal(id, string(out), err)
		}
	}
	for expr, want := range map[string]string{"@hourly": "0 * * * *", "@daily": "0 0 * * *", "5  8 * *  2": "5 8 * * 2"} {
		if out, err := adapters.Expression(ctx, r, expr); err != nil || out != want {
			t.Fatal(expr, out, err)
		}
	}
	m := extension.Manifest{ID: "project", Version: "1.0.0", Triggers: []extension.Trigger{{Source: "build", Transform: "({result: input.status})"}}}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	raw := []byte(`{"status":"done","other":"drop"}`)
	out, err := adapters.Transform(ctx, r, []extension.Manifest{m}, "build", raw)
	if err != nil || string(out) != `{"result":"done"}` {
		t.Fatal(string(out), err)
	}
	for _, bad := range [][]extension.Manifest{nil, {m, m}} {
		if _, err := adapters.Transform(ctx, r, bad, "build", raw); err == nil {
			t.Fatal("missing or ambiguous source accepted")
		}
	}
}

func TestReservedExtensionNamespace(t *testing.T) {
	for _, p := range []plugin.Plugin{
		example{plugin.Base{Name: "extension.override", Slot: plugin.SlotTriggerAdapter}},
		example{plugin.Base{Name: "other", Slot: plugin.SlotProvider}},
		plugin.Base{Name: "missing.normalize", Slot: plugin.SlotTriggerAdapter},
	} {
		r := plugin.NewRegistry()
		if err := r.Register(p, nil); err != nil {
			t.Fatal(err)
		}
		if err := adapters.Check(r); err == nil {
			t.Fatal("invalid adapter", p.ID())
		}
	}
}
