package providers_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/providers"
)

type failingAdapter struct {
	plugin.Base
	providers.Loopback
}

func (f failingAdapter) Stream(ctx context.Context, q providers.ChatRequest, _ func(providers.ChatDelta) error) error {
	if ctx.Value(privateContextKey{}) != nil || q.Model != "primary" || q.Tools[0].Name != "a" || string(q.Tools[0].Parameters) != `{"a":1,"z":2}` {
		return errors.New("host failed to isolate or canonicalize primary input")
	}
	q.Tools[0].Parameters[0] = '!'
	q.Messages[0].Parts[0].Text = "modified by primary"
	q.ToolChoice.Name = "z"
	<-ctx.Done()
	return ctx.Err()
}

func (f failingAdapter) Embed(_ context.Context, in []string) ([][]float32, providers.Usage, error) {
	in[0] = "modified by primary"
	return nil, providers.Usage{}, &providers.ProviderHTTPError{StatusCode: 503}
}

type healthyAdapter struct {
	plugin.Base
	providers.Loopback
}

func (h healthyAdapter) Stream(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	if ctx.Value(privateContextKey{}) != nil || q.Model != "secondary" || q.Tools[0].Name != "a" ||
		string(q.Tools[0].Parameters) != `{"a":1,"z":2}` || q.Messages[0].Parts[0].Text != "hello" || q.ToolChoice.Name != "a" || q.MaxCompletionTokens != 47 {
		return errors.New("fallback lost host isolation, canonical prefix or reservation")
	}
	return emit(providers.ChatDelta{Text: "secondary", FinishReason: "stop"})
}

func (h healthyAdapter) Embed(_ context.Context, in []string) ([][]float32, providers.Usage, error) {
	if in[0] != "hello" {
		return nil, providers.Usage{}, errors.New("embedding request was modified")
	}
	return [][]float32{{1}}, providers.Usage{InputTokens: 4}, nil
}

func TestFailoverIsolatesAdapterInputsAndPreservesRolePolicy(t *testing.T) {
	r := plugin.NewRegistry()
	for _, adapter := range []plugin.Plugin{
		failingAdapter{Base: plugin.Base{Name: "acme.primary", Slot: plugin.SlotProvider}},
		healthyAdapter{Base: plugin.Base{Name: "acme.secondary", Slot: plugin.SlotProvider}},
	} {
		if err := r.Register(adapter, nil); err != nil {
			t.Fatal(err)
		}
	}
	cfg := pluginConfig()
	for _, kind := range []string{"media", "realtime"} {
		delete(cfg.Endpoints, kind)
	}
	for _, role := range []providers.Role{providers.MediaImage, providers.MediaAudio, providers.MediaVideo} {
		delete(cfg.Routes, role)
	}
	cfg.Routes[providers.DotRealtime] = []string{"local"}
	for kind, role := range map[string]providers.Role{"chat": providers.DotChat, "embeddings": providers.MemoryEmbedding} {
		primary := cfg.Endpoints[kind]
		primary.PluginID = "acme.primary"
		primary.Model = "primary"
		if kind == "chat" {
			primary.FirstTokenTimeout = 50 * time.Millisecond
		}
		cfg.Endpoints[kind] = primary
		secondary := primary
		secondary.Model = "secondary"
		secondary.PluginID = "acme.secondary"
		secondary.FirstTokenTimeout = 0
		cfg.Endpoints[kind+"-backup"] = secondary
		cfg.Routes[role] = []string{kind, kind + "-backup"}
	}
	m, err := providers.RegisterModels(r, cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	if _, err := m.Registry.ChatFor(providers.SecurityVerifier, m.Chat); !errors.Is(err, providers.ErrUnavailable) {
		t.Fatal("missing verifier fell back to ordinary chat")
	}
	chat, err := m.Registry.ChatFor(providers.DotChat, m.Chat)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(t.Context(), privateContextKey{}, "private")
	q := providers.ChatRequest{
		Tools:      []providers.ToolDefinition{{Name: "z", Parameters: json.RawMessage("{}")}, {Name: "a", Parameters: json.RawMessage(`{"z":2,"a":1}`)}},
		Messages:   []providers.Message{{Parts: []providers.Part{{Text: "hello"}}}},
		ToolChoice: &providers.ToolChoice{Mode: "function", Name: "a"}, MaxCompletionTokens: 47,
	}
	var got string
	if err := chat.Stream(ctx, q, func(d providers.ChatDelta) error { got += d.Text; return nil }); err != nil || got != "secondary" {
		t.Fatal(got, err)
	}
	embed, err := m.Registry.EmbeddingFor(m.Embedding)
	if err != nil {
		t.Fatal(err)
	}
	v, u, err := embed.Embed(ctx, []string{"hello"})
	if err != nil || len(v) != 1 || u.InputTokens != 4 {
		t.Fatal(v, u, err)
	}
}
