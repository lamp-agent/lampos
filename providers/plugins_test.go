package providers_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/mediagen"
	"github.com/lamp-agent/lampos/providers/search"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace"
)

// This package uses only public contracts, as a custom distribution would.
type customProvider struct {
	plugin.Base
	providers.Loopback
	mediagen.Mock
	prefix string
}

type privateContextKey struct{}

func (p *customProvider) Init(_ context.Context, h plugin.HostContext) error {
	var cfg struct{ Prefix string }
	if err := json.Unmarshal(h.Config, &cfg); err != nil {
		return err
	}
	p.prefix = cfg.Prefix
	return nil
}

func (p *customProvider) Stream(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	if ctx.Value(privateContextKey{}) != nil || !trace.SpanContextFromContext(ctx).IsValid() {
		return errors.New("private context leaked or W3C ancestry lost")
	}
	if len(q.Tools) != 2 || q.Tools[0].Name != "a" || string(q.Tools[0].Parameters) != `{"a":1,"z":2}` || q.Model != "custom" {
		return errors.New("host did not prepare deterministic provider input")
	}
	q.Messages[0].Parts[0].Text = "plugin copy"
	q.Tools[0].Parameters[0] = '!'
	return emit(providers.ChatDelta{Text: p.prefix + q.Model, FinishReason: "stop"})
}

func (p *customProvider) Search(_ context.Context, q search.Request) ([]search.Result, error) {
	return []search.Result{{URL: "file:///not-a-source"}, {URL: "https://example.org/result", Title: p.prefix + q.Query}}, nil
}

var (
	_ providers.ProviderPlugin  = (*customProvider)(nil)
	_ providers.EmbeddingPlugin = (*customProvider)(nil)
	_ providers.RealtimePlugin  = (*customProvider)(nil)
	_ mediagen.ProviderPlugin   = (*customProvider)(nil)
	_ search.ProviderPlugin     = (*customProvider)(nil)
)

func pluginConfig() providers.Config {
	cfg := providers.Config{Endpoints: map[string]providers.Endpoint{"local": {Protocol: "loopback", Model: "fixture", Timeout: time.Second, MaxConcurrency: 1}}, Routes: map[providers.Role][]string{
		providers.DotChat: {"chat"}, providers.Worker: {"local"}, providers.Compactor: {"local"}, providers.Judge: {"local"}, providers.DotRealtime: {"realtime"}, providers.MemoryEmbedding: {"embeddings"}, providers.MediaImage: {"media"}, providers.MediaVideo: {"media"}, providers.MediaAudio: {"media"},
	}}
	for _, kind := range []string{"chat", "realtime", "embeddings", "media"} {
		cfg.Endpoints[kind] = providers.Endpoint{Protocol: "plugin-" + kind, PluginID: "acme.models", Model: "custom", MaxConcurrency: 1, Timeout: time.Second, MediaIdempotent: kind == "media"}
	}
	return cfg
}

func TestCompiledProviderParity(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	ctx := context.WithValue(t.Context(), privateContextKey{}, "internal")
	sdk, err := telemetry.Init(ctx, "lamp-runtime", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Shutdown(context.Background())
	r := plugin.NewRegistry()
	p := &customProvider{Base: plugin.Base{Name: "acme.models", Slot: plugin.SlotProvider, Schema: json.RawMessage(`{"type":"object","properties":{"prefix":{"type":"string"}},"required":["prefix"]}`)}}
	if err := r.Register(p, json.RawMessage(`{"prefix":2}`)); !errors.Is(err, plugin.ErrInvalid) {
		t.Fatal(err)
	}
	if err := r.Register(p, json.RawMessage(`{"prefix":"ok:"}`)); err != nil {
		t.Fatal(err)
	}
	cfg := pluginConfig()
	models, err := providers.RegisterModels(r, cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	router, err := mediagen.NewRouterWithPlugins(cfg, nil, nil, r)
	if err != nil {
		t.Fatal(err)
	}
	chain, err := search.NewChainWithPlugins([]search.Endpoint{{Protocol: "plugin-search", PluginID: p.ID()}}, nil, nil, nil, r)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	target, err := models.Registry.Resolve(providers.DotChat, nil)
	if err != nil {
		t.Fatal(err)
	}
	req := providers.ChatRequest{Messages: []providers.Message{{Parts: []providers.Part{{Text: "original"}}}}, Tools: []providers.ToolDefinition{
		{Name: "z", Parameters: json.RawMessage("{}")}, {Name: "a", Parameters: json.RawMessage(`{"z":2, "a":1}`)},
	}}
	var text string
	if err := models.Chat[target.Name].Stream(ctx, req, func(d providers.ChatDelta) error { text = d.Text; return nil }); err != nil || text != "ok:custom" {
		t.Fatalf("stream %q %v", text, err)
	}
	if req.Messages[0].Parts[0].Text != "original" || req.Tools[0].Name != "z" || !json.Valid(req.Tools[1].Parameters) {
		t.Fatal("plugin mutated caller data")
	}
	req.Tools[0].Name = "a"
	if err := models.Chat[target.Name].Stream(ctx, req, func(providers.ChatDelta) error { return nil }); err == nil {
		t.Fatal("accepted duplicate tools")
	}
	if res, err := models.Chat["local"].Complete(ctx, providers.ChatRequest{Messages: req.Messages}); err != nil || res.Message.Parts[0].Text != "original" {
		t.Fatal(err)
	}
	vectors, _, err := models.Embedding["embeddings"].Embed(ctx, []string{"abc"})
	if err != nil || len(vectors) != 1 || vectors[0][0] != 3 {
		t.Fatal(vectors, err)
	}
	session, err := models.Realtime["realtime"].Open(ctx, providers.RealtimeOptions{Mode: providers.Voice})
	if err != nil {
		t.Fatal(err)
	}
	if err = session.Close(); err != nil {
		t.Fatal(err)
	}
	rows, err := chain.Search(ctx, search.Request{Query: " test "})
	if err != nil || len(rows) != 1 || rows[0].Domain != "example.org" || rows[0].Title != "ok:test" {
		t.Fatal(rows, err)
	}
	_, client, err := router.Resolve("image")
	if err != nil {
		t.Fatal(err)
	}
	q := mediagen.Request{Prompt: "fixture", OperationID: "request-1"}
	asset, err := client.GenerateImage(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := io.Copy(io.Discard, asset.Body); err != nil || n == 0 {
		t.Fatal(n, err)
	}
	if err := asset.Body.Close(); err != nil {
		t.Fatal(err)
	}
	id, err := client.SubmitVideoJob(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	status, err := client.GetVideoJobStatus(ctx, id)
	if err != nil || status.State != mediagen.Succeeded {
		t.Fatal(status.State, err)
	}
	if err := status.Asset.Body.Close(); err != nil {
		t.Fatal(err)
	}
	var data metricdata.ResourceMetrics
	if err := sdk.Reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, s := range data.ScopeMetrics {
		for _, m := range s.Metrics {
			if m.Name != "lamp_plugin_duration_ms" {
				continue
			}
			for _, point := range m.Data.(metricdata.Histogram[float64]).DataPoints {
				id, _ := point.Attributes.Value("plugin_id")
				hook, _ := point.Attributes.Value("hook")
				if point.Count > 0 && (id.AsString() == p.ID() || strings.HasPrefix(id.AsString(), "provider.chat.loopback.")) {
					seen[hook.AsString()] = true
				}
			}
		}
	}
	for _, hook := range []string{"stream", "complete", "embed", "open", "search", "generate_image", "submit_video", "poll_video"} {
		if !seen[hook] {
			t.Errorf("missing plugin duration for %s", hook)
		}
	}
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := models.Chat["local"].Complete(ctx, providers.ChatRequest{Messages: req.Messages}); !errors.Is(err, plugin.ErrUnavailable) {
		t.Fatal("native provider bypassed shutdown", err)
	}
}

type slowChat struct {
	plugin.Base
	providers.Loopback
	started, release chan struct{}
	late             chan error
}

func (s slowChat) Stream(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	close(s.started)
	<-s.release
	s.late <- emit(providers.ChatDelta{Text: "late"})
	return nil
}

func TestProviderLateDeltaAndReservedVerifier(t *testing.T) {
	cfg := pluginConfig()
	cfg.Routes[providers.SecurityVerifier] = []string{"chat"}
	if _, err := providers.NewRegistry(cfg); err == nil {
		t.Fatal("custom provider replaced security verifier")
	}
	delete(cfg.Routes, providers.SecurityVerifier)
	media := cfg.Endpoints["media"]
	media.MediaIdempotent = false
	cfg.Endpoints["media"] = media
	if _, err := providers.NewRegistry(cfg); err == nil {
		t.Fatal("unattested video provider accepted")
	}
	cfg = pluginConfig()
	if _, err := providers.RegisterModels(plugin.NewRegistry(), cfg, nil, nil); !errors.Is(err, providers.ErrUnavailable) {
		t.Fatal(err)
	}
	r := plugin.NewRegistry()
	slow := slowChat{Base: plugin.Base{Name: "acme.models", Slot: plugin.SlotProvider}, started: make(chan struct{}), release: make(chan struct{}), late: make(chan error, 1)}
	if err := r.Register(slow, nil); err != nil {
		t.Fatal(err)
	}
	models, err := providers.RegisterModels(r, cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var count atomic.Int32
	result := make(chan error, 1)
	go func() {
		result <- models.Chat["chat"].Stream(ctx, providers.ChatRequest{}, func(providers.ChatDelta) error { count.Add(1); return nil })
	}()
	select {
	case <-slow.started:
	case <-time.After(3 * time.Second):
		t.Fatal("plugin did not start")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cancellation did not return")
	}
	close(slow.release)
	if err := <-slow.late; !errors.Is(err, context.Canceled) || count.Load() != 0 {
		t.Fatal("late delta reached committed stream", err)
	}
	if err := r.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}
