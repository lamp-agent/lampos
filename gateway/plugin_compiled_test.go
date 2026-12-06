package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/app/enrichers"
	"github.com/lamp-agent/lampos/app/stream"
	"github.com/lamp-agent/lampos/harness/middleware"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type pluginCallLog struct {
	mu    sync.Mutex
	calls []string
}

func (l *pluginCallLog) add(v string) { l.mu.Lock(); defer l.mu.Unlock(); l.calls = append(l.calls, v) }
func (l *pluginCallLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.calls)
}

type compiledChat struct {
	plugin.Base
	providers.Loopback
	log *pluginCallLog
	ref string
}

func (p *compiledChat) Init(_ context.Context, h plugin.HostContext) error {
	var cfg struct{ Ref string }
	if err := json.Unmarshal(h.Config, &cfg); err != nil {
		return err
	}
	p.ref = cfg.Ref
	return nil
}
func (p *compiledChat) Stream(_ context.Context, q providers.ChatRequest, send func(providers.ChatDelta) error) error {
	if len(q.Messages) == 0 || q.Model != "fixture-chat" {
		return errors.New("unexpected model route")
	}
	p.log.add("chat")
	return send(providers.ChatDelta{Text: `<lamp-card type="order" ref="` + p.ref + `" />`, FinishReason: "stop", Usage: &providers.Usage{InputTokens: 6, OutputTokens: 4, TotalTokens: 10}})
}

type compiledHook struct {
	plugin.Base
	middleware.Hooks
	log      *pluginCallLog
	priority int
	release  <-chan struct{}
}

func (p compiledHook) Priority() int { return p.priority }
func (p compiledHook) OnBeforeContextBuild(_ context.Context, _ middleware.Event) error {
	p.log.add("before:" + p.ID())
	switch p.ID() {
	case "sample.panic":
		panic("boom")
	case "sample.slow":
		<-p.release
	}
	return nil
}
func (p compiledHook) OnAfterModelTurn(_ context.Context, _ middleware.Event) error {
	p.log.add("after:" + p.ID())
	return nil
}

type compiledCard struct {
	plugin.Base
	log *pluginCallLog
}

func (p compiledCard) CardType() string { return "order" }
func (p compiledCard) Enrich(_ context.Context, tag stream.ParsedTag, s enrichers.SessionContext) (*enrichers.UICardPayload, error) {
	if tag.Ref != "A1" || s.AgentID != api.DefaultAgentID || s.TenantID != "tenant-x" || s.UserID != "alex" || s.Authorization != "" || s.RunID == "" {
		return nil, errors.New("missing scoped business identity")
	}
	p.log.add("card")
	return &enrichers.UICardPayload{ComponentType: "business", Props: map[string]any{"title": "Order ready"}}, nil
}

var (
	_ providers.ProviderPlugin     = (*compiledChat)(nil)
	_ middleware.HarnessMiddleware = compiledHook{}
	_ enrichers.BFFEnricherPlugin  = compiledCard{}
)

// The three extensions only use public Go contracts. Each plane owns its
// registry and communicates across the real BFF, gateway and runtime handlers.
func TestCompiledPluginsOnAuthenticatedBFFTurn(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	t.Setenv("LAMP_RUNTIME_TOKEN", "")
	t.Setenv("LAMP_CALL_SIGNING_KEY", newUUID())
	token := newUUID()
	t.Setenv("LAMP_PLUGIN_TEST_TOKEN", token)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	sdk, err := telemetry.Init(ctx, "lamp-compiled-fixture", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sdk.Shutdown(context.Background()) })
	anchor := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return anchor.Add(time.Since(anchor)) })
	if err != nil {
		t.Fatal(err)
	}
	serve := func(cfg Config, roles Roles) string {
		t.Helper()
		s, err := newService(ctx, cfg, roles, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.close)
		srv := httptest.NewServer(s.handler(func() bool { return true }))
		t.Cleanup(srv.Close)
		return srv.URL
	}
	routes := map[providers.Role][]string{providers.DotChat: {"sample"}}
	for _, role := range []providers.Role{providers.Worker, providers.Compactor, providers.DotRealtime, providers.MemoryEmbedding, providers.Judge} {
		routes[role] = []string{"local"}
	}
	calls := &pluginCallLog{}
	release := make(chan struct{})
	defer close(release)
	register := func(r *plugin.Registry) error {
		p := &compiledChat{Base: plugin.Base{Name: "sample.model", Slot: plugin.SlotProvider, Schema: json.RawMessage(`{"type":"object","required":["ref"],"properties":{"ref":{"type":"string"}}}`)}, log: calls}
		if err := r.Register(p, json.RawMessage(`{"ref":7}`)); !errors.Is(err, plugin.ErrInvalid) {
			return errors.New("invalid plugin configuration accepted")
		}
		if err := r.Register(p, json.RawMessage(`{"ref":"A1"}`)); err != nil {
			return err
		}
		// Register in reverse priority order to prove dispatch ignores this order.
		for i, id := range []string{"sample.slow", "sample.panic"} {
			h := compiledHook{Base: plugin.Base{Name: id, Slot: plugin.SlotHarnessMiddleware}, log: calls, priority: 200 - i*100, release: release}
			if err := r.Register(h, nil, plugin.WithFailurePolicy(plugin.FailOpen), plugin.WithTimeout(100*time.Millisecond)); err != nil {
				return err
			}
		}
		return nil
	}
	runtimeURL := serve(Config{Storage: StorageConfig{Driver: "memory"}, CacheTTL: time.Hour, MediaDir: t.TempDir(), RegisterPlugins: register,
		authorities: map[string]*identity.Authority{identity.Runtime: keys[identity.Runtime]},
		Providers: providers.Config{Routes: routes, Endpoints: map[string]providers.Endpoint{
			"sample": {Protocol: "plugin-chat", PluginID: "sample.model", Model: "fixture-chat", Timeout: time.Second, MaxConcurrency: 2},
			"local":  {Protocol: "loopback", Model: "echo", Timeout: time.Second, MaxConcurrency: 2},
		}}}, Roles{Harness: true})
	front := serve(Config{Storage: StorageConfig{Driver: "memory"}, RuntimeURL: runtimeURL, Principals: []Principal{{TenantID: "tenant-x", UserID: "alex", TokenEnv: "LAMP_PLUGIN_TEST_TOKEN"}}, authorities: map[string]*identity.Authority{identity.Gateway: keys[identity.Gateway]}}, Roles{Gateway: true})
	splitAgentClient{t, front, token}.request("POST", "/v1/me/bootstrap", "", nil, nil, 200)
	cards := plugin.NewRegistry()
	if err := cards.Register(compiledCard{Base: plugin.Base{Name: "sample.orders", Slot: plugin.SlotBFFEnricher}, log: calls}, nil); err != nil {
		t.Fatal(err)
	}
	bff, err := app.Open(ctx, app.Config{GatewayURL: front, ViewDir: t.TempDir(), Plugins: cards})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bff.Close() })
	server := httptest.NewServer(bff)
	t.Cleanup(server.Close)
	client := splitAgentClient{t, server.URL + "/bff/v1", token}
	var rec agentRunReceipt
	client.request("POST", "/agents/"+api.DefaultAgentID+"/messages", "plugin-parity", map[string]string{"text": "Check this order"}, &rec, 202)
	if rec.Run == "" || rec.Session == "" {
		t.Fatal("missing durable receipt")
	}
	for {
		var run store.Run
		client.request("GET", "/runs/"+rec.Run, "", nil, &run, 200)
		if run.Status == store.RunCompleted {
			break
		}
		if run.Status != store.RunQueued && run.Status != store.RunRunning {
			t.Fatalf("status %s, calls %v", run.Status, calls.snapshot())
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	req, err := http.NewRequestWithContext(ctx, "GET", client.base+"/sessions/"+rec.Session+"/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatal(res.StatusCode)
	}
	scan := bufio.NewScanner(res.Body)
	hydrated := false
	for scan.Scan() {
		s, ok := strings.CutPrefix(scan.Text(), "data: ")
		if !ok {
			continue
		}
		var event app.UIEvent
		if err := json.Unmarshal([]byte(s), &event); err != nil {
			t.Fatal(err)
		}
		if event.Type == "ui.slot.ready" {
			if event.Run != rec.Run || event.Session != rec.Session || !strings.Contains(string(event.Data), "Order ready") {
				t.Fatalf("unexpected card for run %s: %s", event.Run, event.Data)
			}
			hydrated = true
			break
		}
	}
	want := []string{"before:sample.panic", "before:sample.slow", "chat", "after:sample.slow", "after:sample.panic", "card"}
	if got := calls.snapshot(); !hydrated || !slices.Equal(got, want) {
		t.Fatalf("hydration=%t, calls=%v, stream error=%v", hydrated, got, scan.Err())
	}
	verifyCompiledMetrics(t, sdk)
}

func verifyCompiledMetrics(t *testing.T, sdk *telemetry.Provider) {
	t.Helper()
	var metrics metricdata.ResourceMetrics
	if err := sdk.Reader.Collect(t.Context(), &metrics); err != nil {
		t.Fatal(err)
	}
	failures := map[string]int64{}
	measured := map[string]uint64{}
	for _, scope := range metrics.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "lamp_plugin_failures_total":
				for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
					id, _ := point.Attributes.Value("plugin_id")
					reason, _ := point.Attributes.Value("reason")
					failures[id.AsString()+"/"+reason.AsString()] += point.Value
				}
			case "lamp_plugin_duration_ms":
				for _, point := range m.Data.(metricdata.Histogram[float64]).DataPoints {
					id, _ := point.Attributes.Value("plugin_id")
					hook, _ := point.Attributes.Value("hook")
					measured[id.AsString()+"/"+hook.AsString()] += point.Count
				}
			}
		}
	}
	if failures["sample.panic/panic"] != 1 || failures["sample.slow/timeout"] != 1 {
		t.Fatalf("failure metrics: %v", failures)
	}
	for _, k := range []string{"sample.panic/before_context_build", "sample.slow/before_context_build", "sample.model/stream", "sample.orders/enrich"} {
		if measured[k] != 1 {
			t.Errorf("missing or duplicate latency series for %s", k)
		}
	}
}
