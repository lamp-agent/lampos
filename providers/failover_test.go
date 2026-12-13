package providers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/plugin"
)

func TestRejectInvalidResilienceSettings(t *testing.T) {
	for _, change := range []func(*Endpoint){
		func(e *Endpoint) { e.FirstTokenTimeout = -1 },
		func(e *Endpoint) { e.FirstTokenTimeout = e.Timeout + 1 },
		func(e *Endpoint) { e.FailureThreshold = -1 },
		func(e *Endpoint) { e.FailureThreshold = 1025 },
		func(e *Endpoint) { e.FailureWindow = -1 },
		func(e *Endpoint) { e.CircuitCooldown = -1 },
		func(e *Endpoint) { e.Protocol, e.FirstTokenTimeout = "scripted-loopback", time.Millisecond },
		func(e *Endpoint) { e.Protocol, e.FailureThreshold = "media-mock", 2 },
	} {
		e := config().Endpoints["a"]
		change(&e)
		if err := e.Validate(); err == nil {
			t.Errorf("accepted invalid endpoint settings %+v", e)
		}
	}
}

type timedOutChat struct{ Loopback }

func (timedOutChat) Complete(context.Context, ChatRequest) (ChatResult, error) {
	return ChatResult{}, context.DeadlineExceeded
}

func TestObservedChatReportsOnlySuccessfulModel(t *testing.T) {
	cfg := config()
	ep := cfg.Endpoints["b"]
	ep.Model = "second-model"
	cfg.Endpoints["b"] = ep
	registry, err := NewRegistry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var seen []string
	chat, err := registry.ObservedChatFor(DotChat, map[string]ChatProvider{"a": timedOutChat{}, "b": Loopback{}},
		func(id string) { seen = append(seen, id) })
	if err != nil {
		t.Fatal(err)
	}
	req := ChatRequest{Messages: []Message{{Parts: []Part{{Text: "receipt"}}}}}
	if _, err := chat.Complete(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	req.Model = "requested"
	if err := chat.Stream(t.Context(), req, func(ChatDelta) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := chat.Stream(t.Context(), req, func(ChatDelta) error { return context.Canceled }); err == nil {
		t.Fatal("consumer failure disappeared")
	}
	if len(seen) != 2 || seen[0] != "second-model" || seen[1] != "requested" {
		t.Fatalf("successful model calls = %q", seen)
	}
}

func TestCircuitSlidingWindowAndSingleRecoveryProbe(t *testing.T) {
	b := newCircuit(Endpoint{FailureThreshold: 2, FailureWindow: 10 * time.Second, CircuitCooldown: 20 * time.Second})
	now := time.Now()
	at := func(s int) time.Time { return now.Add(time.Duration(s) * time.Second) }
	acquire := func(s int, want bool) uint64 {
		t.Helper()
		gen, ok := b.acquire(at(s))
		if ok != want {
			t.Fatalf("admission at %ds = %t, want %t", s, ok, want)
		}
		return gen
	}
	b.finish(acquire(0, true), at(0), true, false)
	b.finish(acquire(10, true), at(10), true, false)  // first failure expired
	b.finish(acquire(11, true), at(11), false, false) // success resets the streak
	late := acquire(12, true)
	b.finish(acquire(12, true), at(12), true, false)
	b.finish(acquire(13, true), at(13), true, false)
	b.finish(late, at(14), false, false) // old success must not close the circuit
	acquire(32, false)
	probe := acquire(33, true)
	acquire(34, false)
	b.finish(probe, at(34), true, false)
	acquire(53, false)
	b.finish(acquire(54, true), at(54), false, true) // caller cancelled the probe
	b.finish(acquire(55, true), at(55), false, false)
	acquire(56, true)
	acquire(56, true)
}

func TestHTTPFailureThresholdSharedAcrossChatRoles(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		status := 503
		switch calls.Add(1) {
		case 1:
			status = 401
		case 2:
			status = 429
			w.Header().Set("Retry-After", "4")
		}
		http.Error(w, "upstream", status)
	}))
	defer srv.Close()
	cfg := config()
	cfg.Endpoints["a"] = Endpoint{Protocol: "openai-chat", BaseURL: srv.URL, Model: "primary", Timeout: 2 * time.Second, MaxConcurrency: 2, FailureThreshold: 2}
	cfg.Routes[DotRealtime] = []string{"b"}
	cfg.Routes[MemoryEmbedding] = []string{"b"}
	r := plugin.NewRegistry()
	m, err := RegisterModels(r, cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	q := ChatRequest{Messages: []Message{{Role: api.User, Parts: []Part{{Text: "recovered"}}}}}
	for i, role := range []Role{DotChat, DotChat, Worker, Compactor, DotChat} {
		chat, err := m.Registry.ChatFor(role, m.Chat)
		if err != nil {
			t.Fatal(err)
		}
		out, err := chat.Complete(t.Context(), q)
		if i == 0 {
			var status *ProviderHTTPError
			if !errors.As(err, &status) || status.StatusCode != 401 {
				t.Fatalf("permanent failure replayed: %v", err)
			}
			continue
		}
		if i == 1 {
			f := fault.Classify(err)
			if f == nil || f.Category() != fault.CapacityExhausted || f.Envelope("").RetryAfterSeconds != 4 || len(out.Message.Parts) != 0 {
				t.Fatalf("provider capacity must stop dispatch: %v, %v", out.Message.Parts, err)
			}
			continue
		}
		if err != nil || len(out.Message.Parts) != 1 || out.Message.Parts[0].Text != "recovered" {
			t.Fatalf("role %q result=%v err=%v", role, out, err)
		}
	}
	if calls.Load() != 4 {
		t.Fatalf("primary attempts = %d", calls.Load())
	}
}

func TestOccupiedModelSlotRejectsWithoutAlternate(t *testing.T) {
	var attempts atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()
	cfg := config()
	cfg.Endpoints["a"] = Endpoint{Protocol: "openai-chat", BaseURL: srv.URL, Model: "primary", Timeout: 3 * time.Second, MaxConcurrency: 1}
	cfg.Routes[DotRealtime], cfg.Routes[MemoryEmbedding] = []string{"b"}, []string{"b"}
	registry := plugin.NewRegistry()
	models, err := RegisterModels(registry, cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer registry.Close(context.Background())
	chat, err := models.Registry.ChatFor(DotChat, models.Chat)
	if err != nil {
		t.Fatal(err)
	}
	q := ChatRequest{Messages: []Message{{Role: api.User, Parts: []Part{{Text: "hello"}}}}}
	done := make(chan error, 1)
	go func() { _, err := chat.Complete(t.Context(), q); done <- err }()
	defer func() { close(release); <-done }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("primary was never contacted")
	}
	out, err := chat.Complete(t.Context(), q)
	if !errors.Is(err, api.ErrQuotaExceeded) || len(out.Message.Parts) != 0 || attempts.Load() != 1 {
		t.Fatalf("busy primary amplified dispatch: err=%v primary requests=%d result=%v", err, attempts.Load(), out.Message.Parts)
	}
}

func TestIncompleteNonStreamingSuccessNeverCallsAlternate(t *testing.T) {
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"partial`))
	}))
	defer primary.Close()
	cfg := config()
	cfg.Endpoints["a"] = Endpoint{Protocol: "openai-chat", BaseURL: primary.URL, Model: "first", Timeout: time.Second, MaxConcurrency: 1}
	cfg.Routes[DotRealtime] = []string{"b"}
	cfg.Routes[MemoryEmbedding] = []string{"b"}
	plugins := plugin.NewRegistry()
	m, err := RegisterModels(plugins, cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = plugins.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer plugins.Close(context.Background())
	p, err := m.Registry.ChatFor(DotChat, m.Chat)
	if err != nil {
		t.Fatal(err)
	}
	out, err := p.Complete(t.Context(), ChatRequest{Messages: []Message{{Role: api.User, Parts: []Part{{Text: "question"}}}}})
	if err == nil || fault.CanRetry(err) || len(out.Message.Parts) != 0 {
		t.Fatalf("truncated paid response accepted or replayed: %v %v", out, err)
	}
}

type scriptedStream struct {
	Loopback
	stream func(context.Context, func(ChatDelta) error) error
}

func (p scriptedStream) Stream(ctx context.Context, _ ChatRequest, emit func(ChatDelta) error) error {
	return p.stream(ctx, emit)
}

func TestNoFailoverAfterOutputOrCallerCancellation(t *testing.T) {
	for _, tc := range []struct {
		name           string
		delta          ChatDelta
		cancel, reject bool
	}{
		{name: "text", delta: ChatDelta{Text: "partial"}},
		{name: "summary", delta: ChatDelta{PublicSummary: "partial"}},
		{name: "receipt", delta: ChatDelta{Usage: &Usage{InputTokens: 7, CachedPromptTokens: 3}}},
		{name: "fragment", delta: ChatDelta{Tools: []ToolDelta{{Index: 0}}}},
		{name: "prefetch", delta: ChatDelta{ReadyTools: []ToolDelta{{Index: 0}}}},
		{name: "tool", delta: ChatDelta{ToolCalls: []ToolCall{{ID: "id"}}}},
		{name: "finish", delta: ChatDelta{FinishReason: "stop"}},
		{name: "consumer timeout", delta: ChatDelta{Text: "partial"}, reject: true},
		{name: "caller cancellation", cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			reg, err := NewRegistry(config())
			if err != nil {
				t.Fatal(err)
			}
			n := 0
			p, err := reg.ChatFor(DotChat, map[string]ChatProvider{
				"a": scriptedStream{stream: func(_ context.Context, emit func(ChatDelta) error) error {
					if tc.cancel {
						cancel()
					} else if err := emit(tc.delta); err != nil {
						return err
					}
					return fmt.Errorf("transport timeout: %w", context.DeadlineExceeded)
				}},
				"b": scriptedStream{stream: func(_ context.Context, _ func(ChatDelta) error) error { t.Fatal("attempted replay"); return nil }},
			})
			if err != nil {
				t.Fatal(err)
			}
			err = p.Stream(ctx, ChatRequest{}, func(d ChatDelta) error {
				n++
				if tc.reject {
					return context.DeadlineExceeded
				}
				return nil
			})
			if tc.cancel {
				if !errors.Is(err, context.Canceled) || n != 0 {
					t.Fatal(n, err)
				}
			} else if !errors.Is(err, context.DeadlineExceeded) || n != 1 {
				t.Fatal(n, err)
			}
			if (tc.reject || tc.cancel) && len(reg.health["a"].failures) != 0 {
				t.Fatal("charged caller failure to provider")
			}
		})
	}
}

func TestFirstTokenTimeoutStopsOnGeneratedContent(t *testing.T) {
	e := Endpoint{FirstTokenTimeout: 30 * time.Millisecond, Timeout: time.Second}
	err := e.FirstTokenStream(t.Context(), func(ChatDelta) error { return nil }, func(ctx context.Context, emit func(ChatDelta) error) error {
		if err := emit(ChatDelta{Tools: []ToolDelta{{ToolCall: ToolCall{Name: "lookup"}}}}); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * e.FirstTokenTimeout):
			return emit(ChatDelta{FinishReason: "tool_calls"})
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	err = e.FirstTokenStream(t.Context(), func(ChatDelta) error { return nil }, func(ctx context.Context, emit func(ChatDelta) error) error {
		if err := emit(ChatDelta{}); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	})
	if !errors.Is(err, ErrFirstTokenTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}
