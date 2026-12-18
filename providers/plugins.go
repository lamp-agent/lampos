package providers

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/providers/anthropic"
	"github.com/lamp-agent/lampos/providers/gemini"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"github.com/lamp-agent/lampos/providers/openai"
)

// ProviderPlugin is the SlotProvider contract for chat. Additional families use
// separate typed interfaces, so a chat adapter need not implement media or STS.
type ProviderPlugin interface {
	plugin.Plugin
	ChatProvider
}
type EmbeddingPlugin interface {
	plugin.Plugin
	EmbeddingProvider
}
type RealtimePlugin interface {
	plugin.Plugin
	RealtimeProvider
}

type chatAdapter struct {
	plugin.Base
	ChatProvider
}
type embeddingAdapter struct {
	plugin.Base
	EmbeddingProvider
}
type rerankAdapter struct {
	plugin.Base
	RerankProvider
}
type realtimeAdapter struct {
	plugin.Base
	RealtimeProvider
}

func (p realtimeAdapter) SupportsRealtimeBudget() bool {
	return supportsRealtimeBudget(p.RealtimeProvider)
}

// BuiltinBase identifies an endpoint without exposing operator-supplied endpoint
// names, model identifiers, credential references or URLs on the inspection API.
func BuiltinBase(family, protocol, endpoint string) plugin.Base {
	sum := sha256.Sum256([]byte(endpoint))
	return plugin.Base{Name: fmt.Sprintf("provider.%s.%s.%x", family, protocol, sum[:8]), Slot: plugin.SlotProvider}
}

// ResolvePlugin binds an explicit endpoint ID once at startup. Payloads and
// model output cannot select adapters. A wrong family never silently falls back.
func ResolvePlugin[T plugin.Plugin](r *plugin.Registry, id string) (T, error) {
	var zero T
	if r != nil && id != "" {
		x, _ := r.LookupKind(id, plugin.SlotProvider)
		if p, ok := x.(T); ok {
			return p, nil
		}
	}
	return zero, fmt.Errorf("%w: missing or incompatible provider plugin %q", ErrUnavailable, id)
}

type Models struct {
	Registry  *Registry
	Chat      map[string]ChatProvider
	Embedding map[string]EmbeddingProvider
	Rerank    map[string]RerankProvider
	Realtime  map[string]RealtimeProvider
}

// RegisterModels binds the configured endpoints to the host registry before
// Start. Composed STS reuses the guarded chat route, including its slot limit.
func RegisterModels(r *plugin.Registry, cfg Config, client *http.Client, lookup func(string) string) (*Models, error) {
	if r == nil {
		return nil, ErrUnavailable
	}
	routes, err := NewRegistry(cfg)
	if err != nil {
		return nil, err
	}
	out := &Models{Registry: routes, Chat: make(map[string]ChatProvider), Embedding: make(map[string]EmbeddingProvider), Rerank: make(map[string]RerankProvider)}
	for name, e := range cfg.Endpoints {
		var chat ChatProvider
		var embed EmbeddingProvider
		var err error
		switch e.Protocol {
		case "loopback":
			chat = Loopback{}
			if slices.Contains(cfg.Routes[MemoryEmbedding], name) {
				embed = Loopback{}
			}
		case "openai-chat", "ollama":
			chat, err = NewOpenAIHTTP(e, client, lookup)
		case "openai-responses":
			chat, err = openai.NewResponses(e, client, lookup)
		case "anthropic", "anthropic-messages":
			chat, err = anthropic.New(e, client, lookup)
		case "gemini", "google-gemini":
			chat, err = gemini.New(e, client, lookup)
		case "openai-embeddings":
			embed, err = NewOpenAIHTTP(e, client, lookup)
		case "gemini-embeddings":
			embed, err = gemini.New(e, client, lookup)
		case "rerank":
			p, err := NewOpenAIHTTP(e, client, lookup)
			if err != nil {
				return nil, fmt.Errorf("initialize endpoint %s: %w", name, err)
			}
			a := rerankAdapter{BuiltinBase("rerank", e.Protocol, name), p}
			if err := r.Register(a, nil, plugin.WithTimeout(e.Timeout)); err != nil {
				return nil, err
			}
			out.Rerank[name] = guardedRerank{binding: newBinding(r, a.ID(), e), p: p}
		}
		if err != nil {
			return nil, fmt.Errorf("initialize endpoint %s: %w", name, err)
		}
		if chat != nil || e.Protocol == "plugin-chat" {
			id := e.PluginID
			if chat != nil {
				a := chatAdapter{BuiltinBase("chat", e.Protocol, name), chat}
				if err := r.Register(a, nil, plugin.WithTimeout(e.Timeout)); err != nil {
					return nil, err
				}
				id = a.ID()
			}
			p, err := ResolvePlugin[ProviderPlugin](r, id)
			if err != nil {
				return nil, err
			}
			out.Chat[name] = guardedChat{binding: newBinding(r, id, e), p: p, endpoint: e}
		}
		if embed != nil || e.Protocol == "plugin-embeddings" {
			id := e.PluginID
			if embed != nil {
				a := embeddingAdapter{BuiltinBase("embedding", e.Protocol, name), embed}
				if err := r.Register(a, nil, plugin.WithTimeout(e.Timeout)); err != nil {
					return nil, err
				}
				id = a.ID()
			}
			p, err := ResolvePlugin[EmbeddingPlugin](r, id)
			if err != nil {
				return nil, err
			}
			out.Embedding[name] = guardedEmbedding{binding: newBinding(r, id, e), p: p}
		}
	}
	out.Realtime, err = registerRealtime(r, cfg, out.Chat, client, lookup)
	if err != nil {
		return nil, err
	}
	return out, nil
}

type binding struct {
	r       *plugin.Registry
	id      string
	timeout time.Duration
	slots   chan struct{}
	model   string
}

func newBinding(r *plugin.Registry, id string, e Endpoint) binding {
	b := binding{r: r, id: id, timeout: e.Timeout}
	// Native transports already own their admission semaphores.
	if e.PluginID != "" {
		b.slots = make(chan struct{}, e.MaxConcurrency)
		b.model = e.Model
	}
	return b
}

func (b binding) admit(ctx context.Context, f func(context.Context) error) error {
	if b.slots == nil {
		return f(ctx)
	}
	if err := model.AcquireSlot(ctx, b.slots); err != nil {
		return err
	}
	defer func() { <-b.slots }()
	return f(model.PluginContext(ctx))
}

type guardedChat struct {
	binding
	p        ProviderPlugin
	endpoint Endpoint
}

// Canonicalization and input ownership live on the host side of the boundary.
func (g guardedChat) prepareChat(q ChatRequest) (ChatRequest, error) {
	var err error
	if q.Model == "" {
		q.Model = g.model
	}
	q.Tools, err = CanonicalTools(q.Tools)
	q.Messages = cloneMessages(q.Messages)
	// Only the native adapters understand the private replay contract. Keep
	// it out of extension input and ignore any extension-supplied receipt.
	if g.endpoint.Protocol == "plugin-chat" {
		q = model.TrackReplay(q, false)
		for i := range q.Messages {
			q.Messages[i].Continuation = nil
		}
	}
	if q.ToolChoice != nil {
		choice := *q.ToolChoice
		q.ToolChoice = &choice
	}
	return q, err
}

func cloneMessages(in []Message) []Message {
	out := slices.Clone(in)
	for i := range out {
		out[i].Parts = slices.Clone(in[i].Parts)
		out[i].ToolCalls = slices.Clone(in[i].ToolCalls)
	}
	return out
}

func (g guardedChat) Complete(ctx context.Context, q ChatRequest) (ChatResult, error) {
	q, err := g.prepareChat(q)
	if err != nil {
		return ChatResult{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	return plugin.Invoke(ctx, g.r, g.id, "complete", func(c context.Context) (v ChatResult, err error) {
		err = g.admit(c, func(c context.Context) error {
			v, err = g.p.Complete(c, q)
			if g.endpoint.Protocol == "plugin-chat" {
				v.Message.Continuation = nil
			}
			return err
		})
		return v, err
	})
}

func (g guardedChat) Stream(ctx context.Context, q ChatRequest, emit func(ChatDelta) error) error {
	q, err := g.prepareChat(q)
	if err != nil {
		return err
	}
	if emit == nil {
		return fmt.Errorf("missing stream consumer")
	}
	// Native HTTP transports also serve direct clients and own their timers.
	if model.NativeHTTPChat(g.endpoint.Protocol) {
		return g.stream(ctx, q, emit)
	}
	return g.endpoint.FirstTokenStream(ctx, emit, func(c context.Context, callback func(ChatDelta) error) error {
		return g.stream(c, q, callback)
	})
}

func (g guardedChat) stream(ctx context.Context, q ChatRequest, emit func(ChatDelta) error) error {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	// A plugin may ignore cancellation. Serialize callbacks and close the
	// consumer before returning so a late delta cannot enter a finished turn.
	var mu sync.Mutex
	closed := false
	defer func() { mu.Lock(); closed = true; mu.Unlock() }()
	return g.r.Call(ctx, g.id, "stream", func(c context.Context) error {
		return g.admit(c, func(c context.Context) error {
			return g.p.Stream(c, q, func(d ChatDelta) error {
				mu.Lock()
				defer mu.Unlock()
				if closed {
					return context.Canceled
				}
				if err := c.Err(); err != nil {
					return err
				}
				if g.endpoint.Protocol == "plugin-chat" {
					d.Continuation = nil
				}
				return emit(d)
			})
		})
	})
}

type guardedEmbedding struct {
	binding
	p EmbeddingPlugin
}

type guardedRerank struct {
	binding
	p RerankProvider
}

func (g guardedRerank) Rerank(ctx context.Context, query string, docs []string) ([]float64, Usage, error) {
	type result struct {
		scores []float64
		usage  Usage
	}
	out, err := plugin.Invoke(ctx, g.r, g.id, "rerank", func(c context.Context) (v result, err error) {
		v.scores, v.usage, err = g.p.Rerank(c, query, docs)
		return v, err
	})
	return out.scores, out.usage, err
}

type embeddingResult struct {
	vectors [][]float32
	usage   Usage
}

func (g guardedEmbedding) Embed(ctx context.Context, in []string) ([][]float32, Usage, error) {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	input := slices.Clone(in)
	out, err := plugin.Invoke(ctx, g.r, g.id, "embed", func(c context.Context) (v embeddingResult, err error) {
		err = g.admit(c, func(c context.Context) error {
			v.vectors, v.usage, err = g.p.Embed(c, input)
			return err
		})
		return v, err
	})
	return out.vectors, out.usage, err
}
