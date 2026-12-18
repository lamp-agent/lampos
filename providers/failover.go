package providers

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

var ErrFirstTokenTimeout = model.ErrFirstTokenTimeout

// A circuit belongs to one physical endpoint, across roles and request lifetimes.
// The generation fences old in-flight results across open/half-open transitions.
type circuit struct {
	mu               sync.Mutex
	threshold        int
	window, cooldown time.Duration
	failures         []time.Time
	retryAt          time.Time
	probing          bool
	generation       uint64
}

func newCircuit(e Endpoint) *circuit {
	if e.FailureThreshold == 0 {
		e.FailureThreshold = 3
	}
	if e.FailureWindow == 0 {
		e.FailureWindow = 30 * time.Second
	}
	if e.CircuitCooldown == 0 {
		e.CircuitCooldown = 30 * time.Second
	}
	return &circuit{threshold: e.FailureThreshold, window: e.FailureWindow, cooldown: e.CircuitCooldown}
}

func (b *circuit) acquire(now time.Time) (uint64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.probing || now.Before(b.retryAt) {
		return 0, false
	}
	b.probing = !b.retryAt.IsZero()
	return b.generation, true
}

func (b *circuit) finish(gen uint64, now time.Time, failed, ignored bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if gen != b.generation {
		return
	}
	probe := b.probing
	b.probing = false
	if ignored { // A caller cancellation says nothing about endpoint health.
		return
	}
	if !failed {
		b.retryAt = time.Time{}
		b.failures = b.failures[:0]
		return
	}
	for len(b.failures) > 0 && now.Sub(b.failures[0]) >= b.window {
		b.failures = b.failures[1:]
	}
	b.failures = append(b.failures, now)
	if probe || len(b.failures) >= b.threshold {
		b.failures = b.failures[:0]
		b.retryAt = now.Add(b.cooldown)
		b.generation++
	}
}

type attempt struct {
	err         error
	committed   bool
	consumerErr error
}

// Try each configured target at most once and always under the original
// request lifetime. The cooldown protects subsequent requests. A partial
// response, downstream failure or caller cancellation is never replayable.
func dispatch[T any](ctx context.Context, r *Registry, role Role, clients map[string]T, run func(T, *TokenPricing, ChatSelection) attempt) error {
	var last error
	var retries int
	var openCircuit bool
	health := r.health
	if scope, ok := traffic.FromContext(ctx); ok && scope.Class == traffic.DrillShadow {
		// A drill can exercise only fixture endpoints. Its failures and
		// successes cannot open or recover a production endpoint circuit.
		health = r.shadowHealth
	}
	for _, target := range r.routes[role] {
		if err := ctx.Err(); err != nil {
			return err
		}
		client, ok := clients[target.Name]
		if !ok || any(client) == nil {
			continue
		}
		b := health[target.Name]
		if b == nil {
			continue
		}
		gen, ok := b.acquire(time.Now())
		if !ok {
			openCircuit = true
			continue
		}
		if last != nil {
			if err := fault.WaitForAlternate(ctx, retries); err != nil {
				b.finish(gen, time.Now(), false, true)
				return err
			}
			retries++
		}
		a := run(client, target.Endpoint.Pricing, ChatSelection{Model: target.Endpoint.Model, ReasoningEffort: target.Endpoint.ReasoningEffort})
		a.err = fault.Transport(a.err)
		retry := fault.CanRetry(a.err)
		if retry && a.consumerErr == nil && ctx.Err() == nil {
			defcon.Report(ctx, defcon.Sample{Brownout: true})
		}
		b.finish(gen, time.Now(), retry, a.consumerErr != nil || ctx.Err() != nil || errors.Is(a.err, context.Canceled))
		if a.consumerErr != nil {
			return a.consumerErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !retry || a.committed {
			return a.err
		}
		last = a.err
	}
	if last != nil {
		return last
	}
	if openCircuit && ctx.Err() == nil {
		defcon.Report(ctx, defcon.Sample{Brownout: true})
	}
	return fault.New(fault.TransientUpstream, fmt.Errorf("%w for %s", ErrUnavailable, role))
}

// ChatSelection records the model and any explicitly requested effort on
// the successful attempt. A provider may still apply its own defaults.
type ChatSelection struct {
	Model           string
	ReasoningEffort string
	// ReplayedBatches counts prior assistant tool batches encoded with native
	// provider state in this successful request, regardless of calls per batch.
	ReplayedBatches int
}

type routedChat struct {
	registry *Registry
	role     Role
	clients  map[string]ChatProvider
	observed func(ChatSelection)
}

// ChatFor binds only the role's explicit endpoint list. Clients are already
// host-guarded, so each attempt retains plugin, prefix and admission checks.
func (r *Registry) ChatFor(role Role, clients map[string]ChatProvider) (ChatProvider, error) {
	return r.ObservedChatFor(role, clients, nil)
}

// ObservedChatFor reports the requested model on each successful physical
// call. A skipped or failed endpoint never supplies the model attribution.
// The callback receives no provider, connection or credential configuration.
func (r *Registry) ObservedChatFor(role Role, clients map[string]ChatProvider, observed func(string)) (ChatProvider, error) {
	var callback func(ChatSelection)
	if observed != nil {
		callback = func(selection ChatSelection) { observed(selection.Model) }
	}
	return r.ObserveChatSelection(role, clients, callback)
}

// ObserveChatSelection never discloses endpoint names, URLs or credentials.
func (r *Registry) ObserveChatSelection(role Role, clients map[string]ChatProvider, observed func(ChatSelection)) (ChatProvider, error) {
	if _, err := r.Resolve(role, func(t Target) bool { return clients[t.Name] != nil }); err != nil {
		return nil, err
	}
	return routedChat{registry: r, role: role, clients: clients, observed: observed}, nil
}

func (p routedChat) recordModel(requested string, configured ChatSelection) {
	if p.observed != nil {
		if requested != "" {
			configured.Model = requested
		}
		p.observed(configured)
	}
}

// Standard turns may use the deployment's cheaper route under pressure. A
// pinned model, isolated verifier, judge or media role keeps its own route.
func (p routedChat) dispatchRole(ctx context.Context, q ChatRequest) Role {
	if p.role == DotChat && ctx.Value(selectedRouteKey{}) != DotChat && q.Model == "" && p.registry.degradedRole != "" && defcon.Current() >= defcon.CoreSurvival {
		return p.registry.degradedRole
	}
	return p.role
}

func (p routedChat) Stream(ctx context.Context, q ChatRequest, emit func(ChatDelta) error) error {
	if emit == nil {
		return errors.New("missing stream consumer")
	}
	var selection ChatSelection
	var committed bool
	err := dispatch(ctx, p.registry, p.dispatchRole(ctx, q), p.clients, func(client ChatProvider, pricing *TokenPricing, configured ChatSelection) (a attempt) {
		request := model.TrackReplay(q, p.observed != nil)
		a.err = client.Stream(ctx, request, func(d ChatDelta) error {
			if a.consumerErr != nil {
				return a.consumerErr
			}
			if d.Text == "" && d.PublicSummary == "" && d.FinishReason == "" && d.Usage == nil &&
				len(d.Tools) == 0 && len(d.ReadyTools) == 0 && len(d.ToolCalls) == 0 {
				return nil
			}
			a.committed = true
			if d.Usage != nil {
				u := d.Usage.WithPricing(pricing)
				d.Usage = &u
			}
			a.consumerErr = emit(d)
			return a.consumerErr
		})
		if a.err == nil && a.consumerErr == nil && a.committed {
			configured.ReplayedBatches = model.ReplayedBatches(request)
			selection, committed = configured, true
		}
		return a
	})
	// Dispatch also checks cancellation after the provider returns.
	if err == nil && committed {
		p.recordModel(q.Model, selection)
	}
	return err
}

func (p routedChat) Complete(ctx context.Context, q ChatRequest) (out ChatResult, err error) {
	var selection ChatSelection
	err = dispatch(ctx, p.registry, p.dispatchRole(ctx, q), p.clients, func(client ChatProvider, pricing *TokenPricing, configured ChatSelection) attempt {
		var callErr error
		request := model.TrackReplay(q, p.observed != nil)
		out, callErr = client.Complete(ctx, request)
		out.Usage = out.Usage.WithPricing(pricing)
		if callErr == nil {
			configured.ReplayedBatches = model.ReplayedBatches(request)
			selection = configured
		}
		return attempt{err: callErr, committed: out.Usage != (Usage{}) || out.FinishReason != "" || len(out.Message.Parts) > 0 || len(out.Message.ToolCalls) > 0}
	})
	if err == nil {
		p.recordModel(q.Model, selection)
	}
	return out, err
}

type routedEmbedding struct {
	registry *Registry
	clients  map[string]EmbeddingProvider
}

type routedRerank struct {
	registry *Registry
	clients  map[string]RerankProvider
}

func (r *Registry) RerankFor(clients map[string]RerankProvider) (RerankProvider, error) {
	if _, err := r.Resolve(MemoryRerank, func(t Target) bool { return clients[t.Name] != nil }); err != nil {
		return nil, err
	}
	return routedRerank{r, clients}, nil
}

func (p routedRerank) Rerank(ctx context.Context, query string, docs []string) (scores []float64, usage Usage, err error) {
	err = dispatch(ctx, p.registry, MemoryRerank, p.clients, func(client RerankProvider, pricing *TokenPricing, _ ChatSelection) attempt {
		var callErr error
		scores, usage, callErr = client.Rerank(ctx, query, docs)
		usage = usage.WithPricing(pricing)
		return attempt{err: callErr, committed: len(scores) > 0 || usage != (Usage{})}
	})
	return scores, usage, err
}

func (r *Registry) EmbeddingFor(clients map[string]EmbeddingProvider) (EmbeddingProvider, error) {
	if _, err := r.Resolve(MemoryEmbedding, func(t Target) bool { return clients[t.Name] != nil }); err != nil {
		return nil, err
	}
	return routedEmbedding{r, clients}, nil
}

func (p routedEmbedding) Embed(ctx context.Context, in []string) (vectors [][]float32, usage Usage, err error) {
	err = dispatch(ctx, p.registry, MemoryEmbedding, p.clients, func(client EmbeddingProvider, pricing *TokenPricing, _ ChatSelection) attempt {
		var callErr error
		vectors, usage, callErr = client.Embed(ctx, in)
		usage = usage.WithPricing(pricing)
		return attempt{err: callErr, committed: len(vectors) > 0 || usage != (Usage{})}
	})
	return vectors, usage, err
}
