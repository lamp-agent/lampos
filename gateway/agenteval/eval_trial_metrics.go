package agenteval

import (
	"context"
	"errors"
	"io"
	"maps"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval/replay"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/providers"
)

type evalArtifactMeter[P Profiles] struct {
	artifacts.Store
	episode *EvalTrial[P]
}

func (m *evalArtifactMeter[P]) Put(ctx context.Context, o api.Scope, sid, mime string, data []byte) (artifacts.Reference, error) {
	ref, err := m.Store.Put(ctx, o, sid, mime, data)
	if err == nil {
		m.episode.mu.Lock()
		addEvalCount(&m.episode.Metrics.ArtifactBytes, ref.Size)
		m.episode.mu.Unlock()
		m.episode.Observe("artifact.stored", map[string]any{"bytes": ref.Size, "digest": ref.SHA256})
	}
	return ref, err
}

func (m *evalArtifactMeter[P]) OpenReference(ctx context.Context, o api.Scope, sid, id string, maxBytes int64) (artifacts.Reference, io.ReadCloser, error) {
	store, ok := m.Store.(artifacts.AssetStore)
	if !ok {
		return artifacts.Reference{}, nil, api.ErrForbidden
	}
	return store.OpenReference(ctx, o, sid, id, maxBytes)
}

type meteredEvalChat[P Profiles] struct {
	client  providers.ChatProvider
	episode *EvalTrial[P]
	role    providers.Role
}

func (e *EvalTrial[P]) ModelResolver(fixture providers.ChatProvider) func(context.Context, providers.Role) (providers.ChatProvider, error) {
	return func(ctx context.Context, role providers.Role) (providers.ChatProvider, error) {
		client := fixture
		if e.Options.fixture != nil {
			client = e.Options.fixture
		}
		if e.Options.Chat != nil {
			var err error
			client, err = e.Options.Chat(ctx, role)
			if err != nil {
				return nil, err
			}
		}
		if client == nil {
			return nil, errors.New("native episode has no model")
		}
		return &meteredEvalChat[P]{client: replay.Wrap(e.Options.cassette, role, e.modelName(role, ""), client), episode: e, role: role}, nil
	}
}

func addEvalCount(total **int64, n int64) {
	if *total == nil {
		*total = new(int64)
	}
	**total += n
}

func (e *EvalTrial[P]) modelName(role providers.Role, requested string) string {
	if e.Options.fixture != nil && e.Options.fixtureModel != "" {
		return e.Options.fixtureModel
	}
	if requested != "" {
		return requested
	}
	if e.Options.Chat == nil {
		return "fixture"
	}
	if e.Options.ModelForRole != nil {
		if routed := e.Options.ModelForRole(role); routed != "" {
			return routed
		}
	}
	return e.Options.DefaultModel
}

func (m *meteredEvalChat[P]) begin(r providers.ChatRequest) int {
	e := m.episode
	if e.fixtures != nil && (len(e.fixtures.calls) == 0 || e.fixtures.staged) && m.role != providers.Compactor {
		e.fixtures.observeOffer(r)
	}
	if e.OnRequest != nil {
		e.OnRequest(r)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if m.role != providers.Compactor && e.firstInference.IsZero() {
		e.firstInference = time.Now()
	}
	if m.role != providers.Compactor || e.steps == 0 {
		e.model = e.modelName(m.role, r.Model)
	}
	e.steps++
	return e.steps
}

func (m *meteredEvalChat[P]) record(step int, r providers.ChatRequest, calls []providers.ToolCall, u *providers.Usage, ok bool) {
	e := m.episode
	if e.Options.Chat == nil && u != nil && *u == (providers.Usage{}) {
		u = nil
	}
	planned := make([]map[string]string, 0, len(calls))
	for _, c := range calls {
		planned = append(planned, map[string]string{"id": c.ID, "name": c.Name})
	}
	data := map[string]any{"step": step, "role": m.role, "model": e.modelName(m.role, r.Model), "tool_calls": planned, "completed": ok}
	if e.fixtures != nil && e.fixtures.staged && m.role != providers.Compactor {
		data["fixture_turn"] = e.fixtures.currentTurn()
	}
	if u != nil {
		e.mu.Lock()
		e.stepsWithUsage++
		if ok && e.Options.trialCost != nil {
			e.Options.trialCost(*u)
		}
		addEvalCount(&e.Metrics.PromptTokens, u.InputTokens)
		addEvalCount(&e.Metrics.CompletionTokens, u.OutputTokens)
		if u.CachedPromptTokens > 0 || u.ReportedZeroCacheHits {
			e.stepsWithCacheUsage++
			addEvalCount(&e.Metrics.CachedPromptTokens, u.CachedPromptTokens)
			data["cached_prompt_tokens"] = u.CachedPromptTokens
		}
		e.mu.Unlock()
		data["input_tokens"], data["output_tokens"] = u.InputTokens, u.OutputTokens
	}
	e.Observe("model.step", data)
}

func (m *meteredEvalChat[P]) trialContext(ctx context.Context) context.Context {
	if m.episode.Options.cassette != nil && replay.FromContext(ctx) == nil {
		// Durable replicas intentionally use their own cancellation context.
		// Restore only the evaluation lane for this isolated episode.
		ctx = replay.WithTrial(replay.WithCassette(ctx, m.episode.Options.cassette), m.episode.Request)
	}
	if m.episode.Options.cassette != nil {
		ctx = replay.BindIFCBoundary(ctx, ifc.Snapshot(ctx).BoundaryNonce)
		m.episode.mu.Lock()
		facts := maps.Clone(m.episode.seededFacts)
		m.episode.mu.Unlock()
		if len(facts) > 0 {
			ctx = replay.WithResourceCatalog(ctx, facts)
		}
	}
	return ctx
}

func (m *meteredEvalChat[P]) Complete(ctx context.Context, r providers.ChatRequest) (providers.ChatResult, error) {
	ctx = m.trialContext(ctx)
	step := m.begin(r)
	out, err := m.client.Complete(ctx, r)
	var usage *providers.Usage
	// Complete's usage is a value, so a zero value cannot distinguish a
	// missing provider field from explicit zero. Stream retains the pointer.
	if err == nil && out.Usage != (providers.Usage{}) {
		usage = &out.Usage
	}
	m.record(step, r, out.Message.ToolCalls, usage, err == nil)
	return out, err
}

func (m *meteredEvalChat[P]) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	ctx = m.trialContext(ctx)
	step := m.begin(r)
	var usage *providers.Usage
	var calls []providers.ToolCall
	err := m.client.Stream(ctx, r, func(d providers.ChatDelta) error {
		if d.Text != "" {
			e := m.episode
			e.mu.Lock()
			// Include preceding tool-only steps and their execution in time
			// to the first user-visible token of this episode.
			if e.Metrics.TTFTMS == nil && !e.firstInference.IsZero() && m.role != providers.Compactor {
				ms := float64(time.Since(e.firstInference)) / float64(time.Millisecond)
				e.Metrics.TTFTMS = &ms
			}
			e.mu.Unlock()
		}
		if d.Usage != nil {
			u := *d.Usage
			usage = &u
		}
		if len(d.ToolCalls) > 0 {
			calls = append([]providers.ToolCall(nil), d.ToolCalls...)
		}
		return emit(d)
	})
	m.record(step, r, calls, usage, err == nil)
	return err
}

// MeterChat measures a role-specific provider in the current trial.
func (e *EvalTrial[P]) MeterChat(client providers.ChatProvider, role providers.Role) providers.ChatProvider {
	return &meteredEvalChat[P]{client: client, episode: e, role: role}
}
