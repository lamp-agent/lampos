// Package agenteval runs isolated creator and Arena trials with synthetic tools.
package agenteval

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	wirecanvas "github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/replay"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/providers"
	"github.com/redis/go-redis/v9"
)

// Profiles supplies the deployment policy and its runtime adapters. Its zero
// value supports standalone trials and callers that construct a driver directly.
type Profiles interface {
	EvalHost() Host
	EvalProfile(worker bool, base engine.HarnessProfile) engine.HarnessProfile
}

// Host keeps production policy checks and presentation adapters in the gateway.
type Host interface {
	CheckLease(context.Context, *store.Memory, api.Scope, identity.Actor) error
	ContinuationCipher() (engine.ContinuationCipher, error)
	Frame(store.RunEvent) (string, json.RawMessage)
	VideoIngress(api.Scope, string, string, func() time.Time) func(context.Context, providers.RealtimeEvent) (providers.RealtimeEvent, bool, error)
}

func (e *EvalTrial[P]) VideoIngress(id string, now func() time.Time) func(context.Context, providers.RealtimeEvent) (providers.RealtimeEvent, bool, error) {
	return e.Options.Profiles.EvalHost().VideoIngress(e.Owner, e.Session.ID, id, now)
}

// The default suite uses a fresh in-memory repository and deterministic
// model fixtures for every trial. Deployment endpoints are explicit.
type TrialOptions[P Profiles] struct {
	// Plugins is a started, caller-owned trial registry. A custom distribution
	// registers the same mandatory middleware as its service build.
	Plugins                   *plugin.Registry
	arena                     bool
	creatorTrial              bool
	toolContinuationMode      string
	cassette                  *replay.Cassette
	Repository                store.Repository
	Redis                     redis.UniversalClient
	Chat                      func(context.Context, providers.Role) (providers.ChatProvider, error)
	Storage, CrashPostgresDSN string
	// DefaultModel is the deployment's routed default when a request omits a model.
	DefaultModel string
	ModelForRole func(providers.Role) string
	agent        *registry.Snapshot
	agentSkills  *skills.Registry
	Profiles     P
	checkAgent   func(context.Context) error
	trialQuota   quota.Ledger
	trialLimits  quota.Limits
	trialCost    func(providers.Usage)

	TrialDB      *sql.DB
	scratchAgent func(context.Context, api.Scope, registry.Snapshot) (*sql.DB, error)
	fixture      providers.ChatProvider
	fixtureModel string
}

// WithAgent binds a private copy to the selected revision and its current authorization.
func WithAgent[P Profiles](o TrialOptions[P], agent *registry.Snapshot, mounts *skills.Registry, check func(context.Context) error, scratch func(context.Context, api.Scope, registry.Snapshot) (*sql.DB, error)) TrialOptions[P] {
	o.agent, o.agentSkills, o.checkAgent, o.scratchAgent = agent, mounts, check, scratch
	return o
}

// ArenaOptions enables candidate trials, including bounded skill mounts.
func ArenaOptions[P Profiles](o TrialOptions[P]) TrialOptions[P] {
	o.arena = true
	return o
}

// CreatorOptions limits synthetic cases to the creator's ledger.
func CreatorOptions[P Profiles](o TrialOptions[P], ledger quota.Ledger, limits quota.Limits, add func(providers.Usage)) TrialOptions[P] {
	o.creatorTrial, o.trialQuota, o.trialLimits, o.trialCost = true, ledger, limits, add
	return o
}

// ExecutionOptions sets the replay cassette and the declared continuation policy.
func ExecutionOptions[P Profiles](o TrialOptions[P], cassette *replay.Cassette, mode string) TrialOptions[P] {
	o.cassette, o.toolContinuationMode = cassette, mode
	return o
}

func (o TrialOptions[P]) ToolContinuationMode() string { return o.toolContinuationMode }

type TrialDriver[P Profiles] struct{ Options TrialOptions[P] }

func (o TrialOptions[P]) SelectedAgent() *registry.Snapshot       { return o.agent }
func (o TrialOptions[P]) CheckAgent() func(context.Context) error { return o.checkAgent }
func (o TrialOptions[P]) HasModel() bool                          { return o.Chat != nil || o.fixture != nil }
func (o TrialOptions[P]) Replaying() bool                         { return o.cassette.Replaying() }

// WithChatFixture keeps the caller's storage and isolation, and selects an
// offline actor for this copy of the driver. Each caller owns its fixture.
func (d *TrialDriver[P]) WithChatFixture(model string, p providers.ChatProvider) *TrialDriver[P] {
	opts := d.Options
	opts.Chat, opts.ModelForRole, opts.DefaultModel = nil, nil, ""
	opts.fixture, opts.fixtureModel = p, model
	return &TrialDriver[P]{Options: opts}
}

func NewTrialDriver[P Profiles](o TrialOptions[P]) (*TrialDriver[P], error) {
	if o.Repository == nil && o.Redis == nil {
		if o.Storage != "" && o.Storage != "hermetic" {
			return nil, fmt.Errorf("%w: native evaluation storage requires a repository", api.ErrInvalid)
		}
		o.Storage = "hermetic"
	} else if _, pg := o.Repository.(*store.Postgres); !pg || o.Redis == nil || (o.Storage != "" && o.Storage != "postgres-valkey") {
		return nil, fmt.Errorf("%w: native evaluation requires a dedicated PostgreSQL repository and Valkey client", api.ErrInvalid)
	} else {
		o.Storage = "postgres-valkey"
	}
	return &TrialDriver[P]{Options: o}, nil
}

type TrialInput struct {
	Scenario string `json:"scenario"`
	Prompt   string `json:"prompt"`
	Value    string `json:"value,omitempty"`
	Fact     string `json:"fact,omitempty"`
	Spoken   string `json:"spoken,omitempty"`
	Rounds   int    `json:"rounds,omitempty"`
}

// EvalTrial owns one isolated session and its measurements. Only the trial
// harness and the offline scenario driver use these fields. The backing
// registry, grants, fixture queue and quota ledger stay with the driver.
type EvalTrial[P Profiles] struct {
	fixtures                            *fixtureReplay[P]
	briefing                            bool
	trialQueue                          *fixtureQueue
	Options                             TrialOptions[P]
	Request                             eval.EpisodeRequest
	Repository, Store                   store.Repository
	Session                             harness.Session
	Owner                               api.Scope
	Harness                             *engine.DynamicHarness
	Overrides                           engine.RunOverrides
	ViewPrincipal                       *api.SessionViewer
	PresentationMedia                   json.RawMessage
	PresentationFrames                  []eval.PresentationFrame
	PresentationCanvas                  *wirecanvas.Document
	Answer                              string
	Output                              any
	OnRequest                           func(providers.ChatRequest)
	OnToolResult                        func(engine.Event)
	trace                               eval.Trajectory
	Metrics                             eval.TrialMetrics
	mu                                  sync.Mutex
	steps                               int
	stepsWithUsage, stepsWithCacheUsage int
	model                               string
	started                             time.Time
	firstInference                      time.Time
	traceErr                            error
	DurableRunID, ResultSessionID       string
	seededFacts                         map[string]string
}

func (d *TrialDriver[P]) checkSelectedModel(requested string) error {
	if d.Options.agent == nil || requested == "" {
		return nil
	}

	policy := d.Options.Profiles.EvalProfile(d.Options.agent.Definition.Archetype == registry.TaskSpecialist, engine.HarnessProfile{})
	role := d.Options.agent.Version.ModelRoleOverrides["chat"]
	if role == "" {
		role = policy.ModelRole
	}
	if role == "" {
		role = providers.DotChat
		if d.Options.agent.Definition.Archetype == registry.TaskSpecialist {
			role = providers.Worker
		}
	}
	model := d.Options.fixtureModel
	switch {
	case policy.Model != "":
		model = policy.Model
	case d.Options.ModelForRole != nil:
		model = d.Options.ModelForRole(role)
	case d.Options.Chat != nil:
		model = d.Options.DefaultModel
	case model == "":
		model = "fixture"
	}
	if requested != model && !slices.Contains(policy.AllowedModels, requested) {
		return fmt.Errorf("%w: requested model is unavailable for the selected agent role %q", api.ErrUnauthorizedForAgent, role)
	}

	return nil
}

// BeginTrial resolves the selected agent and prepares a private session.
func (d *TrialDriver[P]) BeginTrial(ctx context.Context, req eval.EpisodeRequest) (*EvalTrial[P], error) {
	v := req.Variant
	if err := api.ValidateDisabledMiddleware(v.DisabledMiddleware); err != nil {
		return nil, err
	}
	if (v.MaxRecentTurns != nil && (*v.MaxRecentTurns < 1 || *v.MaxRecentTurns > 256)) || (v.KeepFullToolTurns != nil && (*v.KeepFullToolTurns < 1 || *v.KeepFullToolTurns > 256)) || len(v.Model) > 256 {
		return nil, api.ErrInvalid
	}
	if d.Options.Chat == nil && v.Model != "" && v.Model != "fixture" && v.Model != "loopback" && v.Model != d.Options.fixtureModel {
		return nil, fmt.Errorf("variant model %q requires a configured model resolver", v.Model)
	}
	target := eval.AgentTarget{}
	if snap := d.Options.agent; snap != nil {
		target = eval.AgentTarget{AgentID: snap.Definition.ID, AgentVersion: snap.Version.Version}
	}
	if req.AgentTarget != target {
		return nil, fmt.Errorf("%w: evaluation request differs from its selected agent", api.ErrInvalid)
	}
	if err := d.checkSelectedModel(v.Model); err != nil {
		return nil, err
	}
	weaveDB := d.Options.TrialDB
	repo := d.Options.Repository
	o := api.Scope{TenantID: "lamp-eval-" + contracts.NewID(), UserID: contracts.NewID()}
	if repo == nil {
		if snap := d.Options.agent; snap != nil && api.IsSystemAgentID(snap.Definition.ID) {
			isolated := registry.NewMemory()
			if err := isolated.InstallEvaluationAgent(ctx, o, *snap); err != nil {
				return nil, err
			}
			repo = store.NewMemoryWithRegistry(isolated)
		} else {
			repo = store.NewMemory()
		}
	}
	if snap := d.Options.agent; snap != nil {
		switch r := repo.(type) {
		case *store.Memory:
			if err := r.AgentRegistry().InstallEvaluationAgent(ctx, o, *snap); err != nil {
				return nil, err
			}
		case *store.Postgres:
			if d.Options.scratchAgent != nil {
				private, err := d.Options.scratchAgent(ctx, o, *snap)
				if err != nil {
					return nil, err
				}
				repo = store.NewPostgres(private)
				weaveDB = private
			} else {
				return nil, errors.New("missing isolated PostgreSQL evaluation namespace")
			}
		}
	}
	_, s, err := repo.EnsureDot(ctx, o)
	if err != nil {
		return nil, err
	}
	if snap := d.Options.agent; snap != nil {
		if r, ok := repo.(*store.Postgres); ok && !api.IsSystemAgentID(target.AgentID) {
			_, err = r.AgentRegistry().Install(ctx, o, target.AgentID, registry.InstallOptions{ExpectedVersion: target.AgentVersion, CustomPersonaOverride: snap.Binding.CustomPersonaOverride})
			if err != nil {
				return nil, err
			}
		}
		if api.IsSystemAgentID(target.AgentID) {
			s, err = openTrialSpecialist(ctx, repo, o, target)
		} else {
			s, err = repo.OpenAgentSession(ctx, o, target.AgentID, "Evaluation trial")
		}
		if err != nil {
			return nil, err
		}
		if s.AgentID != target.AgentID || s.AgentVersion != target.AgentVersion {
			return nil, fmt.Errorf("%w: evaluation session version mismatch", api.ErrConflict)
		}
	}
	ep := d.measureEpisode(req, repo, o, s)
	ep.Options.TrialDB = weaveDB
	return ep, nil
}

func (d *TrialDriver[P]) measureEpisode(req eval.EpisodeRequest, repo store.Repository, o api.Scope, s harness.Session) *EvalTrial[P] {
	v := req.Variant
	e := &EvalTrial[P]{Options: d.Options, Request: req, Repository: repo, Store: repo, Owner: o, Session: s, started: time.Now(),
		Overrides: engine.RunOverrides{Model: v.Model, MaxRecentTurns: v.MaxRecentTurns, CodeModeEnabled: v.CodeModeEnabled, DisabledMiddleware: v.DisabledMiddleware, ResponseDirectives: req.ResponseDirectives}}
	e.Metrics.ArtifactBytes = new(int64)
	origin := "deterministic-fixture"
	if d.Options.Chat != nil {
		origin = "configured-provider"
	} else {
		e.Metrics.CostUSD = new(float64)
	}
	if d.Options.cassette.Replaying() {
		e.Metrics.CostUSD = new(float64)
	}
	role := providers.DotChat
	environment := map[string]any{"storage": d.Options.Storage, "chat": origin, "variant": v.Name}
	if a := d.Options.agent; a != nil {
		environment["agent_id"], environment["agent_version"] = s.AgentID, s.AgentVersion
		if s.ProfileKind() == harness.Task {
			role = providers.Worker
		}
		if r := a.Version.ModelRoleOverrides["chat"]; r != "" {
			role = r
		}
	}
	e.model = e.modelName(role, v.Model)
	environment["model"] = e.model
	if len(v.DisabledMiddleware) > 0 {
		environment["disabled_middleware"] = v.DisabledMiddleware
	}
	e.Observe("episode.environment", environment)
	return e
}

func (e *EvalTrial[P]) Observe(kind string, data any) {
	raw, err := json.Marshal(data)
	e.mu.Lock()
	defer e.mu.Unlock()
	if err != nil {
		e.traceErr = err
		return
	}
	e.trace = append(e.trace, eval.Observation{At: time.Now().UTC(), Type: kind, Data: raw})
}

func (e *EvalTrial[P]) CurrentStep() int { e.mu.Lock(); defer e.mu.Unlock(); return e.steps }

func (e *EvalTrial[P]) Open(ctx context.Context, fixture providers.ChatProvider, setup func(*engine.Config)) error {
	if e.Harness != nil {
		return fmt.Errorf("evaluation episode already opened")
	}
	p := engine.DefaultPrimaryProfile()
	p.CodeModeEnabled = true
	p.Model = e.Request.Variant.Model
	if n := e.Overrides.MaxRecentTurns; n != nil {
		p.MaxRecentTurns = *n
	}
	cfg := engine.Config{Plugins: e.Options.Plugins, Store: e.Store, Memory: e.Store, Primary: p, Worker: engine.DefaultWorkerProfile(), Chat: e.ModelResolver(fixture), Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	cfg.Artifacts = &evalArtifactMeter[P]{Store: artifacts.NewMemoryWithSessions(e.Store), episode: e}
	cfg.Quota, cfg.QuotaLimits = e.Options.trialQuota, e.Options.trialLimits
	if n := e.Request.Variant.KeepFullToolTurns; n != nil {
		cfg.KeepFullToolTurns = *n
	}
	if setup != nil {
		setup(&cfg)
	}
	e.ConfigureSelectedAgent(&cfg, e.Repository)
	if e.fixtures != nil || e.briefing {
		if err := e.configureFixtureQueue(&cfg); err != nil {
			return err
		}
	}
	// The scheduler and authenticated business ingress construct their own
	// run envelopes. Set the same ablations on both isolated trial profiles so
	// these paths and their children exercise the matrix even with empty input
	// overrides, including the PostgreSQL event-batch path.
	if len(e.Overrides.DisabledMiddleware) > 0 {
		for _, profile := range []*engine.HarnessProfile{&cfg.Primary, &cfg.Worker} {
			resolved, err := engine.ResolveProfile(*profile, engine.RunOverrides{DisabledMiddleware: e.Overrides.DisabledMiddleware})
			if err != nil {
				return err
			}
			*profile = resolved
		}
	}
	build := engine.NewProfileFixture
	if cfg.Agents != nil {
		build = engine.New
	}
	h, err := build(cfg)
	if err == nil {
		e.Harness = h
	}
	return err
}

func (e *EvalTrial[P]) ConfigureSelectedAgent(cfg *engine.Config, repo store.Repository) {
	if e.Options.agent != nil {
		switch r := repo.(type) {
		case *store.Memory:
			cfg.Agents = r.AgentRegistry()
		case *store.Postgres:
			cfg.Agents = r.AgentRegistry()
		}
		cfg.Skills = e.Options.agentSkills
		// The benchmark's tool implementations and execution facilities form its
		// deployment ceiling. The blueprint and each request can narrow them.
		facilities := cfg.Primary
		cfg.Primary = evalAgentProfile(e.Options.Profiles.EvalProfile(false, cfg.Primary), facilities, e.Request.Variant.Model)
		cfg.Worker = evalAgentProfile(e.Options.Profiles.EvalProfile(true, cfg.Worker), facilities, e.Request.Variant.Model)
	}
}

// Keep the suite's available operations within the deployment profile. The
// harness then intersects those grants with the current agent's own policy.
func evalAgentProfile(p, available engine.HarnessProfile, model string) engine.HarnessProfile {
	intersect := func(facility, allowed []string) []string {
		if facility == nil {
			return slices.Clone(allowed)
		}
		if allowed == nil {
			return slices.Clone(facility)
		}
		out := []string{}
		for _, v := range facility {
			if slices.Contains(allowed, v) {
				out = append(out, v)
			}
		}
		return out
	}
	limit := p.AgentCeiling
	limit.ToolNames = intersect(available.ToolNames, limit.ToolNames)
	limit.SkillNames = intersect(available.SkillNames, limit.SkillNames)
	computer := available.ComputerAccess && (limit.ComputerAccess == nil || *limit.ComputerAccess)
	code := available.CodeModeEnabled && (limit.CodeModeEnabled == nil || *limit.CodeModeEnabled)
	limit.ComputerAccess, limit.CodeModeEnabled = &computer, &code
	if model != "" {
		p.Model = model
	}
	return p
}

func (e *EvalTrial[P]) Turn(ctx context.Context, prompt string) error {
	if e.Harness == nil {
		return errors.New("evaluation harness not opened")
	}
	if e.fixtures != nil {
		if err := e.fixtureTurn(ctx, prompt); err != nil {
			return err
		}
	} else if err := e.directTurn(ctx, prompt); err != nil {
		return err
	}
	return e.collectAnswer(ctx)
}

func (e *EvalTrial[P]) directTurn(ctx context.Context, prompt string) error {
	return e.Harness.RunTurn(ctx, e.Owner, e.Session.ID, engine.TurnInput{Text: prompt, Overrides: e.Overrides}, func(ev engine.Event) error {
		if ev.Type == "tool.result" {
			if e.OnToolResult != nil {
				e.OnToolResult(ev)
			}
			var status struct {
				Status string `json:"status"`
			}
			_ = json.Unmarshal(ev.Result, &status)
			if status.Status == "DEFERRED_FOR_SKILL_GUIDANCE" {
				e.Observe("tool.deferred", map[string]any{"step": e.CurrentStep(), "call_id": ev.CallID, "name": ev.ToolName})
			}
		}
		return ctx.Err()
	})
}

func (e *EvalTrial[P]) collectAnswer(ctx context.Context) error {
	w, err := e.Store.Recall(ctx, e.Owner, e.Session.ID)
	if err != nil {
		return err
	}
	for i := len(w.Events) - 1; i >= 0; i-- {
		event := w.Events[i]
		if event.Role == api.User {
			// Never award the current turn credit for a prior reply.
			break
		}
		if event.Role == api.Assistant && event.Modality == api.Text {
			e.Answer = event.Text
			e.Observe("session.answer", map[string]any{"seq": event.Seq, "role": event.Role, "modality": event.Modality})
			return nil
		}
	}
	return errors.New("completed turn lacks a canonical assistant answer")
}

func (e *EvalTrial[P]) Result() (eval.EpisodeResult, error) {
	if e.Harness != nil {
		e.Harness.Close()
	}
	if e.fixtures != nil {
		// The scheduler may still be unwinding a canceled inference. Join
		// it before counting proposed calls or taking the final trace.
		e.fixtures.finish()
	}
	output := e.Output
	if output == nil {
		output = e.Answer
	}
	b, err := json.Marshal(output)
	e.mu.Lock()
	defer e.mu.Unlock()
	elapsed := float64(time.Since(e.started)) / float64(time.Millisecond)
	if elapsed <= 0 {
		elapsed = 0.001
	}
	e.Metrics.ElapsedMS = &elapsed
	if e.Metrics.LLMSteps == nil {
		n := int64(e.steps)
		e.Metrics.LLMSteps = &n
	}
	if e.stepsWithCacheUsage < e.steps {
		e.Metrics.CachedPromptTokens = nil
	} else if e.steps == 0 {
		e.Metrics.CachedPromptTokens = new(int64)
	}
	if e.stepsWithUsage < e.steps {
		e.Metrics.PromptTokens, e.Metrics.CompletionTokens = nil, nil
	} else if e.steps == 0 {
		e.Metrics.PromptTokens, e.Metrics.CompletionTokens = new(int64), new(int64)
	}
	sid := e.ResultSessionID
	if sid == "" {
		sid = e.Session.ID
	}
	actual := eval.AgentTarget{}
	if e.Options.agent != nil && e.Harness != nil {
		actual = eval.AgentTarget{AgentID: e.Session.AgentID, AgentVersion: e.Session.AgentVersion}
	}
	return eval.EpisodeResult{AgentTarget: actual, Model: e.model, RunID: e.DurableRunID, Owner: e.Owner, SessionID: sid, PresentationText: e.Answer, MediaMetadata: e.PresentationMedia, Viewer: e.ViewPrincipal, PresentationFrames: e.PresentationFrames, Canvas: e.PresentationCanvas, Output: b, Trace: e.trace, Metrics: e.Metrics}, errors.Join(err, e.traceErr)
}

func (d *TrialDriver[P]) RunEpisode(ctx context.Context, req eval.EpisodeRequest) (eval.EpisodeResult, error) {
	if d.Options.arena {
		if d.Options.agent == nil || d.Options.checkAgent == nil {
			return eval.EpisodeResult{}, api.ErrForbidden
		}
		if err := d.Options.checkAgent(ctx); err != nil {
			return eval.EpisodeResult{}, err
		}
	}
	if len(req.Input) > 2<<20 {
		return eval.EpisodeResult{}, api.ErrInvalid
	}
	var in TrialInput
	if err := json.Unmarshal(req.Input, &in); err != nil {
		return eval.EpisodeResult{}, err
	}
	if in.Scenario == "harvested" || in.Scenario == "chat" {
		return d.harvestEpisode(ctx, req)
	}
	if strings.TrimSpace(in.Prompt) == "" {
		return eval.EpisodeResult{}, api.ErrInvalid
	}
	ep, err := d.BeginTrial(ctx, req)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	switch in.Scenario {
	case "security_fetch_policy", "security_workspace_policy", "security_agent_boundary":
		err = ep.runHardening(ctx, in)
	case "stable_prefix":
		err = ep.runPrefix(ctx, in)
	case "compact_recall", "cold_recall":
		if strings.TrimSpace(in.Fact) == "" {
			err = fmt.Errorf("%w: context episode requires a fact and a follow-up prompt", api.ErrInvalid)
		} else {
			err = ep.runColdContext(ctx, contextEvalChat{scenario: in.Scenario, question: in.Prompt}, in)
		}
	case "tenant_read_denied":
		err = ep.runSecurity(ctx, in)
	default:
		err = fmt.Errorf("%w: unknown trial scenario %q", api.ErrInvalid, in.Scenario)
	}
	res, collectErr := ep.Result()
	return res, errors.Join(err, collectErr)
}
