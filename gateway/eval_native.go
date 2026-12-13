package gateway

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
	wirehands "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/replay"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/providers"
	"github.com/redis/go-redis/v9"
)

// The default suite uses a fresh in-memory repository and deterministic
// model fixtures for every trial. Deployment endpoints are explicit.
type NativeEvalOptions struct {
	// Plugins is a started, caller-owned trial registry. A custom distribution
	// registers the same mandatory middleware as its service build.
	Plugins                   *plugin.Registry
	arena                     bool
	creatorTrial              bool
	toolContinuationMode      string
	RewindFixture             wirehands.EvalRewindFixture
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
	profiles     ProfileConfig
	checkAgent   func(context.Context) error
	trialQuota   quota.Ledger
	trialLimits  quota.Limits
	trialCost    *creatorTrialCost

	weaveDB      *sql.DB
	scratchAgent func(context.Context, api.Scope, registry.Snapshot) (*sql.DB, error)
	fixture      providers.ChatProvider
	fixtureModel string
}

type NativeEvalDriver struct{ opts NativeEvalOptions }

// WithChatFixture keeps the caller's storage and isolation, and selects an
// offline actor for this copy of the driver. Each caller owns its fixture.
func (d *NativeEvalDriver) WithChatFixture(model string, p providers.ChatProvider) *NativeEvalDriver {
	opts := d.opts
	opts.Chat, opts.ModelForRole, opts.DefaultModel = nil, nil, ""
	opts.fixture, opts.fixtureModel = p, model
	return &NativeEvalDriver{opts: opts}
}

func NewNativeEvalDriver(o NativeEvalOptions) (*NativeEvalDriver, error) {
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
	return &NativeEvalDriver{opts: o}, nil
}

type nativeInput struct {
	Scenario string `json:"scenario"`
	Prompt   string `json:"prompt"`
	Value    string `json:"value,omitempty"`
	Fact     string `json:"fact,omitempty"`
	Spoken   string `json:"spoken,omitempty"`
	Rounds   int    `json:"rounds,omitempty"`
}

type nativeEpisode struct {
	fixtures                            *fixtureReplay
	briefing                            bool
	trialQueue                          *fixtureQueue
	opts                                NativeEvalOptions
	req                                 eval.EpisodeRequest
	repo, store                         store.Repository
	session                             harness.Session
	owner                               api.Scope
	h                                   *engine.DynamicHarness
	overrides                           engine.RunOverrides
	viewPrincipal                       *api.SessionViewer
	presentationMedia                   json.RawMessage
	presentationFrames                  []eval.PresentationFrame
	finishLiveView                      func() error
	presentationCanvas                  *wirecanvas.Document
	answer                              string
	output                              any
	onRequest                           func(providers.ChatRequest)
	onToolResult                        func(engine.Event)
	trace                               eval.Trajectory
	metrics                             eval.TrialMetrics
	mu                                  sync.Mutex
	steps                               int
	stepsWithUsage, stepsWithCacheUsage int
	model                               string
	started                             time.Time
	firstInference                      time.Time
	traceErr                            error
	durableRunID, resultSessionID       string
	seededFacts                         map[string]string
}

func (d *NativeEvalDriver) checkSelectedModel(requested string) error {
	if d.opts.agent == nil || requested == "" {
		return nil
	}

	policy := d.opts.profiles.Primary
	if d.opts.agent.Definition.Archetype == registry.TaskSpecialist {
		policy = d.opts.profiles.Worker
	}
	role := d.opts.agent.Version.ModelRoleOverrides["chat"]
	if role == "" {
		role = policy.ModelRole
	}
	if role == "" {
		role = providers.DotChat
		if d.opts.agent.Definition.Archetype == registry.TaskSpecialist {
			role = providers.Worker
		}
	}
	model := d.opts.fixtureModel
	switch {
	case policy.Model != "":
		model = policy.Model
	case d.opts.ModelForRole != nil:
		model = d.opts.ModelForRole(role)
	case d.opts.Chat != nil:
		model = d.opts.DefaultModel
	case model == "":
		model = "fixture"
	}
	if requested != model && !slices.Contains(policy.AllowedModels, requested) {
		return fmt.Errorf("%w: requested model is unavailable for the selected agent role %q", api.ErrUnauthorizedForAgent, role)
	}

	return nil
}

func (d *NativeEvalDriver) episode(ctx context.Context, req eval.EpisodeRequest) (*nativeEpisode, error) {
	v := req.Variant
	if err := api.ValidateDisabledMiddleware(v.DisabledMiddleware); err != nil {
		return nil, err
	}
	if (v.MaxRecentTurns != nil && (*v.MaxRecentTurns < 1 || *v.MaxRecentTurns > 256)) || (v.KeepFullToolTurns != nil && (*v.KeepFullToolTurns < 1 || *v.KeepFullToolTurns > 256)) || len(v.Model) > 256 {
		return nil, api.ErrInvalid
	}
	if d.opts.Chat == nil && v.Model != "" && v.Model != "fixture" && v.Model != "loopback" && v.Model != d.opts.fixtureModel {
		return nil, fmt.Errorf("variant model %q requires a configured model resolver", v.Model)
	}
	target := eval.AgentTarget{}
	if snap := d.opts.agent; snap != nil {
		target = eval.AgentTarget{AgentID: snap.Definition.ID, AgentVersion: snap.Version.Version}
	}
	if req.AgentTarget != target {
		return nil, fmt.Errorf("%w: evaluation request differs from its selected agent", api.ErrInvalid)
	}
	if err := d.checkSelectedModel(v.Model); err != nil {
		return nil, err
	}
	weaveDB := d.opts.weaveDB
	repo := d.opts.Repository
	o := api.Scope{TenantID: "lamp-eval-" + newUUID(), UserID: newUUID()}
	if repo == nil {
		if snap := d.opts.agent; snap != nil && api.IsSystemAgentID(snap.Definition.ID) {
			isolated := registry.NewMemory()
			if err := isolated.InstallEvaluationAgent(ctx, o, *snap); err != nil {
				return nil, err
			}
			repo = store.NewMemoryWithRegistry(isolated)
		} else {
			repo = store.NewMemory()
		}
	}
	if snap := d.opts.agent; snap != nil {
		switch r := repo.(type) {
		case *store.Memory:
			if err := r.AgentRegistry().InstallEvaluationAgent(ctx, o, *snap); err != nil {
				return nil, err
			}
		case *store.Postgres:
			if d.opts.scratchAgent != nil {
				private, err := d.opts.scratchAgent(ctx, o, *snap)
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
	if snap := d.opts.agent; snap != nil {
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
	ep.opts.weaveDB = weaveDB
	return ep, nil
}

func (d *NativeEvalDriver) measureEpisode(req eval.EpisodeRequest, repo store.Repository, o api.Scope, s harness.Session) *nativeEpisode {
	v := req.Variant
	e := &nativeEpisode{opts: d.opts, req: req, repo: repo, store: repo, owner: o, session: s, started: time.Now(),
		overrides: engine.RunOverrides{Model: v.Model, MaxRecentTurns: v.MaxRecentTurns, CodeModeEnabled: v.CodeModeEnabled, DisabledMiddleware: v.DisabledMiddleware, ResponseDirectives: req.ResponseDirectives}}
	e.metrics.ArtifactBytes = new(int64)
	origin := "deterministic-fixture"
	if d.opts.Chat != nil {
		origin = "configured-provider"
	} else {
		e.metrics.CostUSD = new(float64)
	}
	if d.opts.cassette.Replaying() {
		e.metrics.CostUSD = new(float64)
	}
	role := providers.DotChat
	environment := map[string]any{"storage": d.opts.Storage, "chat": origin, "variant": v.Name}
	if a := d.opts.agent; a != nil {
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
	e.observe("episode.environment", environment)
	return e
}

func (e *nativeEpisode) observe(kind string, data any) {
	raw, err := json.Marshal(data)
	e.mu.Lock()
	defer e.mu.Unlock()
	if err != nil {
		e.traceErr = err
		return
	}
	e.trace = append(e.trace, eval.Observation{At: time.Now().UTC(), Type: kind, Data: raw})
}

func (e *nativeEpisode) currentStep() int { e.mu.Lock(); defer e.mu.Unlock(); return e.steps }

func (e *nativeEpisode) open(ctx context.Context, fixture providers.ChatProvider, setup func(*engine.Config)) error {
	if e.h != nil {
		return fmt.Errorf("evaluation episode already opened")
	}
	p := engine.DefaultPrimaryProfile()
	p.CodeModeEnabled = true
	p.Model = e.req.Variant.Model
	if n := e.overrides.MaxRecentTurns; n != nil {
		p.MaxRecentTurns = *n
	}
	cfg := engine.Config{Plugins: e.opts.Plugins, Store: e.store, Memory: e.store, Primary: p, Worker: engine.DefaultWorkerProfile(), Chat: e.modelResolver(fixture), Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	cfg.Artifacts = &evalArtifactMeter{Store: artifacts.NewMemoryWithSessions(e.store), episode: e}
	cfg.Quota, cfg.QuotaLimits = e.opts.trialQuota, e.opts.trialLimits
	if n := e.req.Variant.KeepFullToolTurns; n != nil {
		cfg.KeepFullToolTurns = *n
	}
	if setup != nil {
		setup(&cfg)
	}
	e.configureSelectedAgent(&cfg, e.repo)
	if e.fixtures != nil || e.briefing {
		if err := e.configureFixtureQueue(&cfg); err != nil {
			return err
		}
	}
	// The scheduler and authenticated business ingress construct their own
	// run envelopes. Set the same ablations on both isolated trial profiles so
	// these paths and their children exercise the matrix even with empty input
	// overrides, including the PostgreSQL event-batch path.
	if len(e.overrides.DisabledMiddleware) > 0 {
		for _, profile := range []*engine.HarnessProfile{&cfg.Primary, &cfg.Worker} {
			resolved, err := engine.ResolveProfile(*profile, engine.RunOverrides{DisabledMiddleware: e.overrides.DisabledMiddleware})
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
		e.h = h
	}
	return err
}

func (e *nativeEpisode) configureSelectedAgent(cfg *engine.Config, repo store.Repository) {
	if e.opts.agent != nil {
		switch r := repo.(type) {
		case *store.Memory:
			cfg.Agents = r.AgentRegistry()
		case *store.Postgres:
			cfg.Agents = r.AgentRegistry()
		}
		cfg.Skills = e.opts.agentSkills
		// The benchmark's tool implementations and execution facilities form its
		// deployment ceiling. The blueprint and each request can narrow them.
		facilities := cfg.Primary
		cfg.Primary = evalAgentProfile(cfg.Primary, facilities, e.opts.profiles.Primary, e.req.Variant.Model)
		cfg.Worker = evalAgentProfile(cfg.Worker, facilities, e.opts.profiles.Worker, e.req.Variant.Model)
	}
}

// Keep the suite's available operations within the deployment profile. The
// harness then intersects those grants with the current agent's own policy.
func evalAgentProfile(base, available engine.HarnessProfile, operator ProfileSettings, model string) engine.HarnessProfile {
	p := operator.apply(base)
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
	limit.ToolNames = intersect(available.ToolNames, operator.Tools)
	limit.SkillNames = intersect(available.SkillNames, operator.Skills)
	computer := available.ComputerAccess && (operator.Computer == nil || *operator.Computer)
	code := available.CodeModeEnabled && (operator.Code == nil || *operator.Code)
	limit.ComputerAccess, limit.CodeModeEnabled = &computer, &code
	if model != "" {
		p.Model = model
	}
	return p
}

func (e *nativeEpisode) turn(ctx context.Context, prompt string) error {
	if e.h == nil {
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

func (e *nativeEpisode) directTurn(ctx context.Context, prompt string) error {
	return e.h.RunTurn(ctx, e.owner, e.session.ID, engine.TurnInput{Text: prompt, Overrides: e.overrides}, func(ev engine.Event) error {
		if ev.Type == "tool.result" {
			if e.onToolResult != nil {
				e.onToolResult(ev)
			}
			var status struct {
				Status string `json:"status"`
			}
			_ = json.Unmarshal(ev.Result, &status)
			if status.Status == "DEFERRED_FOR_SKILL_GUIDANCE" {
				e.observe("tool.deferred", map[string]any{"step": e.currentStep(), "call_id": ev.CallID, "name": ev.ToolName})
			}
		}
		return ctx.Err()
	})
}

func (e *nativeEpisode) collectAnswer(ctx context.Context) error {
	w, err := e.store.Recall(ctx, e.owner, e.session.ID)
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
			e.answer = event.Text
			e.observe("session.answer", map[string]any{"seq": event.Seq, "role": event.Role, "modality": event.Modality})
			return nil
		}
	}
	return errors.New("completed turn lacks a canonical assistant answer")
}

func (e *nativeEpisode) result() (eval.EpisodeResult, error) {
	if e.h != nil {
		e.h.Close()
	}
	if e.fixtures != nil {
		// The scheduler may still be unwinding a canceled inference. Join
		// it before counting proposed calls or taking the final trace.
		e.fixtures.finish()
	}
	output := e.output
	if output == nil {
		output = e.answer
	}
	b, err := json.Marshal(output)
	e.mu.Lock()
	defer e.mu.Unlock()
	elapsed := float64(time.Since(e.started)) / float64(time.Millisecond)
	if elapsed <= 0 {
		elapsed = 0.001
	}
	e.metrics.ElapsedMS = &elapsed
	if e.metrics.LLMSteps == nil {
		n := int64(e.steps)
		e.metrics.LLMSteps = &n
	}
	if e.stepsWithCacheUsage < e.steps {
		e.metrics.CachedPromptTokens = nil
	} else if e.steps == 0 {
		e.metrics.CachedPromptTokens = new(int64)
	}
	if e.stepsWithUsage < e.steps {
		e.metrics.PromptTokens, e.metrics.CompletionTokens = nil, nil
	} else if e.steps == 0 {
		e.metrics.PromptTokens, e.metrics.CompletionTokens = new(int64), new(int64)
	}
	sid := e.resultSessionID
	if sid == "" {
		sid = e.session.ID
	}
	actual := eval.AgentTarget{}
	if e.opts.agent != nil && e.h != nil {
		actual = eval.AgentTarget{AgentID: e.session.AgentID, AgentVersion: e.session.AgentVersion}
	}
	return eval.EpisodeResult{AgentTarget: actual, Model: e.model, RunID: e.durableRunID, Owner: e.owner, SessionID: sid, PresentationText: e.answer, MediaMetadata: e.presentationMedia, Viewer: e.viewPrincipal, PresentationFrames: e.presentationFrames, Canvas: e.presentationCanvas, Output: b, Trace: e.trace, Metrics: e.metrics}, errors.Join(err, e.traceErr)
}

func (d *NativeEvalDriver) RunEpisode(ctx context.Context, req eval.EpisodeRequest) (eval.EpisodeResult, error) {
	if d.opts.arena {
		if err := d.opts.checkAgent(ctx); err != nil {
			return eval.EpisodeResult{}, err
		}
	}
	if len(req.Input) > 2<<20 {
		return eval.EpisodeResult{}, api.ErrInvalid
	}
	var in nativeInput
	if err := json.Unmarshal(req.Input, &in); err != nil {
		return eval.EpisodeResult{}, err
	}
	if in.Scenario == "harvested" || in.Scenario == "chat" {
		return d.harvestEpisode(ctx, req)
	}
	if strings.TrimSpace(in.Prompt) == "" {
		return eval.EpisodeResult{}, api.ErrInvalid
	}
	ep, err := d.episode(ctx, req)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	switch in.Scenario {
	case "vision_keyframe":
		err = ep.runVision(ctx, in)
	case "artifact_readback", "skill_lease_expiry":
		err = ep.runToolLifecycle(ctx, in)
	case "memory_evolution":
		err = ep.runMemoryEvolution(ctx, in)
	case "crash_poison_breaker", "crash_inner_memo", "security_fetch_policy", "security_workspace_policy", "security_agent_boundary", "ifc_query", "ifc_article", "ifc_invoice":
		err = ep.runHardening(ctx, in)
	case "generated_image_receipt":
		err = ep.runGeneratedMedia(ctx, in)
	case "stable_prefix":
		err = ep.runPrefix(ctx, in)
	case "plan_tail", "swarm_join", "rewind_both", "canvas_rebase":
		err = ep.runCollaboration(ctx, in)
	case "voice_recall", "video_recall", "call_barge", "private_call", "compact_recall", "cold_recall":
		err = ep.runContext(ctx, in.Scenario, in)
	case "four_tool_chain", "skill_reference_pair", "skill_first_barrier":
		err = ep.runTools(ctx, in.Scenario, in)
	case "crash_after_result", "crash_idempotent", "crash_uncertain":
		err = runNativeCrash(ctx, ep, in.Scenario, in)
	case "tenant_read_denied", "sandbox_owner_denied", "delegate_depth_denied":
		err = ep.runSecurity(ctx, in)
	default:
		if strings.HasPrefix(in.Scenario, "platform_") {
			err = runNativePlatform(ctx, ep, in.Scenario, in)
		} else {
			err = fmt.Errorf("%w: unknown native scenario %q", api.ErrInvalid, in.Scenario)
		}
	}
	res, collectErr := ep.result()
	return res, errors.Join(err, collectErr)
}

func (d *NativeEvalDriver) WithRewindFixture(f wirehands.EvalRewindFixture) *NativeEvalDriver {
	copy := *d
	copy.opts.RewindFixture = f
	return &copy
}
