package engine

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	wirecanvas "github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/durable"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/middleware"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/speculative"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/harness/tools/media"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/resilience"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
	"github.com/lamp-agent/lampos/providers"
)

type Store interface {
	harness.SessionStore
	AppendEvent(context.Context, harness.SessionEvent, uint64) (harness.SessionEvent, error)
}

// SessionWriteAdmission serializes operations that must observe a consistent
// session head across model and tool calls. The callback context is canceled
// when the writer loses admission or the caller cancels.
type SessionWriteAdmission = store.SessionWriteAdmission

type SkillRegistry interface {
	Definitions(allowedSkills []string) []providers.ToolDefinition
	Invoke(ctx context.Context, owner api.Scope, allowedSkills []string, call providers.ToolCall) (json.RawMessage, error)
}

type AgentRegistry interface {
	Get(context.Context, api.Scope, string, int) (registry.Snapshot, error)
	Resolve(context.Context, api.Scope, string, int) (registry.Snapshot, error)
}

// BusinessTools dispatches only deployment-approved, revision-bound remote
// tools. The service adapter derives a fresh passport from the live lease.
type BusinessTools interface {
	Allows(harness.Session, api.RemoteToolSpec) bool
	Invoke(context.Context, harness.Session, api.RemoteToolSpec, json.RawMessage, string) (json.RawMessage, error)
}

type Config struct {
	// LegacyCheckpointWrites permits a reader-first rollout to pre-version
	// replicas. Once a run is versioned it is never silently downgraded.
	LegacyCheckpointWrites bool
	// Continuations is nil when private provider state must not be stored.
	Continuations ContinuationCipher
	// DisableUserQuestions removes ask_user when no respondent exists.
	// It does not waive approvals or change authorization for any other tool.
	DisableUserQuestions bool
	// WorkerCompartment binds background work to an authenticated drill owner.
	WorkerCompartment traffic.Compartment
	// DrillChaos belongs to an isolated shadow runtime. Live hosts leave it nil.
	DrillChaos     *chaos.Gate
	ShadowTools    *resilience.ShadowToolSink
	DrillRecorder  store.DrillToolRecorder
	ShadowVerifier ifc.CleanRoomVerifier
	// Plugins is a caller-owned, started registry with middleware.RegisterBuiltins.
	// Nil selects a private registry containing the six built-ins.
	Plugins *plugin.Registry
	// SpeculationAllowed is the live pressure gate. A nil gate disables prefetch.
	SpeculationAllowed func() bool
	Verifier           ifc.CleanRoomVerifier
	Media              *media.Service
	CaptureWorkspace   func(context.Context, api.Scope, hands.SnapshotRequest) (hands.SnapshotResult, error)
	EdgeBinding        func(context.Context, api.Scope, string) (edge.Target, error)
	EdgeCapabilities   func(context.Context, api.Scope, edge.Target) (edge.Capabilities, error)
	EdgeDispatch       func(context.Context, api.Scope, edge.Request) (edge.Response, error)
	Wakeups            pulse.Control
	NotifyReady        func(context.Context, api.Scope)
	TemporalMemory     memory.Reader
	MemoryEmbedding    providers.EmbeddingProvider
	MemoryReranker     memory.Reranker
	Quota              quota.Ledger
	QuotaLimits        quota.Limits
	AppDailyTokenQuota func(context.Context, string) (int64, error)
	BusinessTools      BusinessTools
	ToolPacks          *tools.Packs
	ExtensionTools     func(context.Context, api.Scope, string) ([]tools.RuntimeTool, error)
	// CaptureConnectorBindings pins non-secret account-set fingerprints at
	// the start of a personal turn. The runtime validates them again on use.
	CaptureConnectorBindings func(context.Context, api.Scope, []string) (map[string]string, error)
	// PulseSnapshot resolves one fixed owner-selected read from the committed
	// firing. The resulting external evidence is never exposed as a tool.
	PulseSnapshot func(context.Context, int64, []string) (json.RawMessage, *api.CalendarObservation, error)
	// CalendarPrep executes only an authenticated, approved fixed time block.
	CalendarPrep func(context.Context, api.ProactiveInboxItem) (string, error)
	// DisablePulseInbox keeps synthetic briefing trials on the publish-or-suppress contract.
	DisablePulseInbox bool
	// AuthorizeAppAgent reloads an application's current status and allowlist.
	AuthorizeAppAgent func(context.Context, api.Scope, string) error
	ApprovalTools     []string

	Agents            AgentRegistry
	MaxCrashTakeovers *int
	MaxRemoteFailures uint8
	Store             Store
	// Shared deployments must inject the same cross-process admission used by the gateway.
	// A standalone engine defaults to one in-memory admission instance.
	Admission                                                                 SessionWriteAdmission
	Durable                                                                   store.RunStore
	Liveness                                                                  durable.Liveness
	CallTaskLookup                                                            func(context.Context, harness.Session, string) (CallTaskStatus, error)
	RuntimeID                                                                 string
	LeaseTTL, LeaseHeartbeat, RunPollInterval, DrainStepTimeout               time.Duration
	BindRun                                                                   func(context.Context, store.Run, HarnessProfile) (context.Context, func(), error)
	BindClaim                                                                 func(context.Context, store.Run) (context.Context, func())
	ResumeComputer                                                            func(context.Context, api.Scope) error
	ChildGrant                                                                func(context.Context, harness.Session, harness.Session, HarnessProfile) (json.RawMessage, error)
	RefreshChildGrant                                                         func(context.Context, harness.Session, HarnessProfile, json.RawMessage) (json.RawMessage, error)
	RemoteTools                                                               RemoteJobTools
	Chat                                                                      func(context.Context, providers.Role) (providers.ChatProvider, error)
	ModelRouter                                                               *providers.Router
	Realtime                                                                  func(context.Context, providers.Role) (providers.RealtimeProvider, error)
	MediaURL                                                                  func(context.Context, api.Scope, api.Attachment) (string, error)
	Tools                                                                     harness.ToolRegistry
	Artifacts                                                                 artifacts.Store
	ActiveToolThreshold, MaxInlineToolBytes, KeepFullToolTurns, LeaseTTLTurns int
	SpawnRemote                                                               func(context.Context, harness.Session, harness.SessionEvent, SpawnRequest) (harness.Session, error)
	Memory                                                                    harness.AgentMemoryStore
	MemoryForSession                                                          func(harness.Session) harness.AgentMemoryStore
	WeaveMemory                                                               func(context.Context, store.Run, harness.Session, HarnessProfile, uint64, uint64) error
	ConsolidateMemory                                                         func(context.Context, store.Run, harness.Session, HarnessProfile) error
	Skills                                                                    SkillRegistry
	CodeMode                                                                  *codemode.Executor
	Compact                                                                   func(context.Context, harness.Session, HarnessProfile) error
	Primary, Worker                                                           HarnessProfile
	MaxSwarmFanout                                                            int
	MaxWorkers, QueueCapacity                                                 int
	TenantMaxWorkers, ClusterMaxWorkers                                       int
	Logger                                                                    *slog.Logger
}

type DynamicHarness struct {
	middleware     *middleware.Pipeline
	ownedPlugins   *plugin.Registry
	recallCache    draftRecallCache
	prefetch       *speculative.SpeculativeExecutor
	mutations      store.MutationStore
	mediaPollSlots chan struct{}
	interactive    bool

	cfg       Config
	scheduler *durable.Scheduler
	schemas   tools.SchemaCache
	ctx       context.Context
	cancel    context.CancelFunc
	slots     chan struct{}
	queues    map[parentKey][]job
	queued    int
	mu        sync.Mutex
	closed    bool
	wg        sync.WaitGroup
}

func New(cfg Config) (*DynamicHarness, error) {
	if cfg.Agents == nil {
		return nil, fmt.Errorf("%w: agent registry required", api.ErrInvalid)
	}
	return newHarness(cfg, true)
}

// NewProfileFixture runs synthetic tool profiles for protocol tests and
// benchmark fixtures. Service processes construct their kernels with New.
func NewProfileFixture(cfg Config) (*DynamicHarness, error) {
	return newHarness(cfg, false)
}

func newHarness(cfg Config, interactive bool) (*DynamicHarness, error) {
	if cfg.DrillRecorder == nil {
		cfg.DrillRecorder, _ = cfg.Durable.(store.DrillToolRecorder)
		if cfg.DrillRecorder == nil {
			cfg.DrillRecorder, _ = cfg.Store.(store.DrillToolRecorder)
		}
	}
	if err := cfg.QuotaLimits.Validate(); err != nil {
		return nil, err
	}
	if cfg.Quota == nil {
		cfg.Quota = quota.NewMemory()
	}
	if cfg.Store == nil || cfg.Chat == nil {
		return nil, fmt.Errorf("%w: store and chat resolver required", api.ErrInvalid)
	}
	if cfg.Admission == nil {
		cfg.Admission = store.NewMemoryAdmission()
	}
	for _, setting := range []struct {
		value    *int
		fallback int
	}{
		{&cfg.ActiveToolThreshold, 12}, {&cfg.MaxInlineToolBytes, 8192},
		{&cfg.KeepFullToolTurns, 3}, {&cfg.LeaseTTLTurns, 6},
	} {
		if *setting.value < 0 {
			return nil, fmt.Errorf("%w: negative context policy", api.ErrInvalid)
		}
		if *setting.value == 0 {
			*setting.value = setting.fallback
		}
	}
	if cfg.Primary.ModelRole == "" {
		cfg.Primary = withIFCSettings(DefaultPrimaryProfile(), cfg.Primary)
	}
	if cfg.Worker.ModelRole == "" {
		cfg.Worker = withIFCSettings(DefaultWorkerProfile(), cfg.Worker)
	}
	var err error
	cfg.Primary, err = ResolveProfile(cfg.Primary, RunOverrides{})
	if err != nil {
		return nil, err
	}
	cfg.Worker, err = ResolveProfile(cfg.Worker, RunOverrides{})
	if err != nil {
		return nil, err
	}
	if cfg.MaxSwarmFanout == 0 {
		cfg.MaxSwarmFanout = 8
	}
	if cfg.MaxSwarmFanout < 1 || cfg.MaxSwarmFanout > 32 {
		return nil, fmt.Errorf("%w: max_swarm_fanout", api.ErrInvalid)
	}
	if cfg.MaxWorkers == 0 {
		cfg.MaxWorkers = 4
	}
	if cfg.QueueCapacity == 0 {
		cfg.QueueCapacity = 16
	}
	// MaxWorkers sizes the local executor. Durable delegation budgets span
	// replicas, so the tenant default leaves room for a multi-node deployment.
	if cfg.TenantMaxWorkers == 0 {
		cfg.TenantMaxWorkers = max(32, cfg.MaxWorkers)
		if cfg.WorkerCompartment.Class == traffic.DrillShadow {
			// A drill runs in a dedicated executor with its own owner.
			cfg.TenantMaxWorkers = cfg.MaxWorkers
		}
	}
	if cfg.MaxWorkers < 1 || cfg.QueueCapacity < 1 || cfg.TenantMaxWorkers < 1 ||
		cfg.TenantMaxWorkers > 1<<31-1 || cfg.ClusterMaxWorkers < 0 || cfg.ClusterMaxWorkers > 1<<31-1 {
		return nil, fmt.Errorf("%w: dispatcher limits", api.ErrInvalid)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	workerCtx := context.Background()
	if cfg.WorkerCompartment != (traffic.Compartment{}) {
		workerCtx, err = traffic.WithContext(workerCtx, cfg.WorkerCompartment)
		if err != nil {
			return nil, err
		}
	}
	ctx, cancel := context.WithCancel(workerCtx)
	h := &DynamicHarness{interactive: interactive, cfg: cfg, ctx: ctx, cancel: cancel, slots: make(chan struct{}, cfg.MaxWorkers), mediaPollSlots: make(chan struct{}, min(4, cfg.MaxWorkers)), queues: make(map[parentKey][]job)}
	if err = h.initPlugins(ctx); err != nil {
		cancel()
		h.closePlugins()
		return nil, err
	}
	h.mutations, _ = cfg.Store.(store.MutationStore)
	if h.mutations == nil {
		h.mutations, _ = cfg.Durable.(store.MutationStore)
	}
	if cfg.SpeculationAllowed != nil && h.mutations != nil {
		h.prefetch = speculative.New(cfg.SpeculationAllowed)
	}
	if cfg.Durable != nil {
		if cfg.RuntimeID == "" {
			cfg.RuntimeID = uuid()
		}
		// Advisory admission pins a connection per writer. Fence admission
		// has no such cap and follows the configured worker count.
		workers := cfg.MaxWorkers
		if pool, ok := cfg.Admission.(interface{ WriterCapacity() int }); ok {
			if n := pool.WriterCapacity(); n > 0 {
				workers = min(workers, n)
			}
		}
		h.scheduler, err = durable.NewScheduler(durable.Config{Store: cfg.Durable, Liveness: cfg.Liveness, Execute: h.ExecuteRunStep, BindClaim: cfg.BindClaim, WorkerID: cfg.RuntimeID, MaxWorkers: workers, MaxCrashTakeovers: cfg.MaxCrashTakeovers, LeaseTTL: cfg.LeaseTTL, HeartbeatInterval: cfg.LeaseHeartbeat, PollInterval: cfg.RunPollInterval, DrainStepTimeout: cfg.DrainStepTimeout, Logger: cfg.Logger})
		if err != nil {
			cancel()
			h.closePlugins()
			return nil, err
		}
		if db, ok := cfg.Durable.(store.SwarmBudgetStore); ok {
			if ledger, ok := cfg.Quota.(quota.SwarmLedger); ok {
				h.wg.Add(1)
				go func() { defer h.wg.Done(); h.runSwarmAccounting(ctx, db, ledger) }()
			}
		}
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			if err := h.scheduler.Run(cfg.dispatchContext(ctx)); err != nil && ctx.Err() == nil {
				h.cfg.Logger.Error("run scheduler stopped", "error_kind", fmt.Sprintf("%T", err))
			}
		}()
	}
	return h, nil
}

func (cfg *Config) dispatchContext(ctx context.Context) context.Context {
	return store.WithDispatchCapacity(ctx, cfg.TenantMaxWorkers, cfg.QueueCapacity, cfg.ClusterMaxWorkers)
}

// NotifyRunReady is for successful admission or reactivation only. Receiving
// a peer hint calls Scheduler.Wake directly and never republishes the hint.
func (h *DynamicHarness) NotifyRunReady(ctx context.Context, owner api.Scope) {
	if h.scheduler == nil {
		return
	}
	h.scheduler.Wake()
	if h.cfg.NotifyReady != nil && h.cfg.WorkerCompartment.Class != traffic.DrillShadow {
		h.cfg.NotifyReady(ctx, owner)
	}
}

// WorkerLoad reports the local execution pool without querying storage.
// During drain, advertise no spare capacity for optional work.
func (h *DynamicHarness) WorkerLoad() (active, capacity int) {
	if h.ctx.Err() != nil || h.scheduler != nil && h.scheduler.Draining() {
		return 0, 0
	}
	if h.scheduler != nil {
		return h.scheduler.WorkerLoad()
	}
	return len(h.slots), cap(h.slots)
}

func (h *DynamicHarness) Close() {
	h.mu.Lock()
	h.closed = true
	h.cancel()
	h.mu.Unlock()
	h.wg.Wait()
	h.recallCache.clear()
	h.closePlugins()
}

type TurnInput struct {
	CallHandoff     *api.CallHandoff      `json:"-"`
	InboxApproval   *store.InboxApproval  `json:"-"`
	CanvasSelection *wirecanvas.Selection `json:"canvas_selection,omitempty"`
	Text            string
	Images          []api.Attachment
	Overrides       RunOverrides
}
type TurnRequest struct {
	untrustedDelegation bool
	delegated           bool
	Owner               api.Scope
	SessionID           string
	Text                string
	Images              []api.Attachment
	Overrides           RunOverrides
	Emit                func(RuntimeEvent) error
}

type RuntimeEvent struct {
	PersonalPulse bool            `json:"personal_pulse,omitempty"`
	Fault         *fault.Envelope `json:"fault,omitempty"`
	*PreviewEvent
	Code    string `json:"code,omitempty"`
	Type    string `json:"type"`
	EventID string `json:"event_id,omitempty"`
	// OutputArtifact is a runtime receipt. The untrusted Result field cannot mint one.
	OutputArtifact   string                   `json:"output_artifact,omitempty"`
	OutputSeq        uint64                   `json:"output_seq,omitempty"`
	Text             string                   `json:"text,omitempty"`
	SessionID        string                   `json:"session_id,omitempty"`
	Step             int                      `json:"step,omitempty"`
	CallID           string                   `json:"call_id,omitempty"`
	ToolName         string                   `json:"tool_name,omitempty"`
	Result           json.RawMessage          `json:"result,omitempty"`
	Usage            *providers.Usage         `json:"usage,omitempty"`
	PlanVerification *plan.VerificationReport `json:"plan_verification,omitempty"`
}
type Event = RuntimeEvent
type TurnDriver struct {
	Harness *DynamicHarness
}

func (h *DynamicHarness) RunTurn(ctx context.Context, owner api.Scope, id string, input TurnInput, emit func(Event) error) error {
	return (TurnDriver{h}).RunTurn(ctx, TurnRequest{Owner: owner, SessionID: id, Text: input.Text, Images: input.Images, Overrides: input.Overrides, Emit: emit})
}

// dispatchID derives stable IDs for retried operations from their ordered components.
func dispatchID(parts ...string) string {
	return harness.OperationID(parts...)
}

func uuid() string {
	var id [16]byte
	_, _ = rand.Read(id[:])
	id[6] = id[6]&15 | 64
	id[8] = id[8]&63 | 128
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
}

func (h *DynamicHarness) append(ctx context.Context, s *harness.Session, e harness.SessionEvent) (harness.SessionEvent, error) {
	if e.ID == "" {
		e.ID = uuid()
	}
	e.SessionID = s.ID
	e.Owner = s.Owner
	e.DotID = s.DotID
	var stored harness.SessionEvent
	for {
		e.Seq = s.LastSeq + 1
		if err := e.ValidateNext(*s); err != nil {
			return harness.SessionEvent{}, err
		}
		e.ExpectedLineageRevision = &s.LineageRevision
		var err error
		stored, err = h.cfg.Store.AppendEvent(ctx, e, s.LastSeq)
		if err == nil {
			break
		}
		if !errors.Is(err, api.ErrConflict) {
			return harness.SessionEvent{}, err
		}
		latest, err := store.AdvancedCanvasHead(ctx, h.cfg.Store, *s)
		if err != nil {
			return harness.SessionEvent{}, err
		}
		*s = latest
	}
	// Replaying a stable transcript ID can return an earlier committed event.
	if stored.Seq > s.LastSeq && s.ActiveHeadSeqNo != nil {
		s.LineageRevision++
		s.ActiveHeadSeqNo = nil
	}
	s.LastSeq = max(s.LastSeq, stored.Seq)
	return stored, nil
}
