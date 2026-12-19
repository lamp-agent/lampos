package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"regexp"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/computer/edge/routing"
	evalstorage "github.com/lamp-agent/lampos/eval/storage"
	"github.com/lamp-agent/lampos/gateway/agenteval"
	"github.com/lamp-agent/lampos/gateway/calls"
	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/gateway/preview"
	"github.com/lamp-agent/lampos/gateway/speculative"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/middleware"
	"github.com/lamp-agent/lampos/harness/quota"
	agentreg "github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/tools/media"
	"github.com/lamp-agent/lampos/pkg/admission"
	"github.com/lamp-agent/lampos/pkg/compliance"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/pkg/plugin"
	extstore "github.com/lamp-agent/lampos/pkg/plugin/extension/store"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/mediagen"
	"github.com/lamp-agent/lampos/realtime"
	"github.com/lamp-agent/lampos/scheduler"
	"github.com/redis/go-redis/v9"
)

type service struct {
	oidc                  *oidcService
	connectorVault        *connectors.Vault
	channels              *channelService
	drills                *drillRouter
	shadowOnly            bool
	stopPluginHealth      func()
	appInventory          func(context.Context) []plugin.Descriptor
	plugins               *plugin.Registry
	extensions            extstore.Store
	standaloneMCP         extstore.MemoryMCPHub
	outboundMCP           *connectors.MCPComposite
	pulseHost             *scheduler.Host
	interopLedger         quota.Ledger
	interopPolicy         interopPolicyStore
	interopTasks          interopTaskMemory
	budget                *speculative.SpeculationBudgetGuard
	ingressHints          speculative.Limiter
	runtimeHints          speculative.Limiter
	prewarms              speculative.Coordinator
	stopMediaPoll         func()
	streams               *admission.StreamGate
	edgeRegistry          edge.Registry
	edgeAccess            *edgeAccess
	edgeDB                *sql.DB
	edgeRouter            *routing.Router
	edgePeers             *routing.ValkeyDirectory
	stopEdgeAdvertisement func()
	edgeVerifier          *identity.EdgeVerifier
	edgePeerHTTP          *http.Client
	pulse                 pulse.Control
	runtimePulse          pulse.Control
	stopPulses            func()
	stopReadySubscription func()
	preview               *preview.Host
	businessTools         *businessTools
	stopOutbox            func()
	tenantApps            *tenantAppRegistry
	agents                agentreg.Store
	skillCatalog          *skills.Registry
	importedSkills        importedSkillStore
	evalReports           evalstorage.Repository
	evalJobs              *agentEvalWorker
	toolContinuationMode  string
	evalRedactions        []*regexp.Regexp
	callRooms             realtime.Rooms
	roomSigner            *calls.Signer
	liveKitCalls          *calls.Bridge
	runtimeAuthority      *identity.Authority
	runs                  store.RunStore
	workbenchHistory      store.WorkbenchHistoryStore
	brain                 *brainClient
	internalToken         string
	hands                 *handsAdapter
	limits                *tenantLimiter
	objects               *s3.Client
	artifacts             artifacts.Store
	config                Config
	roles                 Roles
	access                *access
	repo                  store.Repository
	kernel                *engine.DynamicHarness
	admission             engine.SessionWriteAdmission
	compactCall           func(context.Context, harness.Session, engine.HarnessProfile) error
	media                 mediaVolume
	db                    *sql.DB
	lockDB                *sql.DB
	stopLockMetrics       func()
	cache                 *redis.Client
	watermarks            *runWatermarks
	stopSkillWatch        context.CancelFunc
}

type clients struct {
	registry   *providers.Registry
	chat       map[string]providers.ChatProvider
	calls      map[string]providers.RealtimeProvider
	embeddings map[string]providers.EmbeddingProvider
	rerankers  map[string]providers.RerankProvider
}

func newClients(cfg providers.Config, getenv func(string) string) (*clients, error) {
	r := plugin.NewRegistry()
	c, err := newClientsWithPlugins(cfg, getenv, r)
	if err != nil {
		return nil, err
	}
	return c, r.Start(context.Background())
}

func newClientsWithPlugins(cfg providers.Config, getenv func(string) string, r *plugin.Registry) (*clients, error) {
	models, err := providers.RegisterModels(r, cfg, nil, getenv)
	if err != nil {
		return nil, err
	}
	return &clients{registry: models.Registry, chat: models.Chat, calls: models.Realtime, embeddings: models.Embedding, rerankers: models.Rerank}, nil
}

func (c *clients) chatFor(ctx context.Context, role providers.Role) (providers.ChatProvider, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.registry.ChatFor(role, c.chat)
}

// Verification is a separate physical model call billed to the active run.
func (c *clients) meteredChatFor(ctx context.Context, role providers.Role) (providers.ChatProvider, error) {
	p, err := c.chatFor(ctx, role)
	if err != nil {
		return nil, err
	}
	return engine.MeteredCompactor(p), nil
}

func (c *clients) realtimeFor(ctx context.Context, role providers.Role) (providers.RealtimeProvider, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	target, err := c.registry.Resolve(role, func(t providers.Target) bool {
		return c.calls[t.Name] != nil
	})
	if err != nil {
		return nil, err
	}
	return c.calls[target.Name], nil
}

func (s *service) close() {
	if s.liveKitCalls != nil {
		s.liveKitCalls.Close()
	}
	if s.drills != nil {
		s.drills.close()
	}
	s.stopPrewarm()
	if s.stopPluginHealth != nil {
		s.stopPluginHealth()
	}
	if s.stopMediaPoll != nil {
		s.stopMediaPoll()
	}
	if s.edgeAccess != nil {
		s.edgeAccess.close()
	}
	if s.stopEdgeAdvertisement != nil {
		s.stopEdgeAdvertisement()
	}
	if s.edgeRouter != nil {
		s.edgeRouter.Close()
	}
	if s.edgePeerHTTP != nil {
		s.edgePeerHTTP.CloseIdleConnections()
	}
	if s.stopPulses != nil {
		s.stopPulses()
	}
	if s.stopReadySubscription != nil {
		s.stopReadySubscription()
	}
	if s.stopOutbox != nil {
		s.stopOutbox()
	}
	if s.stopSkillWatch != nil {
		s.stopSkillWatch()
	}
	if s.brain != nil {
		s.brain.HTTP().CloseIdleConnections()
	}
	if s.evalJobs != nil && s.evalJobs.stop != nil {
		s.evalJobs.stop()
	}
	if s.kernel != nil {
		s.kernel.Close()
	}
	if s.outboundMCP != nil {
		s.outboundMCP.Close()
	}
	if s.plugins != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = s.plugins.Close(ctx)
		cancel()
	}
	if s.businessTools != nil {
		_ = s.businessTools.bridge.Close()
	}
	s.watermarks.close()
	if s.cache != nil {
		_ = s.cache.Close()
	}
	if s.stopLockMetrics != nil {
		s.stopLockMetrics()
	}
	if s.lockDB != nil {
		_ = s.lockDB.Close()
	}
	if s.db != nil {
		_ = s.db.Close()
	}
	if s.edgeDB != nil {
		_ = s.edgeDB.Close()
	}
}

func (s *service) storage(ctx context.Context, getenv func(string) string) error {
	if s.config.Storage.Driver == "memory" {
		mem := store.NewMemory()
		s.agents = mem.AgentRegistry()
		s.repo, s.runs, s.workbenchHistory = mem, mem, mem
		s.admission = store.NewMemoryAdmission()
		return nil
	}
	driver := s.config.Storage.Driver
	if driver != "postgres" {
		return fmt.Errorf("unsupported storage.driver %q: use postgres or memory", driver)
	}
	dsn := getenv("LAMP_POSTGRES_DSN")
	if dsn == "" {
		return errors.New("set LAMP_POSTGRES_DSN for persistent storage")
	}
	db, err := pgpool.Open(ctx, dsn, 32, getenv)
	if err != nil {
		return err
	}
	lockDSN := pgpool.DirectDSN(dsn, getenv)
	s.db = db
	probe, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err = db.PingContext(probe); err != nil {
		return errors.New("session database is unavailable")
	}
	if err := lifecycle.CheckSchema(probe, db, driver); err != nil {
		return err
	}
	s.lockDB, err = sql.Open(driver, lockDSN)
	if err != nil {
		return errors.New("invalid database admission settings")
	}
	if err := s.configureSessionLocks(ctx, getenv); err != nil {
		return err
	}
	if lockDSN != dsn {
		if err := lifecycle.CheckSchema(probe, s.lockDB, driver); err != nil {
			return err
		}
	}
	if _, err := db.ExecContext(probe, "SELECT s.agent_id,s.delegation_ceiling,b.enabled,v.version,v.memory_policy,v.remote_tools,v.ifc_policy,v.block_unaligned,v.allowed_egress_domains,m.scope,m.agent_id,e.cached_prompt_tokens FROM sessions s CROSS JOIN user_agent_bindings b CROSS JOIN agent_versions v CROSS JOIN memories m CROSS JOIN session_events e LIMIT 0"); err != nil {
		return fmt.Errorf("check Agent platform schema (apply the complete PostgreSQL schema): %w", err)
	}
	if s.roles.Harness {
		if err := agenteval.CheckGenerationSchema(probe, db); err != nil {
			return fmt.Errorf("check speculative generations (apply PostgreSQL 0016): %w", err)
		}
		if err := checkBrowserWorkflowSchema(probe, db); err != nil {
			return fmt.Errorf("check browser workflows (apply PostgreSQL migration 0017): %w", err)
		}
		if err := checkInteropSchema(probe, db); err != nil {
			return fmt.Errorf("check Agent interoperability (apply PostgreSQL migration 0018): %w", err)
		}
	}
	if err := checkIFCSchema(probe, db); err != nil {
		return fmt.Errorf("check runtime IFC schema (apply PostgreSQL migration 0015): %w", err)
	}
	if _, err := db.ExecContext(probe, "SELECT r.run_kind,s.last_weaved_seq_no,p.revision,m.child_run_id,t.slot_key,b.retry_at FROM agent_runs r, sessions s, session_plans p, swarm_members m, trigger_firings t, swarm_budget_jobs b LIMIT 0"); err != nil {
		return fmt.Errorf("check scheduling, plans and swarm schema: %w", err)
	}
	if _, err := db.ExecContext(probe, "SELECT r.cached_prompt_tokens,r.origin_event_seq,s.app_id,s.topology,e.participant,q.position,i.applied_step,a.daily_token_quota,x.delivery_mode,o.state FROM agent_runs r CROSS JOIN sessions s CROSS JOIN session_events e CROSS JOIN session_turn_queue q CROSS JOIN steer_inbox i CROSS JOIN tenant_apps a CROSS JOIN external_message_receipts x CROSS JOIN outbox_events o LIMIT 0"); err != nil {
		return fmt.Errorf("check PaaS runtime schema (apply the complete PostgreSQL schema): %w", err)
	}
	if _, err := db.ExecContext(probe, `SELECT u.data_region,u.erasing,a.data_region,j.owner_hash,j.epoch,b.fingerprint
   FROM users u,tenant_apps a,erasure_jobs j,erasure_storage_binding b LIMIT 0`); err != nil {
		return fmt.Errorf("check storage and erasure schema (apply PostgreSQL migration 0020): %w", err)
	}
	if err = s.connectCache(getenv); err != nil {
		return err
	}
	pg := store.NewPostgresWithRunNotifier(db, s.watermarks.enqueue)
	s.agents = agentreg.NewPostgres(db)
	s.runs, s.workbenchHistory = pg, pg
	if s.objects == nil {
		return errors.New("postgres storage requires object_storage for durable artifacts")
	}
	s.artifacts, err = artifacts.NewPersistent(s.objects, pg)
	if err != nil {
		return err
	}
	if s.roles.Harness && getenv("LAMP_ERASURE_ENABLED") == "true" {
		o := s.config.Objects
		binding, err := compliance.NewStorageBinding(s3.Config{Endpoint: o.Endpoint, Region: o.Region, Bucket: o.Bucket}, s.cache.Options())
		if err != nil {
			return err
		}
		if err = binding.Register(probe, db); err != nil {
			return err
		}
	}
	s.repo, err = store.NewCached(pg, store.NewRedisCache(s.cache), store.CacheOptions{TTL: s.config.CacheTTL, RefreshTTLOnHit: s.config.Storage.RefreshOnHit})
	return err
}

// Fail at startup if a worker would lose evidence or fail to commit an
// otherwise completed browser operation against an incomplete deployment.
func checkBrowserWorkflowSchema(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `SELECT runs.browser_trace_incomplete, a.trace_id, a.action, a.workflow_operation_id, r.skill_digest,
		r.operation_id, r.outcome, r.receipt, w.workflow, f.broken_skill_digest, f.failed_step, f.recovery_run_id
		FROM agent_runs runs, browser_action_traces a, browser_workflow_receipts r, evolution_browser_workflows w, friction_signals f LIMIT 0`)
	return err
}

func checkIFCSchema(ctx context.Context, db *sql.DB) error {
	var guarded bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM pg_catalog.pg_trigger t
		JOIN pg_catalog.pg_attribute a ON a.attrelid=t.tgrelid AND a.attnum=ANY(t.tgattr)
		WHERE t.tgrelid='agent_runs'::regclass AND t.tgname='guard_run_taint'
		AND t.tgenabled IN ('O','A') AND a.attname='taint_state' AND NOT a.attisdropped
	)`).Scan(&guarded)
	if err != nil {
		return err
	}
	if !guarded {
		return errors.New("missing or disabled agent_runs.taint_state guard")
	}
	return nil
}

func (s *service) connectCache(getenv func(string) string) error {
	url := getenv("LAMP_VALKEY_URL")
	if url == "" {
		url = getenv("LAMP_REDIS_URL")
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		return errors.New("set a valid LAMP_VALKEY_URL")
	}
	// A cache restart must not consume a turn deadline in dial and command
	// retries. Shared authority clients still propagate errors to their callers.
	opts.ContextTimeoutEnabled = true
	opts.MaxRetries = -1
	opts.DialerRetries = 1
	if opts.DialTimeout <= 0 || opts.DialTimeout > 250*time.Millisecond {
		opts.DialTimeout = 250 * time.Millisecond
	}
	s.cache = redis.NewClient(opts)
	s.watermarks = newRunWatermarks(s.cache, s.roles)
	s.callRooms = realtime.NewRooms(s.cache)
	return nil
}

func newService(ctx context.Context, cfg Config, roles Roles, logger *slog.Logger, executor skills.SandboxExecutor) (*service, error) {
	if err := cfg.validateErasure(roles, os.Getenv); err != nil {
		return nil, err
	}
	if err := cfg.validateOrganizationRBAC(); err != nil {
		return nil, err
	}
	streams, err := admission.ProcessStreams()
	if err != nil {
		return nil, err
	}
	keys, err := newAccess(cfg, roles, os.Getenv)
	if err != nil {
		return nil, err
	}
	s := &service{streams: streams, config: cfg, roles: roles, access: keys, media: mediaVolume{cfg.MediaDir}, internalToken: os.Getenv("LAMP_RUNTIME_TOKEN")}
	if roles.Realtime && cfg.LiveKit.URL != "" {
		s.roomSigner, err = cfg.LiveKit.Signer(os.Getenv)
		if err != nil {
			return nil, err
		}
		s.liveKitCalls = calls.NewBridge(ctx, realtime.DialLiveKit)
	}
	s.runtimeAuthority = cfg.authorities[identity.Runtime]
	keys.userAuthority = cfg.authorities[identity.Gateway]
	initialized := false
	defer func() {
		if !initialized {
			s.close()
		}
	}()
	if cfg.Resilience.ChaosEnabled && roles.Gateway {
		s.drills, err = newDrillRouter(cfg.Resilience, os.Getenv, keys.userAuthority)
		if err != nil {
			return nil, err
		}
	}
	if cfg.Objects.Endpoint != "" {
		s.objects, err = cfg.Objects.client(os.Getenv)
		if err != nil {
			return nil, err
		}
	}
	if !roles.Harness && cfg.RuntimeURL != "" {
		caller := cfg.authorities[identity.Gateway]
		if roles.Realtime && !roles.Gateway {
			caller = cfg.authorities[identity.Realtime]
		}
		s.brain, err = newBrainClient(cfg.RuntimeURL, s.internalToken, caller)
		if err != nil {
			return nil, err
		}
	}
	if roles.Gateway && !roles.Harness && !roles.Realtime && s.brain != nil {
		if cfg.needsGatewayCache(os.Getenv) {
			if err = s.connectCache(os.Getenv); err != nil {
				return nil, err
			}
		}
	} else if err = s.storage(ctx, os.Getenv); err != nil {
		return nil, err
	}
	if s.drills != nil {
		s.drills.cache = s.cache
	}
	if roles.Gateway {
		s.oidc, err = newOIDCService(cfg.OIDC, os.Getenv)
		if err != nil {
			return nil, err
		}
		if s.oidc != nil && (cfg.Storage.Driver != "postgres" || !cfg.OrganizationRBAC.Enabled) {
			return nil, errors.New("oidc requires PostgreSQL storage and organization_rbac.enabled")
		}
	}
	if err = s.initConnectorVault(os.Getenv); err != nil {
		return nil, err
	}
	if err = s.initChannels(os.Getenv); err != nil {
		return nil, err
	}
	if err = s.initEdgeRegistry(ctx); err != nil {
		return nil, err
	}
	if err = s.initTenantApps(ctx, os.Getenv); err != nil {
		return nil, err
	}
	if err = s.initOutbox(ctx, logger); err != nil {
		return nil, err
	}
	if err = s.initPulses(ctx, logger); err != nil {
		return nil, err
	}
	if err = s.initEvolutionControl(); err != nil {
		return nil, err
	}
	if roles.Harness {
		for i, pattern := range cfg.Eval.RedactPatterns {
			re, compileErr := regexp.Compile(pattern)
			if compileErr != nil || re.MatchString("") {
				return nil, fmt.Errorf("eval.redact_patterns[%d] must match nonempty text", i)
			}
			s.evalRedactions = append(s.evalRedactions, re)
		}
		switch {
		case cfg.Eval.ReportDir != "":
			s.evalReports, err = evalstorage.NewFile(cfg.Eval.ReportDir)
			if err != nil {
				return nil, fmt.Errorf("open evaluation report directory: %w", err)
			}
		case cfg.Storage.Driver == "postgres":
			s.evalReports = evalstorage.NewPostgres(s.db)
		case cfg.Storage.Driver == "memory":
			s.evalReports = evalstorage.NewMemory()
		}
	}
	s.hands, err = newHands(cfg.Hands, os.Getenv, nil, cfg.authorities != nil)
	if err != nil {
		return nil, err
	}
	if s.hands != nil {
		s.hands.enableIdentity(keys.userAuthority, s.runtimeAuthority)
		executor = s.hands
	}
	if roles.Gateway {
		s.limits, err = newTenantLimiter(cfg.RateLimit, s.cache)
		if err == nil {
			err = s.initPreview()
		}
		if err != nil {
			return nil, err
		}
	}
	if !roles.Harness && !roles.Realtime {
		initialized = true
		return s, nil
	}
	if cfg.Storage.Driver == "memory" {
		s.artifacts = artifacts.NewMemoryWithSessions(s.repo)
	}

	s.plugins = plugin.NewRegistry()
	if cfg.RegisterPlugins != nil {
		if err = cfg.RegisterPlugins(s.plugins); err != nil {
			return nil, fmt.Errorf("register distribution plugins: %w", err)
		}
		if err = validateRuntimeSlots(s.plugins); err != nil {
			return nil, err
		}
	}
	if cfg.Storage.Driver == "postgres" {
		s.extensions = extstore.NewPostgres(s.db)
		if _, err = s.db.ExecContext(ctx, "SELECT p.manifest,h.descriptors FROM extension_packages p,plugin_process_health h LIMIT 0"); err != nil {
			return nil, fmt.Errorf("check extension registry (apply PostgreSQL migration 0019): %w", err)
		}
	} else if cfg.Storage.Driver == "memory" {
		s.extensions = extstore.NewMemory()
	}
	c, err := newClientsWithPlugins(cfg.Providers, os.Getenv, s.plugins)
	if err != nil {
		return nil, err
	}
	js, err := codemode.New(codemode.Limits{})
	if err != nil {
		return nil, err
	}
	var registry *skills.Registry
	publisher := cfg.bundlePublisher
	if publisher == nil {
		switch {
		case s.objects != nil:
			publisher = s.objects
		case os.Getenv("LAMP_SKILL_BUNDLE_DIR") != "":
			publisher, err = skillbundle.NewDirectory(os.Getenv("LAMP_SKILL_BUNDLE_DIR"))
			if err != nil {
				return nil, fmt.Errorf("open development skill bundle directory: %w", err)
			}
		default:
			if s.hands != nil && cfg.SkillsDir != "" {
				return nil, errors.New("remote Hands with skills_dir requires a shared object_storage bucket or LAMP_SKILL_BUNDLE_DIR")
			}
			publisher = skillbundle.NewMemory()
		}
	}
	registry, err = skills.NewWithPackages(ctx, cfg.SkillsDir, executor, publisher, agentreg.BuiltinSkillPackages())
	if err != nil {
		return nil, fmt.Errorf("load skill catalog: %w", err)
	}
	s.skillCatalog = registry
	s.importedSkills.dir = cfg.SkillsDir
	s.importedSkills.objects = s.objects
	registry.SetImportReader(s.importedSkills.readRevision)
	if s.roles.Harness && s.db != nil {
		seeds, err := agentreg.Builtins()
		if err != nil {
			return nil, err
		}
		if err := s.agents.Seed(ctx, seeds); err != nil {
			return nil, fmt.Errorf("seed agent registry (apply platform migration first): %w", err)
		}
	}
	if cfg.SkillsDir != "" && cfg.Storage.Driver == "memory" {
		var watchCtx context.Context
		watchCtx, s.stopSkillWatch = context.WithCancel(ctx)
		go registry.Watch(watchCtx, time.Second)
	}
	primary := cfg.Profiles.Primary.apply(engine.DefaultPrimaryProfile())
	worker := cfg.Profiles.Worker.apply(engine.DefaultWorkerProfile())
	compactor, err := c.chatFor(ctx, providers.Compactor)
	if err != nil {
		return nil, err
	}
	web, err := connectors.NewWebToolsWithPlugins(cfg.WebTools, s.cache, logger, s.plugins)
	if err != nil {
		return nil, err
	}
	saas := connectors.NewTools(s.connectorVault)
	if cfg.Profiles.Primary.Tools == nil {
		primary.ToolNames = append(primary.ToolNames, web.Names()...)
		primary.ToolNames = append(primary.ToolNames, saas.Names()...)
	}
	if cfg.Profiles.Worker.Tools == nil {
		worker.ToolNames = append(worker.ToolNames, web.Names()...)
		worker.ToolNames = append(worker.ToolNames, saas.Names()...)
	}
	operational, err := configureMCP(cfg, operationalTools{hands: s.hands, web: web, connectors: saas}, s)
	if err != nil {
		return nil, err
	}
	s.outboundMCP, _ = operational.(*connectors.MCPComposite)
	var projected store.Repository = s.repo
	var spawn func(context.Context, harness.Session, harness.SessionEvent, engine.SpawnRequest) (harness.Session, error)
	var callBrain *brainClient
	if roles.Realtime && !roles.Harness && s.brain != nil {
		// A co-located edge and realtime service share a transport, while each
		// signs runtime requests for its own workload role.
		callBrain = &brainClient{s.brain.WithAuthority(cfg.authorities[identity.Realtime])}
		projected = remoteWindowStore{s.repo, callBrain}
		spawn = callBrain.spawn
	}
	var runStore store.RunStore
	if roles.Harness {
		runStore = s.runs
	}
	var ledger quota.Ledger = quota.NewMemory()
	if s.cache != nil {
		ledger = quota.NewValkey(s.cache)
	}
	s.interopLedger = ledger
	s.budget = web.Budget()
	options := engine.Config{
		SpeculationAllowed: s.budget.Allow,
		ModelRouter: providers.NewRouter(cfg.Providers.SmartRouting, func(role providers.Role) bool {
			_, err := c.registry.Resolve(role, func(t providers.Target) bool { return c.chat[t.Name] != nil })
			return err == nil
		}),
		Verifier:          ifc.NewVerifier(c.meteredChatFor),
		Wakeups:           s.runtimePulse,
		MaxSwarmFanout:    cfg.Durable.MaxSwarmFanout,
		AuthorizeAppAgent: s.authorizeAppAgent,
		Quota:             ledger, QuotaLimits: cfg.Quota, AppDailyTokenQuota: s.appDailyTokenQuota,
		Agents:        s.agents,
		ApprovalTools: cfg.ApprovalTools,
		Durable:       runStore, RuntimeID: newUUID(), RemoteTools: operationalTools{hands: s.hands},
		LeaseTTL: cfg.Durable.LeaseTTL, LeaseHeartbeat: cfg.Durable.Heartbeat, RunPollInterval: cfg.Durable.PollInterval, DrainStepTimeout: cfg.Durable.DrainStepTimeout,
		MaxCrashTakeovers: cfg.Durable.MaxCrashTakeovers,
		SpawnRemote:       spawn, Artifacts: s.artifacts,
		MaxWorkers: cfg.Dispatch.MaxWorkers, QueueCapacity: cfg.Dispatch.QueueCapacity,
		TenantMaxWorkers: cfg.Dispatch.TenantMaxWorkers, ClusterMaxWorkers: cfg.Dispatch.ClusterMaxWorkers,
		ActiveToolThreshold: cfg.ContextPolicy.ActiveToolThreshold, MaxInlineToolBytes: cfg.ContextPolicy.MaxInlineToolBytes,
		KeepFullToolTurns: cfg.ContextPolicy.KeepFullToolTurns, LeaseTTLTurns: cfg.ContextPolicy.LeaseTTLTurns,
		Store: projected, Memory: s.repo, Admission: s.admission,
		Chat: c.chatFor, Realtime: c.realtimeFor, MediaURL: s.resolveMedia,
		Tools: operational, Skills: registry, CodeMode: js, Primary: primary, Worker: worker, Logger: logger,
		Compact: func(ctx context.Context, session harness.Session, p engine.HarnessProfile) error {
			return store.Compact(ctx, s.repo, session, p.WindowPolicy(), engine.MeteredCompactor(compactor))
		},
	}
	if roles.Harness {
		s.toolContinuationMode, err = cfg.runtimeCheckpoints(&options, os.Getenv)
		if err != nil {
			return nil, err
		}
	}
	var ready *scheduler.ReadyBus
	if s.cache != nil && runStore != nil {
		options.Liveness = store.NewRedisCache(s.cache)
		if cfg.Storage.Driver == "postgres" {
			ready, err = scheduler.NewReadyBus(s.cache, cfg.Scheduler)
			if err != nil {
				return nil, err
			}
			options.NotifyReady = ready.Enqueue
			if ready.Streams() && options.RunPollInterval == 0 {
				options.RunPollInterval = time.Second
			}
		}
	}
	if callBrain != nil {
		options.Agents = remoteAgentRegistry{callBrain}
		options.MemoryForSession = callBrain.callMemoryForSession
		options.CallTaskLookup = callBrain.callTaskStatus
		// SQL deployments already share session admission and immutable artifacts.
		// Independent memory processes have to use the runtime's in-process writer.
		if cfg.Storage.Driver == "memory" {
			remote, archive := newCallFixture(remoteWindowStore{s.repo, callBrain})
			s.artifacts = archive
			options.Store, options.Admission, options.Compact, options.Artifacts = remote, remote, remote.Compact, s.artifacts
		}
	} else if roles.Harness && cfg.Storage.Driver == "memory" {
		s.compactCall = options.Compact
	}
	if s.runtimeAuthority != nil && runStore != nil {
		s.configureRunIdentity(&options)
	}
	if roles.Harness && (len(cfg.Providers.Routes[providers.MediaImage]) > 0 || len(cfg.Providers.Routes[providers.MediaAudio]) > 0 || len(cfg.Providers.Routes[providers.MediaVideo]) > 0) {
		streams, ok := s.artifacts.(artifacts.AssetStore)
		if !ok {
			return nil, errors.New("media generation requires a streaming artifact repository")
		}
		router, err := mediagen.NewRouterWithPlugins(cfg.Providers, nil, os.Getenv, s.plugins)
		if err != nil {
			return nil, fmt.Errorf("configure media generation: %w", err)
		}
		options.Media = &media.Service{Router: router, Store: streams, Charge: engine.ChargeMedia}
	}
	if roles.Harness && len(cfg.RemoteTooling.Endpoints) > 0 {
		if runStore == nil || s.runtimeAuthority == nil {
			return nil, errors.New("remote tools require a durable runtime with a service signing identity")
		}
		s.businessTools, err = newBusinessTools(cfg.RemoteTooling, s.runtimeAuthority, os.Getenv)
		if err != nil {
			return nil, err
		}
		options.BusinessTools = s.businessTools
	}
	if s.hands != nil && runStore != nil {
		if roles.Harness && s.runtimeAuthority != nil {
			options.CaptureWorkspace = s.hands.WorkspaceSnapshot
		}
		options.BindClaim = func(ctx context.Context, r store.Run) (context.Context, func()) {
			return s.hands.bindComputerClaim(ctx, r, runStore.MarkPersonalComputerUsed)
		}
		options.ResumeComputer = pinPersonalComputer
	}
	if err = middleware.RegisterBuiltins(s.plugins); err != nil {
		return nil, err
	}
	if err = registerToolPlugins(s.plugins); err != nil {
		return nil, err
	}
	if err = s.plugins.Start(ctx); err != nil {
		return nil, fmt.Errorf("start runtime plugins: %w", err)
	}
	options.Plugins = s.plugins
	if err = s.configureToolPlugins(ctx, &options); err != nil {
		return nil, err
	}
	if err = s.configureMemoryWeaver(ctx, &options, c); err != nil {
		return nil, err
	}
	s.kernel, err = engine.New(options)
	if err != nil {
		return nil, err
	}
	s.budget.SetWorkerLoad(s.kernel.WorkerLoad)
	s.subscribeReady(ctx, ready)
	s.startAgentEvalJobs(ctx, c)
	if cfg.Storage.Driver == "postgres" {
		role := "lamp-runtime"
		if !roles.Harness {
			role = "lamp-realtime"
		} else if roles.Gateway {
			role = "lampd"
		}
		work, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			extstore.Report(work, s.db, role, s.plugins.List, logger)
		}()
		s.stopPluginHealth = func() { stop(); <-done }
	}
	if roles.Gateway && roles.Harness && cfg.SchedulerURL == "" && options.Durable != nil && (options.Media != nil || cfg.Storage.Driver == "postgres") {
		work, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			scheduler.RunMedia(work, cfg.Scheduler.PollInterval, cfg.Scheduler.BatchSize, s.kernel.PollMedia, logger)
		}()
		s.stopMediaPoll = func() { stop(); <-done }
	}
	initialized = true
	return s, nil
}

// current_time is an operational tool available for both native calls and Code Mode.
type clockTools struct{}

func (clockTools) List(ctx context.Context, owner api.Scope) ([]providers.ToolDefinition, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	return []providers.ToolDefinition{{Name: "current_time", Description: "Return the current time in an IANA time zone. The default is UTC.", Parameters: json.RawMessage(`{"type":"object","properties":{"zone":{"type":"string"}},"additionalProperties":false}`)}}, ctx.Err()
}

func (clockTools) Invoke(ctx context.Context, owner api.Scope, call providers.ToolCall) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	if call.Name != "current_time" {
		return nil, api.ErrForbidden
	}
	var args struct {
		Zone string `json:"zone"`
	}
	if err := json.Unmarshal([]byte(call.Arguments), &args); err != nil {
		return nil, api.ErrInvalid
	}
	if args.Zone == "" {
		args.Zone = "UTC"
	}
	zone, err := time.LoadLocation(args.Zone)
	if err != nil {
		return nil, fmt.Errorf("%w: unknown timezone", api.ErrInvalid)
	}
	return json.Marshal(map[string]string{"time": time.Now().In(zone).Format(time.RFC3339), "zone": args.Zone})
}
