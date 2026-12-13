package gateway

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/eval/replay"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/providers"
	"github.com/redis/go-redis/v9"
)

// EvalEnvironment composes the same role resolver as the server while keeping
// candidate sessions and crash injection on the explicitly selected eval backend.
type EvalEnvironment struct {
	ModelForRole    func(providers.Role) string
	Native          *NativeEvalDriver
	Judge           *graders.LLMJudgeGrader
	Chat            func(context.Context, providers.Role) (providers.ChatProvider, error)
	Model           string
	db              *sql.DB
	agentDB         *sql.DB
	cache           *redis.Client
	skillsDir       string
	objects         ObjectConfig
	cleanupErr      error
	scratchSlots    chan struct{}
	arenaDBVerified bool
	scratchMu       sync.Mutex
	scratch         map[*sql.DB]func()
}

// ToolContinuationMode identifies the execution policy used for tool
// fixtures. Empty means the standalone process has no Runtime declaration,
// which must not silently be treated as evidence for disabled replay.
func (e *EvalEnvironment) ToolContinuationMode() string {
	return e.Native.opts.toolContinuationMode
}

func (e *EvalEnvironment) Close() error {
	e.scratchMu.Lock()
	cleanup := make([]func(), 0, len(e.scratch))
	for _, close := range e.scratch {
		cleanup = append(cleanup, close)
	}
	e.scratchMu.Unlock()
	for _, close := range cleanup {
		close()
	}
	e.scratchMu.Lock()
	err := e.cleanupErr
	e.scratchMu.Unlock()
	if e.agentDB != nil {
		err = errors.Join(err, e.agentDB.Close())
	}
	if e.cache != nil {
		err = errors.Join(err, e.cache.Close())
	}
	if e.db != nil {
		err = errors.Join(err, e.db.Close())
	}
	return err
}
func OpenEvalEnvironment(ctx context.Context, config, backend string) (*EvalEnvironment, error) {
	return openEvalEnvironment(ctx, config, backend, false)
}

// OpenEmbeddedEvalEnvironment is for lampd only. Legacy deployments may
// configure private replay using only the in-process Runtime environment.
// Transfer its effective policy, never its cipher, to the trial driver.
func OpenEmbeddedEvalEnvironment(ctx context.Context, config, backend string) (*EvalEnvironment, error) {
	return openEvalEnvironment(ctx, config, backend, true)
}

func openEvalEnvironment(ctx context.Context, config, backend string, embedded bool) (*EvalEnvironment, error) {
	e := new(EvalEnvironment)
	ready := false
	defer func() {
		if !ready {
			e.Close()
		}
	}()
	opts := NativeEvalOptions{Storage: backend, cassette: replay.FromContext(ctx)}
	if config != "" {
		f, err := os.Open(config)
		if err != nil {
			return nil, err
		}
		cfg, err := Load(f, os.Getenv)
		f.Close()
		if err != nil {
			return nil, err
		}
		e.skillsDir, e.objects = cfg.SkillsDir, cfg.Objects
		opts.toolContinuationMode = cfg.Durable.ToolContinuationMode
		if embedded {
			opts.toolContinuationMode, err = cfg.runtimeCheckpoints(&engine.Config{}, os.Getenv)
			if err != nil {
				return nil, err
			}
		}
		opts.profiles = cfg.Profiles
		c, err := newEvalModelClients(cfg.Providers, opts.cassette)
		if err != nil {
			return nil, err
		}
		target, err := c.registry.Resolve(providers.DotChat, nil)
		if err != nil {
			return nil, err
		}
		e.Model = target.Endpoint.Model
		opts.DefaultModel = e.Model
		e.ModelForRole = func(role providers.Role) string {
			t, err := c.registry.Resolve(role, func(t providers.Target) bool { return c.chat[t.Name] != nil })
			if err != nil {
				return ""
			}
			return t.Endpoint.Model
		}
		opts.ModelForRole = e.ModelForRole
		e.Chat = func(ctx context.Context, role providers.Role) (providers.ChatProvider, error) {
			p, err := c.chatFor(ctx, role)
			if err != nil {
				return nil, err
			}
			return replay.Wrap(opts.cassette, role, e.ModelForRole(role), p), nil
		}
		opts.Chat = c.chatFor
		e.Judge, err = graders.NewLLMJudgeGrader(c.registry, func(t providers.Target) (providers.ChatProvider, error) {
			v := c.chat[t.Name]
			if v == nil {
				return nil, providers.ErrUnavailable
			}
			return replay.Wrap(opts.cassette, providers.Judge, t.Endpoint.Model, v), nil
		})
		if err != nil {
			return nil, err
		}
	}
	if backend == "postgres-valkey" {
		dsn, addr := os.Getenv("LAMP_EVAL_POSTGRES_DSN"), os.Getenv("LAMP_EVAL_VALKEY_ADDR")
		if dsn == "" || addr == "" {
			return nil, errors.New("postgres-valkey requires dedicated LAMP_EVAL_POSTGRES_DSN and LAMP_EVAL_VALKEY_ADDR")
		}
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			return nil, errors.New("invalid evaluation database configuration")
		}
		e.db = db
		const connectionBudget = 24
		db.SetMaxOpenConns(connectionBudget)
		// Each schema uses one admin connection and up to three trial connections.
		e.scratchSlots = make(chan struct{}, connectionBudget/4)
		e.cache = redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("LAMP_EVAL_VALKEY_PASSWORD")})
		probe, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		if db.PingContext(probe) != nil || e.cache.Ping(probe).Err() != nil {
			return nil, errors.New("evaluation PostgreSQL or Valkey is unavailable")
		}
		opts.Redis = e.cache
		opts.Repository = store.NewPostgres(db)
		opts.weaveDB = db
		opts.CrashPostgresDSN = dsn
	}
	driver, err := NewNativeEvalDriver(opts)
	if err != nil {
		return nil, err
	}
	e.Native = driver
	ready = true
	return e, nil
}

func newEvalModelClients(cfg providers.Config, cassette *replay.Cassette) (*clients, error) {
	if !cassette.Replaying() {
		for _, role := range []providers.Role{providers.DotChat, providers.Worker, providers.Compactor, providers.Judge, providers.UserSim, providers.MemoryEmbedding} {
			if err := cfg.ValidateCredentials(cfg.Routes[role], os.Getenv); err != nil {
				return nil, err
			}
		}
		return newClients(cfg, os.Getenv)
	}
	registry, err := providers.NewRegistry(cfg)
	if err != nil {
		return nil, err
	}
	c := &clients{registry: registry, chat: make(map[string]providers.ChatProvider)}
	for name, ep := range cfg.Endpoints {
		if ep.Protocol == "openai-chat" || ep.Protocol == "loopback" {
			// Resolve live route metadata without constructing a network client.
			c.chat[name] = replay.Wrap(cassette, "", ep.Model, nil)
		}
	}
	return c, nil
}

// SelectAgent freezes the authorized source version before starting the matrix.
// Evaluation never changes the source user's binding or opens its primary.
func (e *EvalEnvironment) SelectAgent(ctx context.Context, id string, version int) (eval.AgentTarget, error) {
	owner := api.Scope{TenantID: os.Getenv("LAMP_EVAL_TENANT_ID"), UserID: os.Getenv("LAMP_EVAL_USER_ID")}
	if os.Getenv("LAMP_EVAL_AGENT_DSN") != "" && (owner.TenantID == "" || owner.UserID == "") {
		return eval.AgentTarget{}, errors.New("reading an external agent registry requires LAMP_EVAL_TENANT_ID and LAMP_EVAL_USER_ID")
	}
	if owner.TenantID == "" && owner.UserID == "" {
		owner = api.Scope{TenantID: "standalone", UserID: "local"}
	}
	if err := owner.Validate(); err != nil {
		return eval.AgentTarget{}, err
	}
	if !api.ValidAgentID(id) || version < 0 {
		return eval.AgentTarget{}, api.ErrInvalid
	}
	var catalog registry.Store
	var opened *sql.DB
	externalDSN := os.Getenv("LAMP_EVAL_AGENT_DSN")
	switch {
	case externalDSN != "":
		driver := os.Getenv("LAMP_EVAL_AGENT_DRIVER")
		if driver == "" {
			driver = "postgres"
		}
		if driver != "postgres" {
			return eval.AgentTarget{}, errors.New("LAMP_EVAL_AGENT_DRIVER must be postgres")
		}
		db, err := sql.Open(driver, externalDSN)
		if err != nil {
			return eval.AgentTarget{}, errors.New("invalid agent catalog database configuration")
		}
		if err = lifecycle.CheckSchema(ctx, db, driver); err != nil {
			db.Close()
			return eval.AgentTarget{}, err
		}
		opened = db
		catalog = registry.NewPostgres(db)
	case e.db != nil:
		if err := lifecycle.CheckSchema(ctx, e.db, "postgres"); err != nil {
			return eval.AgentTarget{}, err
		}
		catalog = registry.NewPostgres(e.db)
		seeds, err := registry.Builtins()
		if err != nil {
			return eval.AgentTarget{}, err
		}
		if err = catalog.Seed(ctx, seeds); err != nil {
			return eval.AgentTarget{}, err
		}
	default:
		catalog = store.NewMemory().AgentRegistry()
	}
	target, err := e.selectCatalogAgent(ctx, catalog, owner, id, version)
	if err != nil {
		if opened != nil {
			_ = opened.Close()
		}
		return eval.AgentTarget{}, err
	}
	if e.agentDB != nil {
		_ = e.agentDB.Close()
	}
	e.agentDB = opened
	return target, nil
}

func (e *EvalEnvironment) selectCatalogAgent(ctx context.Context, catalog registry.Store, owner api.Scope, id string, version int) (eval.AgentTarget, error) {
	snapshot, err := catalog.Get(ctx, owner, id, version)
	if err != nil {
		return eval.AgentTarget{}, fmt.Errorf("resolve evaluation agent %q: %w", id, err)
	}
	var publisher skills.BundlePublisher = skillbundle.NewMemory()
	if e.objects.Bucket != "" {
		publisher, err = e.objects.client(os.Getenv)
	} else if dir := os.Getenv("LAMP_SKILL_BUNDLE_DIR"); dir != "" {
		publisher, err = skillbundle.NewDirectory(dir)
	}
	if err != nil {
		return eval.AgentTarget{}, err
	}
	mounted, err := e.evalSkillMounts(ctx, owner, publisher, snapshot)
	if err != nil {
		return eval.AgentTarget{}, err
	}
	target := eval.AgentTarget{AgentID: id, AgentVersion: snapshot.Version.Version}
	e.Native.opts.agent = &snapshot
	e.Native.opts.checkAgent = func(check context.Context) error {
		current, err := catalog.Get(check, owner, target.AgentID, target.AgentVersion)
		if err != nil {
			return err
		}
		if current.Definition.Status != registry.Active || current.Version.Version != target.AgentVersion {
			return api.ErrUnauthorizedForAgent
		}
		return nil
	}
	e.Native.opts.agentSkills = mounted

	if e.db != nil {
		e.Native.opts.scratchAgent = e.scratchAgent
	}
	return target, nil
}

// The trial uses a scratch tenant. Resolve the approved mounts under the source
// blueprint creator before handing that immutable view to the trial.
func (e *EvalEnvironment) evalSkillMounts(ctx context.Context, viewer api.Scope, cas skills.BundlePublisher, snapshot registry.Snapshot) (*skills.Registry, error) {
	catalog, err := skills.NewWithPackages(ctx, e.skillsDir, nil, cas, registry.BuiltinSkillPackages())
	if err != nil {
		return nil, err
	}
	objects, _ := cas.(*s3.Client)
	imports := &importedSkillStore{dir: e.skillsDir, objects: objects}
	catalog.SetImportReader(imports.readRevision)
	var creator api.Scope
	if snapshot.Definition.Visibility == registry.Private || snapshot.Definition.Visibility == registry.Public {
		creator = api.Scope{TenantID: viewer.TenantID, UserID: snapshot.Definition.OwnerUserID}
	}
	return catalog.PinnedFor(ctx, creator, snapshot.Version.MountedSkills, snapshot.Version.SandboxPolicy)
}
