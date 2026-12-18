package gateway

import (
	"context"
	"net/http"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/outbox"
)

// EvalPlatformConfig binds a single app to a disposable trial. The caller
// owns the isolated SQL schema, if present, and its ephemeral wrapping key.
type EvalPlatformConfig struct {
	Owner       api.Scope
	Agent       *registry.Snapshot
	Authorities map[string]*identity.Authority
	App         TenantAppConfig
	Tools       BusinessToolConfig
	Webhooks    outbox.Postgres
	Capture     func(wire.Event)
	Getenv      func(string) string
}

// EvalPlatform connects a trial harness to the authenticated Agent API.
type EvalPlatform struct {
	Store interface {
		store.Repository
		store.RunStore
		store.WorkbenchHistoryStore
	}
	Session harness.Session
	s       *service
}

// OpenEvalPlatform provisions the trial tenant before the harness starts.
func OpenEvalPlatform(ctx context.Context, c EvalPlatformConfig) (*EvalPlatform, error) {
	if c.Owner.TenantID != "app."+c.App.ID || c.Getenv == nil ||
		c.Authorities[identity.Gateway] == nil || c.Authorities[identity.Runtime] == nil {
		return nil, api.ErrInvalid
	}
	s := &service{
		roles:            Roles{Gateway: true, Harness: true},
		db:               c.Webhooks.DB,
		access:           &access{userAuthority: c.Authorities[identity.Gateway]},
		runtimeAuthority: c.Authorities[identity.Runtime],
	}
	p := &EvalPlatform{s: s}
	if s.db != nil {
		db := store.NewPostgres(s.db)
		p.Store, s.agents = db, db.AgentRegistry()
	} else {
		db := store.NewMemory()
		db.SetWebhookCapture(c.Capture)
		p.Store, s.agents = db, db.AgentRegistry()
	}
	s.repo, s.runs, s.workbenchHistory = p.Store, p.Store, p.Store
	var err error
	_, p.Session, err = s.repo.EnsureDot(ctx, c.Owner)
	if err != nil {
		return nil, err
	}
	if a := c.Agent; a != nil {
		if db, ok := p.Store.(*store.Memory); ok {
			err = db.AgentRegistry().InstallEvaluationAgent(ctx, c.Owner, *a)
		} else if err = importEvalVersion(ctx, s.db, c.Owner, *a); err == nil {
			_, err = s.agents.Install(ctx, c.Owner, a.Definition.ID, registry.InstallOptions{ExpectedVersion: a.Version.Version, CustomPersonaOverride: a.Binding.CustomPersonaOverride})
		}
		if err != nil {
			return nil, err
		}
	}
	s.config.TenantApps = []TenantAppConfig{c.App}
	if err = s.provisionTenantApps(ctx, c.Getenv, c.Webhooks); err != nil {
		return nil, err
	}
	if len(c.Tools.Endpoints) > 0 {
		s.businessTools, err = newBusinessTools(c.Tools, s.runtimeAuthority, func(string) string { return "" })
		if err != nil {
			return nil, err
		}
	}
	return p, nil
}

func (p *EvalPlatform) ConfigureHarness(cfg *engine.Config) {
	cfg.Durable = p.s.runs
	cfg.Agents = p.s.agents
	cfg.AuthorizeAppAgent = p.s.authorizeAppAgent
	if p.s.businessTools != nil {
		cfg.BusinessTools = p.s.businessTools
	}
	p.s.configureRunIdentity(cfg)
}

// Handler attaches the configured harness once, before serving requests.
func (p *EvalPlatform) Handler(h *engine.DynamicHarness) http.Handler {
	p.s.kernel = h
	mux := http.NewServeMux()
	p.s.mountInteractiveAPI(mux)
	return mux
}

func (p *EvalPlatform) Close() error {
	if p.s.businessTools != nil {
		return p.s.businessTools.bridge.Close()
	}
	return nil
}
