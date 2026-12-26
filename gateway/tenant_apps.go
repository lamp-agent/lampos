package gateway

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/interop"
	"github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/gateway/authn"
	"github.com/lamp-agent/lampos/gateway/internalrpc"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/store"
	delivery "github.com/lamp-agent/lampos/pkg/outbox"
)

type TenantAppConfig struct {
	DataRegion    string          `yaml:"data_region"`
	InteropConfig *interop.Config `yaml:"interop_config"`
	ID            string          `yaml:"id"`
	Name          string          `yaml:"name"`
	APIKeyEnv     string          `yaml:"api_key_env"`
	WebhookURL    string          `yaml:"webhook_url"`
	SigningEnv    string          `yaml:"webhook_signing_secret_env"`
	Allowed       []string        `yaml:"allowed_agent_ids"`
	Daily         int64           `yaml:"daily_token_quota"`
	Revision      int64           `yaml:"revision"`
	Status        string          `yaml:"status"`
}

type appPolicy = authn.AppPolicy

type tenantApp struct {
	appPolicy
	settings TenantAppConfig
	key      [32]byte
	signing  []byte
}
type tenantAppRegistry struct {
	store delivery.Postgres
	// Memory mode uses the immutable deployment snapshot.
	apps map[string]tenantApp
}

func validAppID(id string) bool { return authn.ValidAppID(id) }

func loadTenantApp(c TenantAppConfig, getenv func(string) string) (tenantApp, error) {
	if c.InteropConfig != nil {
		normalized, err := c.InteropConfig.Normalize()
		if err != nil {
			return tenantApp{}, err
		}
		c.InteropConfig = &normalized
	}
	if c.DataRegion == "" {
		c.DataRegion = api.DefaultDataRegion
	}
	if !api.ValidDataRegion(c.DataRegion) {
		return tenantApp{}, errors.New("invalid tenant application data region")
	}
	if c.Status == "" {
		c.Status = "ACTIVE"
	}
	if c.Revision == 0 {
		c.Revision = 1
	}
	if !validAppID(c.ID) || !validLoginID(c.Name, 200) || !utf8.ValidString(c.Name) || c.Revision < 1 || (quota.Limits{AppDailyTokens: c.Daily}).Validate() != nil || c.Status != "ACTIVE" && c.Status != "DISABLED" || len(c.Allowed) == 0 || len(c.Allowed) > 256 {
		return tenantApp{}, errors.New("invalid tenant application configuration")
	}
	names := slices.Clone(c.Allowed)
	slices.Sort(names)
	for i, id := range names {
		if !api.ValidAgentID(id) || (i != 0 && names[i-1] == id) {
			return tenantApp{}, errors.New("invalid tenant application agent allowlist")
		}
	}
	raw := getenv(c.APIKeyEnv)
	if c.APIKeyEnv == "" || len(raw) < 32 || len(raw) > 1024 || !validLoginID(raw, 1024) {
		return tenantApp{}, errors.New("invalid tenant application key environment reference")
	}
	secret := ""
	if c.WebhookURL != "" || c.SigningEnv != "" {
		secret = getenv(c.SigningEnv)
		if !outbox.ValidEndpoint(c.WebhookURL) || c.SigningEnv == "" || len(secret) < 32 || len(secret) > 1024 || secret == raw {
			return tenantApp{}, errors.New("invalid tenant application webhook or signing secret")
		}
	}
	return tenantApp{appPolicy: appPolicy{ID: c.ID, Allowed: names, Daily: c.Daily}, settings: c, key: sha256.Sum256([]byte(raw)), signing: []byte(secret)}, nil
}

func (s *service) initTenantApps(ctx context.Context, getenv func(string) string) error {
	return s.provisionTenantApps(ctx, getenv, delivery.Postgres{DB: s.db})
}

func (s *service) provisionTenantApps(ctx context.Context, getenv func(string) string, webhooks delivery.Postgres) error {
	if s.config.MaxBotHops == 0 {
		s.config.MaxBotHops = 3
	}
	if s.config.MaxBotHops < 1 || s.config.MaxBotHops > 64 {
		return errors.New("max_bot_hops must be in [1,64]")
	}
	if !s.roles.Harness {
		return nil
	}
	reg := &tenantAppRegistry{store: webhooks, apps: map[string]tenantApp{}}
	if reg.store.DB != nil {
		// PostgreSQL is authoritative after provisioning. Retain the in-memory
		// signing snapshot only in the memory fixture.
		defer func() {
			for _, app := range reg.apps {
				clear(app.signing)
			}
			reg.apps = nil
		}()
	}
	keys := map[[32]byte]bool{}
	for _, c := range s.config.TenantApps {
		a, err := loadTenantApp(c, getenv)
		if err != nil {
			return err
		}
		if _, ok := reg.apps[a.ID]; ok || keys[a.key] {
			return errors.New("duplicate tenant application ID or key")
		}
		keys[a.key] = true
		reg.apps[a.ID] = a
	}
	if reg.store.DB != nil && len(reg.apps) > 0 {
		tx, err := reg.store.DB.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		// Concurrent starters take application rows in a stable order.
		var ids []string
		for id := range reg.apps {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		for _, id := range ids {
			a := reg.apps[id]
			c := a.settings
			var retired bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM developer_app_key_history WHERE key_fingerprint=sha256($1::bytea))`, a.key[:]).Scan(&retired); err != nil || retired {
				return fmt.Errorf("tenant application %s: unavailable credential", id)
			}
			allowed, _ := json.Marshal(a.Allowed)
			var override any
			if c.InteropConfig != nil {
				raw, err := json.Marshal(c.InteropConfig)
				if err != nil {
					return err
				}
				override = string(raw)
			}
			sealed, err := reg.store.SealWebhook(ctx, id, c.WebhookURL, a.signing)
			if err != nil {
				return fmt.Errorf("provision tenant application %s: %w", id, err)
			}
			args := []any{id, c.Name, a.key[:], c.WebhookURL, sealed, string(allowed), a.Daily, c.Status, c.Revision, override, c.DataRegion}
			_, err = tx.ExecContext(ctx, `INSERT INTO tenant_apps(id,name,api_key_hash,webhook_url,webhook_signing_secret,allowed_agent_ids,daily_token_quota,status,revision,interop_config,data_region)
    VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11) ON CONFLICT(id) DO UPDATE SET
    name=EXCLUDED.name,api_key_hash=EXCLUDED.api_key_hash,webhook_url=EXCLUDED.webhook_url,webhook_signing_secret=EXCLUDED.webhook_signing_secret,allowed_agent_ids=EXCLUDED.allowed_agent_ids,daily_token_quota=EXCLUDED.daily_token_quota,status=EXCLUDED.status,revision=EXCLUDED.revision,interop_config=EXCLUDED.interop_config,updated_at=now() WHERE NOT tenant_apps.developer_managed AND tenant_apps.revision<EXCLUDED.revision AND tenant_apps.data_region=EXCLUDED.data_region`, args...)
			if err != nil {
				return fmt.Errorf("provision tenant application %s: database rejected configuration", id)
			}
			var matches, newer, exact bool
			var stored []byte
			err = tx.QueryRowContext(ctx, `SELECT revision>$9,webhook_signing_secret=$5,webhook_signing_secret,(name=$2 AND api_key_hash=$3 AND webhook_url=$4 AND allowed_agent_ids=$6::jsonb AND daily_token_quota=$7 AND status=$8 AND interop_config IS NOT DISTINCT FROM $10::jsonb AND data_region=$11) FROM tenant_apps WHERE id=$1 AND NOT developer_managed`, args...).Scan(&newer, &exact, &stored, &matches)
			if err == nil && newer {
				continue
			}
			// Fresh nonces make ciphertext equality unsuitable for same-revision retries.
			if err == nil && matches && !exact {
				var plain []byte
				plain, err = reg.store.OpenWebhook(ctx, id, c.WebhookURL, stored)
				matches = subtle.ConstantTimeCompare(plain, a.signing) == 1
				clear(plain)
				if err != nil {
					return fmt.Errorf("verify tenant application %s: %w", id, err)
				}
			}
			if err != nil || !matches {
				return fmt.Errorf("tenant application %s: update configuration with a higher revision", id)
			}
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	s.tenantApps = reg
	return nil
}

type appLookup = authn.AppLookup

func developerAppVerifier(digest []byte) []byte { return authn.DeveloperAppVerifier(digest) }

func (s *service) localAppPolicy(ctx context.Context, q appLookup) (appPolicy, error) {
	var p appPolicy
	reg := s.tenantApps
	if reg == nil {
		return p, api.ErrForbidden
	}
	if (q.ID == "") == (len(q.Digest) == 0) || q.ID != "" && !validAppID(q.ID) || len(q.Digest) != 0 && len(q.Digest) != 32 {
		return p, api.ErrInvalid
	}
	if q.SupportsManaged && q.ID != "" {
		return p, api.ErrForbidden
	}
	if reg.store.DB == nil {
		if q.ID != "" {
			a, ok := reg.apps[q.ID]
			if ok && a.settings.Status == "ACTIVE" {
				return a.appPolicy, nil
			}
		} else {
			for _, a := range reg.apps {
				if subtle.ConstantTimeCompare(a.key[:], q.Digest) == 1 && a.settings.Status == "ACTIVE" {
					return a.appPolicy, nil
				}
			}
		}
		return p, api.ErrForbidden
	}
	var fields []byte
	query := `SELECT a.id,a.allowed_agent_ids,a.daily_token_quota,a.developer_managed,count(*) OVER() FROM tenant_apps a
		WHERE a.status='ACTIVE' AND (NOT a.developer_managed OR lamp_business_agent_authorized(a.id,a.developer_agent_id,a.developer_user_id)) AND `
	var args []any
	if q.ID != "" {
		query += "a.id=$1"
		args = []any{q.ID}
	} else if q.SupportsManaged {
		query += "((NOT a.developer_managed AND a.api_key_hash=$1) OR (a.developer_managed AND a.api_key_hash=$2))"
		args = []any{q.Digest, developerAppVerifier(q.Digest)}
	} else {
		query += "NOT a.developer_managed AND a.api_key_hash=$1"
		args = []any{q.Digest}
	}
	var matches int
	err := reg.store.DB.QueryRowContext(ctx, query, args...).Scan(&p.ID, &fields, &p.Daily, &p.Managed, &matches)
	if errors.Is(err, sql.ErrNoRows) {
		return p, api.ErrForbidden
	}
	if err != nil {
		return p, err
	}
	if matches != 1 {
		return appPolicy{}, api.ErrForbidden
	}
	if p.Managed && s.config.OrganizationRBAC.Enabled {
		var owner api.Scope
		err = reg.store.DB.QueryRowContext(ctx, `SELECT u.tenant_subject,u.subject FROM tenant_apps a JOIN users u ON u.id=a.developer_user_id
			WHERE a.id=$1 AND a.status='ACTIVE' AND NOT u.erasing`, p.ID).Scan(&owner.TenantID, &owner.UserID)
		if err != nil || owner.Validate() != nil {
			return appPolicy{}, api.ErrForbidden
		}
		if err = s.guardOrgRole(ctx, owner, "member"); err != nil {
			return appPolicy{}, err
		}
	}
	err = json.Unmarshal(fields, &p.Allowed)
	return p, err
}
func (s *service) appDailyTokenQuota(ctx context.Context, id string) (int64, error) {
	p, e := s.localAppPolicy(ctx, appLookup{ID: id})
	return p.Daily, e
}
func (s *service) outboxDestination(ctx context.Context, id string) (string, []byte, bool, error) {
	if s.tenantApps == nil {
		return "", nil, false, nil
	}
	if webhooks := s.tenantApps.store; webhooks.DB != nil {
		return webhooks.WebhookDestination(ctx, id)
	}
	a, ok := s.tenantApps.apps[id]
	return a.settings.WebhookURL, slices.Clone(a.signing), ok && a.settings.WebhookURL != "" && a.settings.Status == "ACTIVE", nil
}

type appContextKey struct{}

func appCaller(ctx context.Context) (appPrincipal, bool) {
	p, ok := ctx.Value(appContextKey{}).(appPrincipal)
	return p, ok
}

func (s *service) lookupApp(ctx context.Context, q appLookup) (appPolicy, error) {
	if s.brain == nil || s.roles.Harness {
		return s.localAppPolicy(ctx, q)
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return internalrpc.DoJSON[appPolicy](ctx, s.brain.Client, "TenantAppPolicy", q, 64<<10)
}

func (s *service) rpcTenantApp(w http.ResponseWriter, r *http.Request) {
	var q appLookup
	if e := decodeCallJSON(http.MaxBytesReader(w, r.Body, 2048), &q); e != nil {
		fail(w, api.ErrInvalid)
		return
	}
	p, e := s.localAppPolicy(r.Context(), q)
	if e != nil {
		fail(w, e)
		return
	}
	writeJSON(w, 200, p)
}

func (s *service) authorizeAppAgent(ctx context.Context, owner api.Scope, agent string) error {
	if s.shadowOnly {
		return authorizeDrillAppAgent(ctx, owner, agent)
	}
	return authn.AuthorizeAgent(ctx, owner, agent, s.localAppPolicy)
}

type appPrincipal = authn.AppPrincipal

func (s *service) applications() authn.Applications {
	return authn.Applications{HTTP: s.authHTTP(), Authority: s.userSigner(), Lookup: s.lookupApp, Remote: s.brain != nil && !s.roles.Harness, InteropRoute: interopRoute}
}

func (s *service) authenticatedApp(r *http.Request) (appPrincipal, error) {
	return s.applications().Authenticate(r)
}

func appHeaders(r *http.Request) bool { return authn.AppHeaders(r) }

func (s *service) exchangeApp(w http.ResponseWriter, r *http.Request) {
	s.applications().Exchange(w, r)
}

func (s *service) guardAppRoute(r *http.Request, p *appPrincipal) error {
	// Creator apps may converse and submit events for restricted analysis.
	// New routes default to denied even with a valid session or run path.
	if p.Policy.Managed {
		switch r.Pattern {
		case "POST " + agentAPIPrefix + "/triggers", "GET " + agentAPIPrefix + "/triggers",
			"GET " + agentAPIPrefix + "/triggers/{trigger_id}", "DELETE " + agentAPIPrefix + "/triggers/{trigger_id}",
			"POST " + agentAPIPrefix + "/triggers/{trigger_id}/events", eventStatusRoute,
			"POST " + agentAPIPrefix + "/runs/{run_id}/briefing-review",
			"POST " + agentAPIPrefix + "/runs/{run_id}/business-outcome",
			"GET " + memoryStudioPrefix + "/core", "PUT " + memoryStudioPrefix + "/core",
			"GET " + memoryStudioPrefix + "/items", "POST " + memoryStudioPrefix + "/items",
			"DELETE " + memoryStudioPrefix + "/items/{memory_id}",
			"GET " + memoryStudioPrefix + "/evidence", "GET " + memoryStudioPrefix + "/{memory_id}/evidence":
			if p.ActorType != "" && p.ActorType != "HUMAN" {
				return api.ErrForbidden
			}
		case "POST " + agentAPIPrefix + "/attachments",
			"POST " + agentAPIPrefix + "/agents/{agent_id}/messages",
			"POST " + agentAPIPrefix + "/sessions/{session_id}/messages",
			"GET " + agentAPIPrefix + "/sessions/{session_id}",
			"GET " + agentAPIPrefix + "/sessions/{session_id}/stream",
			"GET " + agentAPIPrefix + "/sessions/{session_id}/events",
			"GET " + agentAPIPrefix + "/sessions/{session_id}/runs",
			"GET " + agentAPIPrefix + "/sessions/{session_id}/plan",
			"POST " + agentAPIPrefix + "/sessions/{session_id}/steer",
			"GET " + agentAPIPrefix + "/sessions/{session_id}/queue",
			"POST " + agentAPIPrefix + "/sessions/{session_id}/queue",
			"PATCH " + agentAPIPrefix + "/sessions/{session_id}/queue/{item_id}",
			"DELETE " + agentAPIPrefix + "/sessions/{session_id}/queue/{item_id}",
			"POST " + agentAPIPrefix + "/sessions/{session_id}/queue/{item_id}/promote-to-steer",
			"POST " + agentAPIPrefix + "/sessions/{session_id}/artifacts",
			"GET " + agentAPIPrefix + "/sessions/{session_id}/artifacts/{ref}",
			"GET " + agentAPIPrefix + "/sessions/{session_id}/artifacts/{ref}/access",
			"GET " + agentAPIPrefix + "/sessions/{session_id}/tool-results/{ref}",
			"POST " + agentAPIPrefix + "/sessions/{session_id}/calls",
			"DELETE " + agentAPIPrefix + "/sessions/{session_id}/calls/{call_id}",
			"GET " + agentAPIPrefix + "/sessions/{session_id}/computer",
			"POST " + agentAPIPrefix + "/sessions/{session_id}/computer/start",
			"POST " + agentAPIPrefix + "/sessions/{session_id}/computer/stop",
			"POST " + agentAPIPrefix + "/sessions/{session_id}/computer/pause",
			"POST " + agentAPIPrefix + "/sessions/{session_id}/computer/view",
			"POST " + agentAPIPrefix + "/sessions/{session_id}/computer/takeover",
			"DELETE " + agentAPIPrefix + "/sessions/{session_id}/computer/leases/{lease_id}",
			"POST " + agentAPIPrefix + "/sessions/{session_id}/runs/{run_id}/previews/{preview_id}/open",
			"GET " + agentAPIPrefix + "/canvases/{canvas_id}",
			"PUT " + agentAPIPrefix + "/canvases/{canvas_id}",
			"GET " + agentAPIPrefix + "/canvases/{canvas_id}/revisions",
			"GET " + agentAPIPrefix + "/runs/{run_id}",
			"POST " + agentAPIPrefix + "/runs/{run_id}/cancel",
			"POST " + agentAPIPrefix + "/runs/{run_id}/feedback",
			"POST " + agentAPIPrefix + "/runs/{run_id}/respond",
			"POST " + agentAPIPrefix + "/runs/{run_id}/hitl":
		default:
			return api.ErrForbidden
		}
	}
	id := r.PathValue("agent_id")
	sid := r.PathValue("session_id")
	if r.PathValue("canvas_id") != "" {
		if len(r.URL.Query()["session_id"]) != 1 {
			return api.ErrInvalid
		}
		sid = r.URL.Query().Get("session_id")
		if !validCallID(sid) {
			return api.ErrInvalid
		}
	}
	if sid != "" || r.PathValue("run_id") != "" {
		if r.Pattern == "DELETE "+agentAPIPrefix+"/sessions/{session_id}" && len(r.Header.Values("X-Lamp-App-Key")) != 1 {
			return api.ErrForbidden
		}
		if sid == "" {
			res, err := s.workbench(r.Context(), workbenchRequest{Action: "run", Owner: p.Owner, ID: r.PathValue("run_id")})
			if err != nil {
				return err
			}
			if res.Run == nil {
				return store.ErrNotFound
			}
			sid = res.Run.SessionID
		}
		res, err := s.workbench(r.Context(), workbenchRequest{Action: "interactive.room", Owner: p.Owner, ID: sid, ActorID: p.Actor, ActorType: p.ActorType})
		if err != nil {
			return err
		}
		if res.Session == nil || res.Session.AppID != p.Policy.ID {
			return store.ErrNotFound
		}
		id = res.Session.AgentID
		if api.IsSystemAgentID(id) && r.Pattern == "GET "+agentAPIPrefix+"/runs/{run_id}/trace-tree" {
			// Runtime authorizes the exact participant and the complete delegation chain.
			p.AgentID = id
			return nil
		}
	} else {
		switch r.Pattern {
		case "GET " + pluginPrefix + "/cards":
			if p.ActorType == "" {
				p.ActorType = "HUMAN"
			}
			return nil // Runtime verifies the canonical room and participant.
		case "GET " + pluginPrefix, "POST " + pluginPrefix + "/install", "DELETE " + pluginPrefix + "/{package_id}":
			if len(r.Header.Values("X-Lamp-App-Key")) != 1 {
				return api.ErrForbidden
			}
			return nil
		case "GET " + interopManagement, "PUT " + interopManagement, "GET " + interopManagement + "/card", "POST " + agentAPIPrefix + "/agents", "POST " + agentAPIPrefix + "/agents/{agent_id}/versions", "POST " + agentAPIPrefix + "/me/agents/{agent_id}/install",
			"GET " + evolutionPrefix + "/campaigns", "GET " + evolutionPrefix + "/policy", "PUT " + evolutionPrefix + "/policy",
			"GET " + evolutionPrefix + "/browser-workflows",
			"POST " + evolutionPrefix + "/trigger", "POST " + evolutionPrefix + "/{campaign_id}/approve",
			"POST " + evolutionPrefix + "/{campaign_id}/reject", "POST " + evolutionPrefix + "/{campaign_id}/rollback":
			if len(r.Header.Values("X-Lamp-App-Key")) != 1 {
				return api.ErrForbidden
			}
			if id == "" {
				return nil
			} // The create handler checks the decoded blueprint ID.
		case "GET " + agentAPIPrefix + "/specialists", "GET " + agentAPIPrefix + "/mission-control", "GET " + agentAPIPrefix + "/mission-control/stream",
			"POST " + agentAPIPrefix + "/attachments",
			"GET " + memoryStudioPrefix + "/core", "PUT " + memoryStudioPrefix + "/core",
			"GET " + memoryStudioPrefix + "/items", "POST " + memoryStudioPrefix + "/items",
			"DELETE " + memoryStudioPrefix + "/items/{memory_id}",
			"GET " + memoryStudioPrefix + "/evidence", "GET " + memoryStudioPrefix + "/{memory_id}/evidence",
			"GET " + agentAPIPrefix + "/agents", "GET " + agentAPIPrefix + "/me/agents",
			"GET " + agentAPIPrefix + "/channels",
			"POST " + agentAPIPrefix + "/triggers", "GET " + agentAPIPrefix + "/triggers",
			"GET " + agentAPIPrefix + "/triggers/{trigger_id}", "PUT " + agentAPIPrefix + "/triggers/{trigger_id}",
			"DELETE " + agentAPIPrefix + "/triggers/{trigger_id}", "POST " + agentAPIPrefix + "/triggers/{trigger_id}/events", eventStatusRoute:
			return nil
		case "GET " + agentAPIPrefix + "/agents/{agent_id}", "POST " + agentAPIPrefix + "/agents/{agent_id}/messages":
		default:
			if !interopRoute(r) {
				return api.ErrForbidden
			}
			if p.ActorType == "" {
				p.ActorType = "HUMAN"
			}
		}
	}
	if !slices.Contains(p.Policy.Allowed, id) {
		return api.ErrForbidden
	}
	p.AgentID = id
	return nil
}
