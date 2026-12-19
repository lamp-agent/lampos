package gateway

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/authn"
	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/gateway/internalrpc"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
	"github.com/redis/go-redis/v9"
)

// Preserve the gateway configuration surface while keeping the credential
// implementations in authn.
type (
	BootstrapGrant         = authn.BootstrapGrant
	OIDCConfig             = authn.OIDCConfig
	OIDCProviderConfig     = authn.OIDCProviderConfig
	OrganizationRBACConfig = authn.OrganizationRBACConfig
	OrganizationBootstrap  = authn.OrganizationBootstrap
	oidcService            = authn.OIDCService
)

func (s *service) authHTTP() authn.HTTP {
	return authn.HTTP{Decode: decodeCallJSON, WriteJSON: writeJSON, Problem: callProblem, Fail: fail, WorkbenchError: workbenchError, Admit: s.admit}
}

func (s *service) userSigner() *identity.Authority {
	if s.access == nil {
		return nil
	}
	return s.access.userAuthority
}

func validLoginID(id string, maxBytes int) bool { return authn.ValidLoginID(id, maxBytes) }
func isLocalHost(address string) bool           { return authn.IsLocalHost(address) }

func (s *service) localFixture() bool {
	return s.config.PasswordlessLocalFixture && s.config.Storage.Driver == "memory" &&
		s.roles.Gateway && s.roles.Harness && s.brain == nil && s.config.RuntimeURL == "" && isLocalHost(s.config.Listen)
}

func (s *service) localLogin(r *http.Request) bool {
	return s.localFixture() && authn.LocalLogin(r)
}

func (s *service) login() authn.Login {
	login := authn.Login{HTTP: s.authHTTP(), Authority: s.userSigner(), Driver: s.config.Storage.Driver, LocalFixture: s.localFixture(), Change: s.changeUserCredential}
	if s.access != nil {
		login.Keys = s.access.bootstrapKeys
	}
	return login
}

func (s *service) mountPhase4Auth(mux *http.ServeMux) {
	if !s.roles.Gateway {
		return
	}
	login := s.login()
	mux.HandleFunc("POST /v1/auth/passwordless", login.Passwordless)
	mux.HandleFunc("POST /v1/auth/refresh", login.RefreshUser)
	mux.HandleFunc("GET /v1/me", s.authenticated(s.currentUser))
}

func (s *service) currentUser(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	if s.config.OrganizationRBAC.Enabled {
		out, err := s.organizations().Control(r.Context(), authn.OrganizationRequest{Owner: owner, Action: "profile"})
		if err != nil {
			fail(w, err)
			return
		}
		if out.Profile != nil {
			s.writeCurrentUser(w, owner, out.Profile.DotID, *out.Profile)
			return
		}
	}
	dot, primary, err := s.control().EnsureDot(r.Context(), owner)
	if err != nil {
		fail(w, err)
		return
	}
	s.writeCurrentUser(w, owner, dot.ID, primary)
}

// A separated Gateway cannot attest the Runtime's provider configuration.
// Do not infer demo mode from the hostname, handle or a single fallback.
func (s *service) localChatFixture() bool {
	cfg := s.config.Providers
	if !s.roles.Harness || len(cfg.Routes[providers.DotChat]) == 0 {
		return false
	}
	for _, role := range []providers.Role{providers.DotChat, providers.Economy, providers.Frontier, providers.Worker, cfg.DegradedModelRole} {
		for _, name := range cfg.Routes[role] {
			if cfg.Endpoints[name].Protocol != "loopback" {
				return false
			}
		}
	}
	return true
}

func (s *service) writeCurrentUser(w http.ResponseWriter, owner api.Scope, dotID string, primary harness.Session) {
	resp := map[string]any{
		"user":            map[string]string{"id": owner.UserID, "tenant_id": owner.TenantID},
		"dot":             map[string]string{"id": dotID, "user_id": owner.UserID},
		"primary_session": sessionJSON(primary),
	}
	if s.localChatFixture() {
		resp["loopback_chat"] = true
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *service) applyAuth(ctx context.Context, q authn.Change) (api.Scope, error) {
	credentials := authn.Credentials{Driver: s.config.Storage.Driver, LocalFixture: s.config.PasswordlessLocalFixture, OrganizationRBAC: s.config.OrganizationRBAC.Enabled, DB: s.db, Repo: s.repo}
	if s.access != nil {
		credentials.Memory = s.access.memoryAuth
	}
	return credentials.Apply(ctx, q)
}

func (s *service) changeUserCredential(ctx context.Context, change authn.Change) (api.Scope, error) {
	if s.brain == nil || s.roles.Harness {
		return s.applyAuth(ctx, change)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	owner, err := internalrpc.DoJSON[api.Scope](ctx, s.brain.Client, "Auth", change, 4096)
	if err != nil {
		return api.Scope{}, err
	}
	return owner, owner.Validate()
}

// Called only after the Runtime RPC gateway-workload check.
func (s *service) rpcPhase4Auth(w http.ResponseWriter, r *http.Request) {
	if s.runtimeAuthority == nil {
		callProblem(w, http.StatusUnauthorized, "invalid_service_identity")
		return
	}
	var q authn.Change
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 4096), &q) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	if q.Action == "login" && q.TicketDigest == "" {
		fail(w, api.ErrForbidden)
		return
	}
	owner, err := s.applyAuth(r.Context(), q)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, owner)
}

func newOIDCService(cfg OIDCConfig, getenv func(string) string) (*oidcService, error) {
	return authn.NewOIDCService(cfg, getenv)
}

func (s *service) mountOIDC(mux *http.ServeMux) {
	if !s.roles.Gateway {
		return
	}
	oidc := authn.OIDC{Login: s.login(), Providers: s.oidc, Limit: s.limits.admit}
	if s.cache != nil {
		oidc.States = oidcStates{cache: s.cache}
	}
	mux.HandleFunc("GET /v1/auth/oidc/providers", oidc.List)
	if s.oidc != nil {
		mux.HandleFunc("GET /v1/auth/oidc/{provider}/login", oidc.Start)
		mux.HandleFunc("GET /v1/auth/oidc/{provider}/callback", oidc.Callback)
	}
}

// Bind OIDC to the shared OAuth cookie and state store, with no memory fallback.
type oidcStates struct{ cache *redis.Client }

func (oidcStates) New() (string, string, error) { return connectors.NewOAuthState() }

func (o oidcStates) Save(ctx context.Context, w http.ResponseWriter, state, proof string, secure bool, lease authn.OIDCState) error {
	if err := connectors.SetOAuthState(ctx, o.cache, nil, "oidc", connectors.OAuthStateKey(state, proof), lease); err != nil {
		return err
	}
	connectors.WriteOAuthCookie(w, "oidc", state, proof, secure)
	return nil
}

func (o oidcStates) Consume(w http.ResponseWriter, r *http.Request, state string, secure bool) (authn.OIDCState, error) {
	var lease authn.OIDCState
	proof, err := connectors.ReadOAuthCookie(r, "oidc", state, secure)
	if err != nil {
		return lease, err
	}
	if err = connectors.ConsumeOAuthState(r.Context(), o.cache, nil, "oidc", connectors.OAuthStateKey(state, proof), &lease); err != nil {
		return lease, err
	}
	connectors.WriteOAuthCookie(w, "oidc", state, "", secure)
	return lease, nil
}

func (cfg Config) validateOrganizationRBAC() error {
	return cfg.OrganizationRBAC.Validate(cfg.Storage.Driver)
}

func (s *service) organizations() authn.Organizations {
	return authn.Organizations{Config: s.config.OrganizationRBAC, DB: s.db, Profile: s.orgProfile, Remote: s.remoteOrganization}
}

func (s *service) orgProfile(ctx context.Context, owner api.Scope) (harness.Session, error) {
	if s.agents == nil || s.repo == nil {
		return harness.Session{}, api.ErrUnavailable
	}
	snap, err := s.agents.Resolve(ctx, owner, harness.DefaultAgentID, 0)
	if err != nil {
		return harness.Session{}, err
	}
	return s.repo.Get(ctx, owner, snap.Binding.PrimarySessionID)
}

func (s *service) guardOrgRole(ctx context.Context, owner api.Scope, role string) error {
	return s.organizations().Guard(ctx, owner, role)
}

func (s *service) checkOrgRole(ctx context.Context, owner api.Scope, role string) (bool, error) {
	return s.organizations().Check(ctx, owner, role)
}

func (s *service) guardOrgControl(ctx context.Context, owner api.Scope, method string) error {
	return s.organizations().GuardControl(ctx, owner, method)
}

func (s *service) watchCallOrg(ctx context.Context, cancel context.CancelFunc, owner api.Scope) func() {
	return s.organizations().WatchCall(ctx, cancel, owner)
}

func (s *service) guardOrgRequest(r *http.Request, owner api.Scope) error {
	// Erasure has an independent same-tenant administrative grant and must
	// remain available when an organization is suspended.
	if r.Pattern == "POST "+agentAPIPrefix+"/users/{user_id}/erase" ||
		r.Pattern == "GET "+agentAPIPrefix+"/users/{user_id}/erase" ||
		r.Pattern == "POST "+agentAPIPrefix+"/apps/{app_id}/users/{user_id}/erase" ||
		r.Pattern == "GET "+agentAPIPrefix+"/apps/{app_id}/users/{user_id}/erase" {
		return nil
	}
	role := "member"
	if (r.Method == http.MethodGet || r.Method == http.MethodHead) && r.Pattern != "GET "+mcpEndpoint {
		role = "viewer"
	}
	return s.guardOrgRole(r.Context(), owner, role)
}

func (s *service) mountOrgRBAC(mux *http.ServeMux) {
	if !s.roles.Gateway {
		return
	}
	mux.HandleFunc("GET /v1/orgs", s.authenticated(func(w http.ResponseWriter, r *http.Request, owner api.Scope) {
		s.organizations().Serve(s.authHTTP(), w, r, owner, "list")
	}))
	if !s.config.OrganizationRBAC.Enabled {
		return
	}
	for route, action := range map[string]string{
		"POST /v1/orgs":                              "create",
		"GET /v1/orgs/{org_id}/members":              "members",
		"PUT /v1/orgs/{org_id}/members/{user_id}":    "put",
		"DELETE /v1/orgs/{org_id}/members/{user_id}": "delete",
	} {
		mux.HandleFunc(route, s.authenticated(func(w http.ResponseWriter, r *http.Request, owner api.Scope) {
			s.organizations().Serve(s.authHTTP(), w, r, owner, action)
		}))
	}
}

func (s *service) remoteOrganization(ctx context.Context, q authn.OrganizationRequest) (authn.OrganizationReply, error) {
	var reply authn.OrganizationReply
	if s.brain == nil || !s.brain.HasAuthority() {
		return reply, api.ErrUnavailable
	}
	body, err := s.brain.post(ctx, "Organization", q)
	if err != nil {
		return reply, err
	}
	defer body.Close()
	if err := decodeCallJSON(io.LimitReader(body, 2<<20), &reply); err != nil {
		return reply, api.ErrUnavailable
	}
	return reply, nil
}

func (s *service) rpcOrganization(w http.ResponseWriter, r *http.Request) {
	if s.runtimeAuthority == nil {
		callProblem(w, http.StatusUnauthorized, "invalid_service_identity")
		return
	}
	var q authn.OrganizationRequest
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 8192), &q) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	out, err := s.organizations().Local(ctx, q)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

const developerAppsPath = agentAPIPrefix + "/developer/apps"

func (s *service) developerControl() authn.DeveloperApps {
	apps := authn.DeveloperApps{HTTP: s.authHTTP(), ShadowOnly: s.shadowOnly, Guard: s.guardOrgRole, Revision: publicationRevision, NewID: newUUID, Unavailable: errWorkbenchUnavailable}
	if s.roles.Harness {
		apps.DB = s.db
	} else if s.brain != nil {
		apps.Remote = func(ctx context.Context, q authn.DeveloperAppRequest) (authn.DeveloperAppReply, error) {
			return internalrpc.DoJSON[authn.DeveloperAppReply](ctx, s.brain.Client, "DeveloperApps", q, 16<<20)
		}
	}
	return apps
}

func (s *service) developerApps(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	_, app := appCaller(r.Context())
	s.developerControl().Serve(w, r, owner, app)
}

func (s *service) mountDeveloperApps(mux *http.ServeMux) {
	if s.roles.Harness {
		mux.HandleFunc("POST "+brainPrefix+"DeveloperApps", func(w http.ResponseWriter, r *http.Request) {
			if s.runtimeAuthority == nil || !s.verifyBrainCaller(r, identity.Gateway) {
				callProblem(w, http.StatusUnauthorized, "invalid_service_identity")
				return
			}
			var q authn.DeveloperAppRequest
			if decodeCallJSON(http.MaxBytesReader(w, r.Body, 8<<10), &q) != nil {
				fail(w, api.ErrInvalid)
				return
			}
			out, err := s.developerControl().Control(r.Context(), q)
			if err != nil {
				workbenchError(w, err)
				return
			}
			writeJSON(w, http.StatusOK, out)
		})
	}
	if s.roles.Gateway {
		mux.HandleFunc("GET "+developerAppsPath, s.authenticated(s.developerApps))
		mux.HandleFunc("POST "+developerAppsPath, s.authenticated(s.developerApps))
		mux.HandleFunc("POST "+developerAppsPath+"/{app_id}/rotate", s.authenticated(s.developerApps))
		mux.HandleFunc("DELETE "+developerAppsPath+"/{app_id}", s.authenticated(s.developerApps))
	}
}
