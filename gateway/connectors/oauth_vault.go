package connectors

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/gateway/authn"
	"github.com/lamp-agent/lampos/gateway/internalrpc"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/harness/tools/vault"
	"github.com/lamp-agent/lampos/pkg/crypto/envelope"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/redis/go-redis/v9"
)

const connectorNamespace = "connectors"

type Roles struct {
	Gateway, Harness bool
}

type Config struct {
	StorageDriver, SchedulerURL string
	GitHubIssueHooks            []GitHubIssueHookConfig
	Connectors                  []ConnectorOAuthConfig
	ApprovalTools               []string
	MCP                         []MCPConfig
	ActivationTransport         func(MCPConfig) bool
}

// Policy rechecks a live run and its current, owner-scoped grants before
// issuing any token lease. The host retains ownership of MCP installations.
type Policy struct {
	GuardOrgRole func(context.Context, api.Scope, string) error
	Mount        Mount
	Runs         interface {
		GetRun(context.Context, api.Scope, string) (contracts.Run, error)
	}
	Agents registry.Store
}

type Vault struct {
	Client, MCPClient *http.Client
	providers         map[string]connectorProvider
	githubIssueHooks  map[string]githubIssueHook
	storage           *connectorStore
	leases            *vault.Resolver
	policy            Policy
	approvalTools     []string
}

func (c Config) Validate(roles Roles, getenv func(string) string) error {
	if roles.Gateway {
		if len(c.GitHubIssueHooks) != 0 && !roles.Harness && c.SchedulerURL == "" {
			return errors.New("github issue webhooks require scheduler_url on a dedicated Gateway")
		}
		if _, err := c.issueHooks(getenv); err != nil {
			return err
		}
	}
	if !c.HasConnectorVault() || !roles.Gateway && !roles.Harness {
		return nil
	}
	if c.StorageDriver != "postgres" {
		return errors.New("connectors require PostgreSQL storage")
	}
	if _, err := c.oauthProviders(roles, getenv); err != nil {
		return err
	}
	if roles.Harness {
		if _, err := envelope.ParseLocalKeyRing(getenv("LAMP_ENVELOPE_KEYS")); err != nil {
			return errors.New("connectors require LAMP_ENVELOPE_KEYS on Runtime")
		}
	}
	return nil
}

func NewVault(cfg Config, roles Roles, db *sql.DB, cache *redis.Client, policy Policy, getenv func(string) string) (*Vault, error) {
	var hooks map[string]githubIssueHook
	var err error
	if roles.Gateway {
		hooks, err = cfg.issueHooks(getenv)
		if err != nil {
			return nil, err
		}
	}
	v := &Vault{githubIssueHooks: hooks, policy: policy, approvalTools: cfg.ApprovalTools}
	if !cfg.HasConnectorVault() || !roles.Gateway && !roles.Harness {
		if len(hooks) == 0 {
			return nil, nil
		}
		return v, nil
	}
	if cfg.StorageDriver != "postgres" || roles.Gateway && cache == nil || roles.Harness && db == nil {
		return nil, errors.New("connectors require PostgreSQL on Runtime and shared Valkey on Gateway")
	}
	v.providers, err = cfg.oauthProviders(roles, getenv)
	if err != nil {
		return nil, err
	}
	noRedirect := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	v.MCPClient = &http.Client{CheckRedirect: noRedirect}
	if roles.Harness {
		keys, err := envelope.ParseLocalKeyRing(getenv("LAMP_ENVELOPE_KEYS"))
		if err != nil {
			return nil, err
		}
		v.Client = &http.Client{Timeout: 8 * time.Second, CheckRedirect: noRedirect}
		v.storage = &connectorStore{db: db, keys: keys, providers: v.providers, http: v.Client}
		v.leases = vault.NewResolver(v.storage, v.connectorLeasePolicy)
	}
	return v, nil
}

func (v *Vault) RuntimeEnabled() bool { return v != nil && v.storage != nil }

func (v *Vault) CaptureBindings(ctx context.Context, owner api.Scope, names []string) (map[string]string, error) {
	return v.storage.captureBindings(ctx, owner, names)
}

// CheckConnection verifies an existing account against this deployment's
// current provider binding without returning any credential bytes.
func (v *Vault) CheckConnection(ctx context.Context, req vault.Request) error {
	if !v.RuntimeEnabled() {
		return api.ErrForbidden
	}
	_, err := v.storage.Current(ctx, req)
	return err
}

func (v *Vault) List(ctx context.Context, owner api.Scope) ([]Metadata, error) {
	return v.storage.list(ctx, owner)
}

func (s *Vault) connectorLeasePolicy(ctx context.Context, req vault.Request) ([]string, error) {
	if p := s.providers[req.Provider]; p.mcp != nil {
		if s.policy.Mount == nil {
			return nil, api.ErrForbidden
		}
		caller := tools.CurrentMCPCaller(ctx)
		mount, err := s.policy.Mount(*p.mcp)(ctx, req.Owner, caller, "")
		if err != nil || !p.permits(req.Owner) || req.SessionID != caller.SessionID || req.AgentID != caller.AgentID ||
			req.AgentVersion != caller.Version || !strings.HasSuffix(mount, "/"+req.ConnectionID) {
			return nil, api.ErrForbidden
		}
		return p.Scopes, nil
	}
	owner, actor, err := identity.BoundPersonalRun(ctx)
	if err != nil || owner != req.Owner || actor.SessionID != req.SessionID || actor.AgentID != req.AgentID ||
		actor.AgentVersion != req.AgentVersion || harness.UntrustedInterop(ctx) || !ValidID(req.ConnectionID) {
		return nil, api.ErrForbidden
	}
	if s.policy.Runs == nil || s.policy.Agents == nil || s.policy.GuardOrgRole == nil {
		return nil, api.ErrForbidden
	}
	if err := s.policy.GuardOrgRole(ctx, owner, "member"); err != nil {
		return nil, err
	}
	run, err := s.policy.Runs.GetRun(ctx, owner, actor.RunID)
	if err != nil {
		return nil, err
	}
	if run.Origin != contracts.OriginUserTurn || run.LeaseEpoch != actor.LeaseEpoch {
		return nil, api.ErrForbidden
	}
	// Re-resolving a label (or a previously implicit default) after a tool
	// approval must not silently move an action to a different account.
	if err := CheckRunGrant(ctx, s.storage.db, req, run.Checkpoint); err != nil {
		return nil, err
	}
	current, err := registry.ResolveSession(ctx, s.policy.Agents, owner, actor.AgentID, actor.SessionID, actor.AgentVersion)
	if err != nil {
		return nil, err
	}
	scopes := current.Version.ToolPolicy.ConnectorScopes[req.Provider]
	if current.Definition.Status != registry.Active || scopes == nil {
		return nil, api.ErrForbidden
	}
	return scopes, nil
}

type Metadata struct {
	ID           string     `json:"id"`
	Provider     string     `json:"provider"`
	AccountLabel string     `json:"account_label"`
	Scopes       []string   `json:"scopes"`
	ExpiresAt    *time.Time `json:"expires_at,omitempty"`
	Status       string     `json:"status"`
	mcpBinding   string
}

type Intent struct {
	AccountLabel string   `json:"account_label,omitempty"`
	Scopes       []string `json:"scopes,omitempty"`
	ReplaceID    string   `json:"replace_connection_id,omitempty"`
}

type Transaction struct {
	Intent
	// Remember a revoked row too. A callback opened before a second
	// authorize/revoke pair must not restore the old consent.
	RevokedID     string `json:"revoked_id,omitempty"`
	Owner         api.Scope
	Provider      string
	MCPBinding    string `json:"mcp_binding,omitempty"`
	RequireIssuer bool   `json:"require_issuer,omitempty"`
	Verifier      string
	Expiry        time.Time
}

func connectorStateCipher(proof string) (cipher.AEAD, error) {
	key := sha256.Sum256([]byte(proof))
	defer clear(key[:])
	c, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(c)
}

type Request struct {
	Action      string
	Owner       api.Scope
	ID          string
	Code        string
	Transaction *Transaction
}

type Reply struct {
	Connections []Metadata `json:"connections,omitempty"`
	Connection  *Metadata  `json:"connection,omitempty"`
}

// HTTP binds connector endpoints to the gateway's admission, authentication
// and public error contracts. A split gateway posts control calls to Runtime.
type HTTP struct {
	Vault                                        *Vault
	Cache                                        *redis.Client
	Pulse                                        pulse.Control
	Authenticated                                func(func(http.ResponseWriter, *http.Request, api.Scope)) http.HandlerFunc
	Admit                                        func(http.ResponseWriter, *http.Request, api.Scope) bool
	AuthorizationDeadline                        func(context.Context) time.Time
	Fail, WorkbenchError, PulseError, RejectBody func(http.ResponseWriter, error)
	WriteJSON                                    func(http.ResponseWriter, int, any)
	Problem                                      func(http.ResponseWriter, int, string)
	Runtime                                      *internalrpc.Client
}

func (s HTTP) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET "+Path, s.Authenticated(s.connectorList))
	if s.Vault != nil && len(s.Vault.githubIssueHooks) != 0 {
		mux.HandleFunc("POST "+Path+"/github/webhooks/{hook_id}", s.receiveGitHubIssue)
	}
	if s.Vault == nil || len(s.Vault.providers) == 0 {
		return
	}
	mux.HandleFunc("POST "+Path+"/{provider}/authorize", s.Authenticated(s.connectorAuthorize))
	mux.HandleFunc("GET "+Path+"/{provider}/callback", s.connectorCallback)
	mux.HandleFunc("DELETE "+Path+"/{connection_id}", s.Authenticated(s.connectorRevoke))
}

func (s HTTP) connectorList(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	connections := []Metadata{}
	configured := []string{}
	if v := s.Vault; v != nil && len(v.providers) != 0 {
		out, err := s.connectorControl(r.Context(), Request{Action: "list", Owner: owner})
		if err != nil {
			s.Fail(w, err)
			return
		}
		connections = append(connections, out.Connections...)
		for provider, p := range v.providers {
			if p.mcp == nil {
				configured = append(configured, provider)
			}
		}
		slices.Sort(configured)
	}
	s.WriteJSON(w, http.StatusOK, struct {
		Connections         []Metadata `json:"connections"`
		Providers           []string   `json:"providers"`
		ConfiguredProviders []string   `json:"configured_providers"`
	}{Connections: connections, Providers: []string{"github", "google", "slack", "linear", "notion"}, ConfiguredProviders: configured})
}

func (s HTTP) connectorRevoke(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	_, err := s.connectorControl(r.Context(), Request{Action: "revoke", Owner: owner, ID: r.PathValue("connection_id")})
	if err != nil {
		s.Fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}

func (s HTTP) connectorAuthorize(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	p, exists := s.Vault.providers[r.PathValue("provider")]
	if !exists || !p.permits(owner) {
		s.Fail(w, contracts.ErrNotFound)
		return
	}
	var q Intent
	if r.ContentLength != 0 && internalrpc.DecodeStrict(http.MaxBytesReader(w, r.Body, 8192), &q) != nil {
		s.Fail(w, api.ErrInvalid)
		return
	}
	if q.Scopes == nil {
		q.Scopes = p.Scopes
	}
	var err error
	q.Scopes, err = api.NormalizeConnectorScopes(q.Scopes)
	if err != nil || !p.validIntent(q) {
		s.Fail(w, api.ErrInvalid)
		return
	}
	existing, err := s.connectorControl(r.Context(), Request{Action: "authorize", Owner: owner})
	if err != nil {
		s.Fail(w, err)
		return
	}
	var current, revoked string
	for _, account := range existing.Connections {
		if account.Provider == p.Provider && account.AccountLabel == q.AccountLabel {
			if account.Status == "ACTIVE" {
				current = account.ID
			} else {
				revoked = account.ID
			}
			break
		}
	}
	if current != q.ReplaceID {
		s.Fail(w, api.ErrConflict)
		return
	}
	var requireIssuer bool
	if p.mcp != nil {
		requireIssuer, err = p.checkMetadata(r.Context(), s.Vault.MCPClient)
		if err != nil {
			s.Problem(w, http.StatusBadGateway, "mcp_oauth_metadata_unavailable")
			return
		}
	}
	state, proof, err := NewOAuthState()
	if err != nil {
		s.Fail(w, err)
		return
	}
	verifier, challenge, err := identity.NewPKCE()
	if err != nil {
		s.Fail(w, err)
		return
	}
	expiry := time.Now().Add(OAuthStateTTL)
	if deadline := s.AuthorizationDeadline(r.Context()); !deadline.IsZero() && deadline.Before(expiry) {
		expiry = deadline
	}
	tx := Transaction{Intent: q, RevokedID: revoked, Owner: owner, Provider: p.Provider, MCPBinding: p.binding,
		RequireIssuer: requireIssuer, Verifier: verifier, Expiry: expiry}
	payload, err := json.Marshal(tx)
	if err != nil {
		s.Fail(w, err)
		return
	}
	defer clear(payload)
	cipher, err := connectorStateCipher(proof)
	if err != nil {
		s.Fail(w, err)
		return
	}
	sealed := cipher.Seal(nil, nil, payload, []byte(state))
	if err := SetOAuthState(r.Context(), s.Cache, nil, connectorNamespace, OAuthStateKey(state, proof), sealed); err != nil {
		s.Fail(w, err)
		return
	}
	WriteOAuthCookie(w, connectorNamespace, state, proof, !p.insecure)
	s.WriteJSON(w, http.StatusOK, map[string]string{"authorize_url": p.authorizeURL(state, challenge, q.Scopes)})
}

func (p connectorProvider) validIntent(q Intent) bool {
	if p.mcp != nil && (q.AccountLabel != "" || !slices.Equal(q.Scopes, p.Scopes)) {
		return false
	}
	if q.ReplaceID != "" && !ValidID(q.ReplaceID) {
		return false
	}
	if q.AccountLabel != "" && (!utf8.ValidString(q.AccountLabel) || !authn.ValidLoginID(q.AccountLabel, 160)) {
		return false
	}
	return len(q.Scopes) > 0 && scopesContain(p.Scopes, q.Scopes)
}

func (s HTTP) connectorCallback(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		s.Problem(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	p, exists := s.Vault.providers[r.PathValue("provider")]
	if !exists {
		s.Fail(w, contracts.ErrNotFound)
		return
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(query["state"]) != 1 || len(query["code"]) != 1 || query.Get("error") != "" ||
		p.mcp != nil && query.Has("iss") && (len(query["iss"]) != 1 || query.Get("iss") != p.mcp.OAuth.Issuer) {
		s.Fail(w, api.ErrInvalid)
		return
	}
	state, code := query.Get("state"), query.Get("code")
	if !validConnectorToken(code) {
		s.Fail(w, api.ErrInvalid)
		return
	}
	proof, err := ReadOAuthCookie(r, connectorNamespace, state, !p.insecure)
	if err != nil {
		s.Fail(w, api.ErrForbidden)
		return
	}
	var sealed []byte
	if err := ConsumeOAuthState(r.Context(), s.Cache, nil, connectorNamespace, OAuthStateKey(state, proof), &sealed); err != nil {
		s.Fail(w, api.ErrForbidden)
		return
	}
	WriteOAuthCookie(w, connectorNamespace, state, "", !p.insecure)
	cipher, err := connectorStateCipher(proof)
	if err != nil {
		s.Fail(w, err)
		return
	}
	payload, err := cipher.Open(nil, nil, sealed, []byte(state))
	defer clear(payload)
	var tx Transaction
	if err != nil || json.Unmarshal(payload, &tx) != nil || tx.Provider != p.Provider || tx.MCPBinding != p.binding ||
		tx.RequireIssuer && !query.Has("iss") || !p.permits(tx.Owner) || !time.Now().Before(tx.Expiry) {
		s.Fail(w, api.ErrForbidden)
		return
	}
	if !s.Admit(w, r, tx.Owner) {
		return
	}
	out, err := s.connectorControl(r.Context(), Request{Action: "callback", Owner: tx.Owner, Code: code, Transaction: &tx})
	if err != nil {
		s.Fail(w, err)
		return
	}
	s.WriteJSON(w, http.StatusOK, out.Connection)
}

func (s HTTP) connectorControl(ctx context.Context, q Request) (Reply, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if s.Runtime != nil {
		return internalrpc.DoJSON[Reply](ctx, s.Runtime, "Connector", q, 16<<20)
	}
	return s.Vault.Apply(ctx, q)
}

func (s HTTP) MountRPC(mux *http.ServeMux, verifyGateway func(*http.Request) bool) {
	if !s.Vault.RuntimeEnabled() {
		return
	}
	mux.HandleFunc("POST "+internalrpc.Prefix+"Connector", func(w http.ResponseWriter, r *http.Request) {
		if !verifyGateway(r) {
			s.Problem(w, http.StatusUnauthorized, "invalid_service_identity")
			return
		}
		var q Request
		if internalrpc.DecodeStrict(http.MaxBytesReader(w, r.Body, 32<<10), &q) != nil {
			s.Fail(w, api.ErrInvalid)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		out, err := s.Vault.Apply(ctx, q)
		if err != nil {
			s.Fail(w, err)
			return
		}
		s.WriteJSON(w, http.StatusOK, out)
	})
}

func (s *Vault) Apply(ctx context.Context, q Request) (Reply, error) {
	if !s.RuntimeEnabled() {
		return Reply{}, contracts.ErrNotFound
	}
	if s.policy.GuardOrgRole == nil {
		return Reply{}, api.ErrForbidden
	}
	if q.Owner.Validate() != nil || !authn.LiveTicketOwner(q.Owner) || strings.HasPrefix(q.Owner.TenantID, "app.") ||
		q.Action != "callback" && (q.Transaction != nil || q.Code != "") ||
		q.Action != "revoke" && q.ID != "" {
		return Reply{}, api.ErrInvalid
	}
	role := "member"
	if q.Action == "list" {
		role = "viewer"
	}
	if err := s.policy.GuardOrgRole(ctx, q.Owner, role); err != nil {
		return Reply{}, err
	}
	switch q.Action {
	case "list":
		values, err := s.storage.list(ctx, q.Owner)
		return Reply{Connections: values}, err
	case "authorize":
		if err := s.storage.verifyOwner(ctx, q.Owner); err != nil {
			return Reply{}, err
		}
		values, err := s.storage.list(ctx, q.Owner)
		return Reply{Connections: values}, err
	case "revoke":
		if !ValidID(q.ID) {
			return Reply{}, api.ErrInvalid
		}
		return Reply{}, s.storage.revoke(ctx, q.Owner, q.ID)
	case "callback":
		tx := q.Transaction
		if tx == nil || tx.Owner != q.Owner || !validConnectorToken(q.Code) || !ValidOAuthNonce(tx.Verifier) ||
			!tx.Expiry.After(time.Now()) || tx.Expiry.After(time.Now().Add(OAuthStateTTL)) {
			return Reply{}, api.ErrInvalid
		}
		if err := defcon.CheckWrite(); err != nil {
			return Reply{}, err
		}
		p, ok := s.providers[tx.Provider]
		scopes, err := api.NormalizeConnectorScopes(tx.Scopes)
		if err != nil || !ok || tx.MCPBinding != p.binding || !p.permits(q.Owner) ||
			!p.validIntent(Intent{AccountLabel: tx.AccountLabel, Scopes: scopes, ReplaceID: tx.ReplaceID}) ||
			tx.RevokedID != "" && (tx.ReplaceID != "" || !ValidID(tx.RevokedID)) {
			return Reply{}, api.ErrInvalid
		}
		if err := s.storage.verifyOwner(ctx, q.Owner); err != nil {
			return Reply{}, err
		}
		tokens, granted, err := p.exchange(ctx, s.Client, q.Code, tx.Verifier, "", scopes)
		if err != nil {
			return Reply{}, err
		}
		if err := s.policy.GuardOrgRole(ctx, q.Owner, "member"); err != nil {
			return Reply{}, err
		}
		expected := connectorGrant{active: tx.ReplaceID, revoked: tx.RevokedID}
		connection, err := s.storage.put(ctx, q.Owner, p.Provider, tx.AccountLabel, expected, granted, tokens)
		return Reply{Connection: &connection}, err
	default:
		return Reply{}, api.ErrInvalid
	}
}
