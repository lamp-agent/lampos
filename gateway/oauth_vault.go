package gateway

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/harness/tools/vault"
	"github.com/lamp-agent/lampos/pkg/crypto/envelope"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

const connectorNamespace = "connectors"

type connectorVault struct {
	mcpClient *http.Client
	providers map[string]connectorProvider
	http      *http.Client
	storage   *connectorStore
	leases    *vault.Resolver
}

func (c Config) validateConnectors(roles Roles, getenv func(string) string) error {
	if roles.Gateway {
		if len(c.GitHubIssueHooks) != 0 && !roles.Harness && c.SchedulerURL == "" {
			return errors.New("github issue webhooks require scheduler_url on a dedicated Gateway")
		}
		if _, err := c.issueHooks(getenv); err != nil {
			return err
		}
	}
	if !c.hasConnectorVault() || !roles.Gateway && !roles.Harness {
		return nil
	}
	if c.Storage.Driver != "postgres" {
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

func (s *service) initConnectorVault(getenv func(string) string) error {
	if s.roles.Gateway {
		hooks, err := s.config.issueHooks(getenv)
		if err != nil {
			return err
		}
		s.githubIssueHooks = hooks
	}
	if !s.config.hasConnectorVault() || !s.roles.Gateway && !s.roles.Harness {
		return nil
	}
	if s.config.Storage.Driver != "postgres" || s.roles.Gateway && s.cache == nil || s.roles.Harness && s.db == nil {
		return errors.New("connectors require PostgreSQL on Runtime and shared Valkey on Gateway")
	}
	providers, err := s.config.oauthProviders(s.roles, getenv)
	if err != nil {
		return err
	}
	v := &connectorVault{providers: providers, mcpClient: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}}
	if s.roles.Harness {
		keys, err := envelope.ParseLocalKeyRing(getenv("LAMP_ENVELOPE_KEYS"))
		if err != nil {
			return err
		}
		v.http = &http.Client{Timeout: 8 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}}
		v.storage = &connectorStore{db: s.db, keys: keys, providers: providers, http: v.http}
		v.leases = vault.NewResolver(v.storage, s.connectorLeasePolicy)
	}
	s.connectorVault = v
	return nil
}

func (s *service) connectorLeasePolicy(ctx context.Context, req vault.Request) ([]string, error) {
	if p := s.connectorVault.providers[req.Provider]; p.mcp != nil {
		caller := tools.CurrentMCPCaller(ctx)
		mount, err := s.mcpMount(*p.mcp)(ctx, req.Owner, caller, "")
		if err != nil || !p.permits(req.Owner) || req.SessionID != caller.SessionID || req.AgentID != caller.AgentID ||
			req.AgentVersion != caller.Version || !strings.HasSuffix(mount, "/"+req.ConnectionID) {
			return nil, api.ErrForbidden
		}
		return p.Scopes, nil
	}
	owner, actor, err := identity.BoundPersonalRun(ctx)
	if err != nil || owner != req.Owner || actor.SessionID != req.SessionID || actor.AgentID != req.AgentID ||
		actor.AgentVersion != req.AgentVersion || harness.UntrustedInterop(ctx) || !connectorID.MatchString(req.ConnectionID) {
		return nil, api.ErrForbidden
	}
	if err := s.guardOrgRole(ctx, owner, "member"); err != nil {
		return nil, err
	}
	run, err := s.runs.GetRun(ctx, owner, actor.RunID)
	if err != nil {
		return nil, err
	}
	if run.Origin != store.OriginUserTurn || run.LeaseEpoch != actor.LeaseEpoch {
		return nil, api.ErrForbidden
	}
	// Re-resolving a label (or a previously implicit default) after a tool
	// approval must not silently move an action to a different account.
	if err := s.connectorVault.storage.checkRunGrant(ctx, req, run.Checkpoint); err != nil {
		return nil, err
	}
	current, err := registry.ResolveSession(ctx, s.agents, owner, actor.AgentID, actor.SessionID, actor.AgentVersion)
	if err != nil {
		return nil, err
	}
	scopes := current.Version.ToolPolicy.ConnectorScopes[req.Provider]
	if current.Definition.Status != registry.Active || scopes == nil {
		return nil, api.ErrForbidden
	}
	return scopes, nil
}

type connectorMetadata struct {
	ID           string     `json:"id"`
	Provider     string     `json:"provider"`
	AccountLabel string     `json:"account_label"`
	Scopes       []string   `json:"scopes"`
	ExpiresAt    *time.Time `json:"expires_at,omitempty"`
	Status       string     `json:"status"`
	mcpBinding   string
}

type connectorIntent struct {
	AccountLabel string   `json:"account_label,omitempty"`
	Scopes       []string `json:"scopes,omitempty"`
	ReplaceID    string   `json:"replace_connection_id,omitempty"`
}

type connectorState struct {
	connectorIntent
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

type connectorRequest struct {
	Action      string
	Owner       api.Scope
	ID          string
	Code        string
	Transaction *connectorState
}

type connectorReply struct {
	Connections []connectorMetadata `json:"connections,omitempty"`
	Connection  *connectorMetadata  `json:"connection,omitempty"`
}

func (s *service) registerConnectorRoutes(mux *http.ServeMux) {
	if !s.roles.Gateway {
		return
	}
	mux.HandleFunc("GET "+connectorPath, s.authenticated(s.connectorList))
	if len(s.githubIssueHooks) != 0 {
		mux.HandleFunc("POST "+connectorPath+"/github/webhooks/{hook_id}", s.receiveGitHubIssue)
	}
	if s.connectorVault == nil {
		return
	}
	mux.HandleFunc("POST "+connectorPath+"/{provider}/authorize", s.authenticated(s.connectorAuthorize))
	mux.HandleFunc("GET "+connectorPath+"/{provider}/callback", s.connectorCallback)
	mux.HandleFunc("DELETE "+connectorPath+"/{connection_id}", s.authenticated(s.connectorRevoke))
}

func (s *service) connectorList(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	connections := []connectorMetadata{}
	configured := []string{}
	if v := s.connectorVault; v != nil {
		out, err := s.connectorControl(r.Context(), connectorRequest{Action: "list", Owner: owner})
		if err != nil {
			fail(w, err)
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
	writeJSON(w, http.StatusOK, struct {
		Connections         []connectorMetadata `json:"connections"`
		Providers           []string            `json:"providers"`
		ConfiguredProviders []string            `json:"configured_providers"`
	}{Connections: connections, Providers: []string{"github", "google", "slack", "linear", "notion"}, ConfiguredProviders: configured})
}

func (s *service) connectorRevoke(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	_, err := s.connectorControl(r.Context(), connectorRequest{Action: "revoke", Owner: owner, ID: r.PathValue("connection_id")})
	if err != nil {
		fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}

func (s *service) connectorAuthorize(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	p, exists := s.connectorVault.providers[r.PathValue("provider")]
	if !exists || !p.permits(owner) {
		fail(w, store.ErrNotFound)
		return
	}
	var q connectorIntent
	if r.ContentLength != 0 && decodeCallJSON(http.MaxBytesReader(w, r.Body, 8192), &q) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	if q.Scopes == nil {
		q.Scopes = p.Scopes
	}
	var err error
	q.Scopes, err = api.NormalizeConnectorScopes(q.Scopes)
	if err != nil || !p.validIntent(q) {
		fail(w, api.ErrInvalid)
		return
	}
	existing, err := s.connectorControl(r.Context(), connectorRequest{Action: "authorize", Owner: owner})
	if err != nil {
		fail(w, err)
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
		fail(w, api.ErrConflict)
		return
	}
	var requireIssuer bool
	if p.mcp != nil {
		requireIssuer, err = p.checkMetadata(r.Context(), s.connectorVault.mcpClient)
		if err != nil {
			callProblem(w, http.StatusBadGateway, "mcp_oauth_metadata_unavailable")
			return
		}
	}
	state, proof, err := newOAuthState()
	if err != nil {
		fail(w, err)
		return
	}
	verifier, challenge, err := identity.NewPKCE()
	if err != nil {
		fail(w, err)
		return
	}
	expiry := time.Now().Add(oauthStateTTL)
	if deadline := authorizationDeadline(r.Context()); !deadline.IsZero() && deadline.Before(expiry) {
		expiry = deadline
	}
	tx := connectorState{connectorIntent: q, RevokedID: revoked, Owner: owner, Provider: p.Provider, MCPBinding: p.binding,
		RequireIssuer: requireIssuer, Verifier: verifier, Expiry: expiry}
	payload, err := json.Marshal(tx)
	if err != nil {
		fail(w, err)
		return
	}
	defer clear(payload)
	cipher, err := connectorStateCipher(proof)
	if err != nil {
		fail(w, err)
		return
	}
	sealed := cipher.Seal(nil, nil, payload, []byte(state))
	if err := setOAuthState(r.Context(), s.cache, nil, connectorNamespace, oauthStateKey(state, proof), sealed); err != nil {
		fail(w, err)
		return
	}
	writeOAuthCookie(w, connectorNamespace, state, proof, !p.insecure)
	writeJSON(w, http.StatusOK, map[string]string{"authorize_url": p.authorizeURL(state, challenge, q.Scopes)})
}

func (p connectorProvider) validIntent(q connectorIntent) bool {
	if p.mcp != nil && (q.AccountLabel != "" || !slices.Equal(q.Scopes, p.Scopes)) {
		return false
	}
	if q.ReplaceID != "" && !connectorID.MatchString(q.ReplaceID) {
		return false
	}
	if q.AccountLabel != "" && (!utf8.ValidString(q.AccountLabel) || !validLoginID(q.AccountLabel, 160)) {
		return false
	}
	return len(q.Scopes) > 0 && scopesContain(p.Scopes, q.Scopes)
}

func (s *service) connectorCallback(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		callProblem(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	p, exists := s.connectorVault.providers[r.PathValue("provider")]
	if !exists {
		fail(w, store.ErrNotFound)
		return
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(query["state"]) != 1 || len(query["code"]) != 1 || query.Get("error") != "" ||
		p.mcp != nil && query.Has("iss") && (len(query["iss"]) != 1 || query.Get("iss") != p.mcp.OAuth.Issuer) {
		fail(w, api.ErrInvalid)
		return
	}
	state, code := query.Get("state"), query.Get("code")
	if !validConnectorToken(code) {
		fail(w, api.ErrInvalid)
		return
	}
	proof, err := readOAuthCookie(r, connectorNamespace, state, !p.insecure)
	if err != nil {
		fail(w, api.ErrForbidden)
		return
	}
	var sealed []byte
	if err := consumeOAuthState(r.Context(), s.cache, nil, connectorNamespace, oauthStateKey(state, proof), &sealed); err != nil {
		fail(w, api.ErrForbidden)
		return
	}
	writeOAuthCookie(w, connectorNamespace, state, "", !p.insecure)
	cipher, err := connectorStateCipher(proof)
	if err != nil {
		fail(w, err)
		return
	}
	payload, err := cipher.Open(nil, nil, sealed, []byte(state))
	defer clear(payload)
	var tx connectorState
	if err != nil || json.Unmarshal(payload, &tx) != nil || tx.Provider != p.Provider || tx.MCPBinding != p.binding ||
		tx.RequireIssuer && !query.Has("iss") || !p.permits(tx.Owner) || !time.Now().Before(tx.Expiry) {
		fail(w, api.ErrForbidden)
		return
	}
	if !s.admit(w, r, tx.Owner) {
		return
	}
	out, err := s.connectorControl(r.Context(), connectorRequest{Action: "callback", Owner: tx.Owner, Code: code, Transaction: &tx})
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, out.Connection)
}

func (s *service) connectorControl(ctx context.Context, q connectorRequest) (connectorReply, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if s.brain != nil && !s.roles.Harness {
		body, err := s.brain.post(ctx, "Connector", q)
		if err != nil {
			return connectorReply{}, err
		}
		defer body.Close()
		var out connectorReply
		err = json.NewDecoder(io.LimitReader(body, 16<<20)).Decode(&out)
		return out, err
	}
	return s.applyConnector(ctx, q)
}

func (s *service) mountConnectorRPC(mux *http.ServeMux) {
	if !s.roles.Harness || s.connectorVault == nil {
		return
	}
	mux.HandleFunc("POST "+brainPrefix+"Connector", func(w http.ResponseWriter, r *http.Request) {
		if s.runtimeAuthority == nil || !s.verifyBrainCaller(r, identity.Gateway) {
			callProblem(w, http.StatusUnauthorized, "invalid_service_identity")
			return
		}
		var q connectorRequest
		if decodeCallJSON(http.MaxBytesReader(w, r.Body, 32<<10), &q) != nil {
			fail(w, api.ErrInvalid)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		out, err := s.applyConnector(ctx, q)
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, http.StatusOK, out)
	})
}

func (s *service) applyConnector(ctx context.Context, q connectorRequest) (connectorReply, error) {
	v := s.connectorVault
	if v == nil || v.storage == nil {
		return connectorReply{}, store.ErrNotFound
	}
	if q.Owner.Validate() != nil || !liveTicketOwner(q.Owner) || strings.HasPrefix(q.Owner.TenantID, "app.") ||
		q.Action != "callback" && (q.Transaction != nil || q.Code != "") ||
		q.Action != "revoke" && q.ID != "" {
		return connectorReply{}, api.ErrInvalid
	}
	role := "member"
	if q.Action == "list" {
		role = "viewer"
	}
	if err := s.guardOrgRole(ctx, q.Owner, role); err != nil {
		return connectorReply{}, err
	}
	switch q.Action {
	case "list":
		values, err := v.storage.list(ctx, q.Owner)
		return connectorReply{Connections: values}, err
	case "authorize":
		if err := v.storage.verifyOwner(ctx, q.Owner); err != nil {
			return connectorReply{}, err
		}
		values, err := v.storage.list(ctx, q.Owner)
		return connectorReply{Connections: values}, err
	case "revoke":
		if !connectorID.MatchString(q.ID) {
			return connectorReply{}, api.ErrInvalid
		}
		return connectorReply{}, v.storage.revoke(ctx, q.Owner, q.ID)
	case "callback":
		tx := q.Transaction
		if tx == nil || tx.Owner != q.Owner || !validConnectorToken(q.Code) || !validOAuthNonce(tx.Verifier) ||
			!tx.Expiry.After(time.Now()) || tx.Expiry.After(time.Now().Add(oauthStateTTL)) {
			return connectorReply{}, api.ErrInvalid
		}
		if err := defcon.CheckWrite(); err != nil {
			return connectorReply{}, err
		}
		p, ok := v.providers[tx.Provider]
		scopes, err := api.NormalizeConnectorScopes(tx.Scopes)
		if err != nil || !ok || tx.MCPBinding != p.binding || !p.permits(q.Owner) ||
			!p.validIntent(connectorIntent{AccountLabel: tx.AccountLabel, Scopes: scopes, ReplaceID: tx.ReplaceID}) ||
			tx.RevokedID != "" && (tx.ReplaceID != "" || !connectorID.MatchString(tx.RevokedID)) {
			return connectorReply{}, api.ErrInvalid
		}
		if err := v.storage.verifyOwner(ctx, q.Owner); err != nil {
			return connectorReply{}, err
		}
		tokens, granted, err := p.exchange(ctx, v.http, q.Code, tx.Verifier, "", scopes)
		if err != nil {
			return connectorReply{}, err
		}
		if err := s.guardOrgRole(ctx, q.Owner, "member"); err != nil {
			return connectorReply{}, err
		}
		expected := connectorGrant{active: tx.ReplaceID, revoked: tx.RevokedID}
		connection, err := v.storage.put(ctx, q.Owner, p.Provider, tx.AccountLabel, expected, granted, tokens)
		return connectorReply{Connection: &connection}, err
	default:
		return connectorReply{}, api.ErrInvalid
	}
}
