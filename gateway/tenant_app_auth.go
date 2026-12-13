package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type appPrincipal struct {
	Policy    appPolicy
	Owner     api.Scope
	Actor     string
	ActorType string
	AgentID   string
	ExpiresAt int64
	Deadline  time.Time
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
	var p appPolicy
	b, err := s.brain.post(ctx, "TenantAppPolicy", q)
	if err != nil {
		return p, err
	}
	defer b.Close()
	err = json.NewDecoder(io.LimitReader(b, 64<<10)).Decode(&p)
	return p, err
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
	id, ok := strings.CutPrefix(owner.TenantID, "app.")
	if !ok {
		return nil
	}
	p, err := s.localAppPolicy(ctx, appLookup{ID: id})
	if err != nil {
		return err
	}
	if !slices.Contains(p.Allowed, agent) {
		return api.ErrForbidden
	}
	return nil
}

func (s *service) authenticatedApp(r *http.Request) (appPrincipal, error) {
	var empty appPrincipal
	var q appLookup
	var user, actor, actorType string
	var expires int64
	var deadline time.Time
	h := r.Header
	if len(h.Values("X-Lamp-App-Key")) > 0 {
		raw := h.Get("X-Lamp-App-Key")
		user = h.Get("X-Lamp-User-ID")
		actor = h.Get("X-Lamp-Actor-ID")
		actorType = h.Get("X-Lamp-Actor-Type")
		if len(h.Values("X-Lamp-App-Key")) != 1 || len(h.Values("Authorization")) != 0 || len(h.Values("X-Lamp-User-ID")) != 1 || len(h.Values("X-Lamp-Actor-ID")) > 1 || len(h.Values("X-Lamp-Actor-Type")) > 1 || len(raw) < 32 || len(raw) > 1024 {
			return empty, api.ErrForbidden
		}
		if actor == "" {
			actor = user
		}
		sum := sha256.Sum256([]byte(raw))
		q.Digest = sum[:]
		q.SupportsManaged = true
	} else {
		if len(h.Values("Authorization")) != 1 || appHeaders(r) {
			return empty, api.ErrForbidden
		}
		raw, ok := strings.CutPrefix(h.Get("Authorization"), "Bearer ")
		if !ok || s.access == nil || s.access.userAuthority == nil {
			return empty, api.ErrForbidden
		}
		claims, err := s.access.userAuthority.VerifyAppService(raw)
		if err != nil {
			return empty, api.ErrForbidden
		}
		q.ID = claims.AppID
		user = claims.Subject
		actor = claims.ActorID
		actorType = claims.ActorType
		expires = claims.ExpiresAt
		deadline = claims.VerifiedDeadline()
	}
	if traffic.Reserved(user) || traffic.Reserved(actor) || traffic.Reserved(q.ID) || !api.ValidExternalID(user) || len(user) > 255 || !api.ValidExternalID(actor) || actorType != "" && (api.Participant{ActorID: actor, DisplayName: actor, ActorType: actorType}).Validate() != nil {
		return empty, api.ErrForbidden
	}
	p, err := s.lookupApp(r.Context(), q)
	// A pre-upgrade Runtime rejects the new protocol flag. Its legacy lookup
	// can only match operator keys. Never downgrade an authorization refusal.
	if q.SupportsManaged && errors.Is(err, api.ErrInvalid) && s.brain != nil && !s.roles.Harness {
		q.SupportsManaged = false
		p, err = s.lookupApp(r.Context(), q)
	}
	if err != nil {
		return empty, err
	}
	if traffic.Reserved(p.ID) || p.Managed && (!q.SupportsManaged || r.Pattern == "POST /v1/eval/harvest" || interopRoute(r)) {
		return empty, api.ErrForbidden
	}
	return appPrincipal{Policy: p, Owner: api.Scope{TenantID: "app." + p.ID, UserID: user}, Actor: actor, ActorType: actorType, ExpiresAt: expires, Deadline: deadline}, nil
}
func appHeaders(r *http.Request) bool {
	return len(r.Header.Values("X-Lamp-App-Key"))+len(r.Header.Values("X-Lamp-User-ID"))+len(r.Header.Values("X-Lamp-Actor-ID"))+len(r.Header.Values("X-Lamp-Actor-Type")) > 0
}

func (s *service) guardAppRoute(r *http.Request, p *appPrincipal) error {
	// Creator apps may converse and submit events for restricted analysis.
	// New routes default to denied even with a valid session or run path.
	if p.Policy.Managed {
		switch r.Pattern {
		case "POST " + agentAPIPrefix + "/triggers", "GET " + agentAPIPrefix + "/triggers",
			"GET " + agentAPIPrefix + "/triggers/{trigger_id}", "DELETE " + agentAPIPrefix + "/triggers/{trigger_id}",
			"POST " + agentAPIPrefix + "/triggers/{trigger_id}/events", eventStatusRoute,
			"POST " + agentAPIPrefix + "/runs/{run_id}/briefing-review":
			if p.ActorType != "" && p.ActorType != "HUMAN" {
				return api.ErrForbidden
			}
		case "POST " + agentAPIPrefix + "/agents/{agent_id}/messages",
			"POST " + agentAPIPrefix + "/sessions/{session_id}/messages",
			"GET " + agentAPIPrefix + "/sessions/{session_id}",
			"GET " + agentAPIPrefix + "/sessions/{session_id}/stream",
			"GET " + agentAPIPrefix + "/sessions/{session_id}/events",
			"GET " + agentAPIPrefix + "/sessions/{session_id}/runs",
			"GET " + agentAPIPrefix + "/runs/{run_id}",
			"POST " + agentAPIPrefix + "/runs/{run_id}/cancel",
			"POST " + agentAPIPrefix + "/runs/{run_id}/feedback",
			"POST " + agentAPIPrefix + "/runs/{run_id}/respond":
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

func appAuthProblem(w http.ResponseWriter, err error) {
	if errors.Is(err, api.ErrForbidden) || errors.Is(err, api.ErrInvalid) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		callProblem(w, 401, "invalid_application_credential")
		return
	}
	workbenchError(w, err)
}
func (s *service) exchangeApp(w http.ResponseWriter, r *http.Request) {
	if len(r.Header.Values("X-Lamp-App-Key")) != 1 || r.ContentLength != 0 {
		appAuthProblem(w, api.ErrForbidden)
		return
	}
	p, err := s.authenticatedApp(r)
	if err != nil {
		appAuthProblem(w, err)
		return
	}
	if p.Policy.Managed {
		fail(w, api.ErrForbidden)
		return
	}
	if !s.admit(w, r, p.Owner) {
		return
	}
	if s.access == nil || s.access.userAuthority == nil {
		callProblem(w, 503, "application_signer_unavailable")
		return
	}
	if p.ActorType == "" {
		p.ActorType = "HUMAN"
	}
	raw, err := s.access.userAuthority.MintAppService(p.Policy.ID, p.Owner.UserID, p.Actor, p.ActorType)
	if err != nil {
		fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, 200, map[string]any{"access_token": raw, "token_type": "Bearer", "expires_in": int64(identity.AppServiceTTL / time.Second)})
}
