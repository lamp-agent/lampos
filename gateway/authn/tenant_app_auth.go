package authn

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type AppPolicy struct {
	ID      string   `json:"app_id"`
	Allowed []string `json:"allowed_agent_ids"`
	Daily   int64    `json:"daily_token_quota"`
	Managed bool     `json:"developer_managed,omitempty"`
}

type AppLookup struct {
	ID              string `json:"id,omitempty"`
	Digest          []byte `json:"digest,omitempty"`
	SupportsManaged bool   `json:"supports_developer_apps,omitempty"`
}

func ValidAppID(id string) bool {
	if len(id) == 0 || len(id) > 64 || id[0] < 'a' || id[0] > 'z' {
		return false
	}
	return strings.IndexFunc(id, func(r rune) bool { return !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-') }) < 0
}

type AppPrincipal struct {
	Policy    AppPolicy
	Owner     api.Scope
	Actor     string
	ActorType string
	AgentID   string
	ExpiresAt int64
	Deadline  time.Time
}

// Applications authenticates API keys and signed participant tokens.
// Lookup must resolve current policy, including after a stream reconnect.
type Applications struct {
	HTTP
	Authority    *identity.Authority
	Lookup       func(context.Context, AppLookup) (AppPolicy, error)
	Remote       bool
	InteropRoute func(*http.Request) bool
}

func AuthorizeAgent(ctx context.Context, owner api.Scope, agent string, lookup func(context.Context, AppLookup) (AppPolicy, error)) error {
	id, ok := strings.CutPrefix(owner.TenantID, "app.")
	if !ok {
		return nil
	}
	p, err := lookup(ctx, AppLookup{ID: id})
	if err != nil {
		return err
	}
	if !slices.Contains(p.Allowed, agent) {
		return api.ErrForbidden
	}
	return nil
}

func (s Applications) Authenticate(r *http.Request) (AppPrincipal, error) {
	var empty AppPrincipal
	var q AppLookup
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
		if len(h.Values("Authorization")) != 1 || AppHeaders(r) {
			return empty, api.ErrForbidden
		}
		raw, ok := strings.CutPrefix(h.Get("Authorization"), "Bearer ")
		if !ok || s.Authority == nil {
			return empty, api.ErrForbidden
		}
		claims, err := s.Authority.VerifyAppService(raw)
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
	p, err := s.Lookup(r.Context(), q)
	// A pre-upgrade Runtime rejects the new protocol flag. Its legacy lookup
	// can only match operator keys. Never downgrade an authorization refusal.
	if q.SupportsManaged && errors.Is(err, api.ErrInvalid) && s.Remote {
		q.SupportsManaged = false
		p, err = s.Lookup(r.Context(), q)
	}
	if err != nil {
		return empty, err
	}
	if traffic.Reserved(p.ID) || p.Managed && (!q.SupportsManaged || r.Pattern == "POST /v1/eval/harvest" || s.InteropRoute(r)) {
		return empty, api.ErrForbidden
	}
	return AppPrincipal{Policy: p, Owner: api.Scope{TenantID: "app." + p.ID, UserID: user}, Actor: actor, ActorType: actorType, ExpiresAt: expires, Deadline: deadline}, nil
}

func AppHeaders(r *http.Request) bool {
	return len(r.Header.Values("X-Lamp-App-Key"))+len(r.Header.Values("X-Lamp-User-ID"))+len(r.Header.Values("X-Lamp-Actor-ID"))+len(r.Header.Values("X-Lamp-Actor-Type")) > 0
}

func (s Applications) ProblemResponse(w http.ResponseWriter, err error) {
	if errors.Is(err, api.ErrForbidden) || errors.Is(err, api.ErrInvalid) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		s.Problem(w, 401, "invalid_application_credential")
		return
	}
	s.WorkbenchError(w, err)
}

func (s Applications) Exchange(w http.ResponseWriter, r *http.Request) {
	if len(r.Header.Values("X-Lamp-App-Key")) != 1 || r.ContentLength != 0 {
		s.ProblemResponse(w, api.ErrForbidden)
		return
	}
	p, err := s.Authenticate(r)
	if err != nil {
		s.ProblemResponse(w, err)
		return
	}
	if p.Policy.Managed {
		s.Fail(w, api.ErrForbidden)
		return
	}
	if !s.Admit(w, r, p.Owner) {
		return
	}
	if s.Authority == nil {
		s.Problem(w, 503, "application_signer_unavailable")
		return
	}
	if p.ActorType == "" {
		p.ActorType = "HUMAN"
	}
	raw, err := s.Authority.MintAppService(p.Policy.ID, p.Owner.UserID, p.Actor, p.ActorType)
	if err != nil {
		s.Fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	s.WriteJSON(w, 200, map[string]any{"access_token": raw, "token_type": "Bearer", "expires_in": int64(identity.AppServiceTTL / time.Second)})
}
