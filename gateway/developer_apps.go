package gateway

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

const developerAppsPath = agentAPIPrefix + "/developer/apps"

// Keep this projection separate from the tenant app policy and secrets. Even
// creation and rotation return only the metadata a later list can reproduce.
type developerApp struct {
	ID            string    `json:"app_id"`
	Name          string    `json:"name"`
	AgentID       string    `json:"agent_id"`
	Status        string    `json:"status"`
	Revision      int64     `json:"revision"`
	CanaryEnabled bool      `json:"canary_enabled"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

type developerAppCreate struct {
	Name          string `json:"name"`
	AgentID       string `json:"agent_id"`
	KeyHash       string `json:"api_key_sha256"`
	CanaryEnabled bool   `json:"canary_enabled,omitempty"`
}

type developerAppRequest struct {
	Action   string
	Owner    api.Scope
	ID       string
	Revision int64
	Input    developerAppCreate
}

type developerAppReply struct {
	Apps  []developerApp `json:"apps"`
	Stale bool           `json:"stale,omitempty"`
}

func (s *service) mountDeveloperApps(mux *http.ServeMux) {
	if s.roles.Harness {
		mux.HandleFunc("POST "+brainPrefix+"DeveloperApps", func(w http.ResponseWriter, r *http.Request) {
			if s.runtimeAuthority == nil || !s.verifyBrainCaller(r, identity.Gateway) {
				callProblem(w, http.StatusUnauthorized, "invalid_service_identity")
				return
			}
			var q developerAppRequest
			if decodeCallJSON(http.MaxBytesReader(w, r.Body, 8<<10), &q) != nil {
				fail(w, api.ErrInvalid)
				return
			}
			out, err := s.developerAppControl(r.Context(), q)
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

func (s *service) developerApps(w http.ResponseWriter, r *http.Request, o api.Scope) {
	w.Header().Set("Cache-Control", "no-store")
	if _, app := appCaller(r.Context()); app || !liveTicketOwner(o) || strings.HasPrefix(o.TenantID, "app.") {
		fail(w, api.ErrForbidden)
		return
	}
	q := developerAppRequest{Action: "list", Owner: o, ID: r.PathValue("app_id")}
	body := http.MaxBytesReader(w, r.Body, 4<<10)
	if q.ID != "" {
		rev, err := publicationRevision(r.Header.Values("If-Match"))
		if err != nil {
			fail(w, api.ErrInvalid)
			return
		}
		if rev == 0 {
			callProblem(w, http.StatusPreconditionRequired, "app_revision_required")
			return
		}
		q.Revision = int64(rev)
		q.Action = "disable"
		if r.Method == http.MethodPost {
			q.Action = "rotate"
			var in struct {
				KeyHash string `json:"api_key_sha256"`
			}
			if decodeCallJSON(body, &in) != nil {
				fail(w, api.ErrInvalid)
				return
			}
			q.Input.KeyHash = in.KeyHash
		}
	} else if r.Method == http.MethodPost {
		q.Action = "create"
		if decodeCallJSON(body, &q.Input) != nil {
			fail(w, api.ErrInvalid)
			return
		}
		q.Input.Name = strings.TrimSpace(q.Input.Name)
	}
	out, err := s.developerAppControl(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	if out.Stale {
		callProblem(w, http.StatusPreconditionFailed, "app_revision_changed")
		return
	}
	switch q.Action {
	case "list":
		writeJSON(w, http.StatusOK, out)
	case "disable":
		w.WriteHeader(http.StatusNoContent)
	default:
		if len(out.Apps) != 1 {
			workbenchError(w, errWorkbenchUnavailable)
			return
		}
		app := out.Apps[0]
		w.Header().Set("ETag", strconv.Quote(strconv.FormatInt(app.Revision, 10)))
		status := http.StatusOK
		if q.Action == "create" {
			status = http.StatusCreated
		}
		writeJSON(w, status, app)
	}
}

func (s *service) developerAppControl(ctx context.Context, q developerAppRequest) (developerAppReply, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var out developerAppReply
	if q.Owner.Validate() != nil || !liveTicketOwner(q.Owner) || strings.HasPrefix(q.Owner.TenantID, "app.") || s.shadowOnly {
		return out, api.ErrForbidden
	}
	if s.brain != nil && !s.roles.Harness {
		body, err := s.brain.post(ctx, "DeveloperApps", q)
		if err != nil {
			return out, err
		}
		defer body.Close()
		err = json.NewDecoder(io.LimitReader(body, 16<<20)).Decode(&out)
		return out, err
	}
	if s.db == nil || !s.roles.Harness {
		return out, errWorkbenchUnavailable
	}
	if err := s.guardOrgRole(ctx, q.Owner, "member"); err != nil {
		return out, err
	}
	if q.Action != "list" {
		if err := defcon.CheckWrite(); err != nil {
			return out, err
		}
	}
	switch q.Action {
	case "list":
	case "create":
		if !validLoginID(q.Input.Name, 200) || !api.ValidAgentID(q.Input.AgentID) {
			return out, api.ErrInvalid
		}
	case "rotate", "disable":
		if !validAppID(q.ID) || q.Revision < 1 {
			return out, api.ErrInvalid
		}
	default:
		return out, api.ErrInvalid
	}
	var digest []byte
	if q.Action == "create" || q.Action == "rotate" {
		hash := q.Input.KeyHash
		var err error
		digest, err = hex.DecodeString(hash)
		if err != nil || len(digest) != 32 || strings.ToLower(hash) != hash || hash == strings.Repeat("0", 64) {
			return out, api.ErrInvalid
		}
	}
	return s.storeDeveloperApp(ctx, q, digest)
}
