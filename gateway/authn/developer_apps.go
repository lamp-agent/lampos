package authn

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

// A pre-upgrade runtime only knows SHA256(raw header). Its lookup must not
// authenticate a restricted key as an unrestricted operator credential.
func DeveloperAppVerifier(digest []byte) []byte {
	hash := sha256.Sum256(append([]byte("\x00lamp/developer-app/v1\x00"), digest...))
	return hash[:]
}

// Keep this projection separate from the tenant app policy and secrets. Even
// creation and rotation return only the metadata a later list can reproduce.
type DeveloperApp struct {
	ID            string    `json:"app_id"`
	Name          string    `json:"name"`
	AgentID       string    `json:"agent_id"`
	Status        string    `json:"status"`
	Revision      int64     `json:"revision"`
	CanaryEnabled bool      `json:"canary_enabled"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

type DeveloperAppCreate struct {
	Name          string `json:"name"`
	AgentID       string `json:"agent_id"`
	KeyHash       string `json:"api_key_sha256"`
	CanaryEnabled bool   `json:"canary_enabled,omitempty"`
}

type DeveloperAppRequest struct {
	Action   string
	Owner    api.Scope
	ID       string
	Revision int64
	Input    DeveloperAppCreate
}

type DeveloperAppReply struct {
	Apps  []DeveloperApp `json:"apps"`
	Stale bool           `json:"stale,omitempty"`
}

type DeveloperApps struct {
	HTTP
	DB          *sql.DB
	ShadowOnly  bool
	Remote      func(context.Context, DeveloperAppRequest) (DeveloperAppReply, error)
	Guard       func(context.Context, api.Scope, string) error
	Revision    func([]string) (int, error)
	NewID       func() string
	Unavailable error
}

func (s DeveloperApps) Serve(w http.ResponseWriter, r *http.Request, o api.Scope, app bool) {
	w.Header().Set("Cache-Control", "no-store")
	if app || !LiveTicketOwner(o) || strings.HasPrefix(o.TenantID, "app.") {
		s.Fail(w, api.ErrForbidden)
		return
	}
	q := DeveloperAppRequest{Action: "list", Owner: o, ID: r.PathValue("app_id")}
	body := http.MaxBytesReader(w, r.Body, 4<<10)
	if q.ID != "" {
		rev, err := s.Revision(r.Header.Values("If-Match"))
		if err != nil {
			s.Fail(w, api.ErrInvalid)
			return
		}
		if rev == 0 {
			s.Problem(w, http.StatusPreconditionRequired, "app_revision_required")
			return
		}
		q.Revision = int64(rev)
		q.Action = "disable"
		if r.Method == http.MethodPost {
			q.Action = "rotate"
			var in struct {
				KeyHash string `json:"api_key_sha256"`
			}
			if s.Decode(body, &in) != nil {
				s.Fail(w, api.ErrInvalid)
				return
			}
			q.Input.KeyHash = in.KeyHash
		}
	} else if r.Method == http.MethodPost {
		q.Action = "create"
		if s.Decode(body, &q.Input) != nil {
			s.Fail(w, api.ErrInvalid)
			return
		}
		q.Input.Name = strings.TrimSpace(q.Input.Name)
	}
	out, err := s.Control(r.Context(), q)
	if err != nil {
		s.WorkbenchError(w, err)
		return
	}
	if out.Stale {
		s.Problem(w, http.StatusPreconditionFailed, "app_revision_changed")
		return
	}
	switch q.Action {
	case "list":
		s.WriteJSON(w, http.StatusOK, out)
	case "disable":
		w.WriteHeader(http.StatusNoContent)
	default:
		if len(out.Apps) != 1 {
			s.WorkbenchError(w, s.Unavailable)
			return
		}
		app := out.Apps[0]
		w.Header().Set("ETag", strconv.Quote(strconv.FormatInt(app.Revision, 10)))
		status := http.StatusOK
		if q.Action == "create" {
			status = http.StatusCreated
		}
		s.WriteJSON(w, status, app)
	}
}

func (s DeveloperApps) Control(ctx context.Context, q DeveloperAppRequest) (DeveloperAppReply, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var out DeveloperAppReply
	if q.Owner.Validate() != nil || !LiveTicketOwner(q.Owner) || strings.HasPrefix(q.Owner.TenantID, "app.") || s.ShadowOnly {
		return out, api.ErrForbidden
	}
	if s.Remote != nil {
		return s.Remote(ctx, q)
	}
	if s.DB == nil {
		return out, s.Unavailable
	}
	if err := s.Guard(ctx, q.Owner, "member"); err != nil {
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
		if !ValidLoginID(q.Input.Name, 200) || !api.ValidAgentID(q.Input.AgentID) {
			return out, api.ErrInvalid
		}
	case "rotate", "disable":
		if !ValidAppID(q.ID) || q.Revision < 1 {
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
