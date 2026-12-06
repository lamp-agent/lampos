package gateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/compliance"
)

type erasureQuery struct {
	Actor             api.Scope
	Action            string
	UserID            string
	AppID             string
	ObjectFingerprint string `json:"object_fingerprint,omitempty"`
}

func erasureEnabled() bool { return os.Getenv("LAMP_ERASURE_ENABLED") == "true" }

func erasureAdmin(actor api.Scope, appID string) bool {
	var admins []struct {
		Tenant string `json:"tenant_id"`
		User   string `json:"user_id"`
		App    string `json:"app_id"`
	}
	if actor.Validate() != nil || appID != "" && !validAppID(appID) || decodeCallJSON(bytes.NewBufferString(os.Getenv("LAMP_ERASURE_ADMINS")), &admins) != nil {
		return false
	}
	for _, a := range admins {
		if actor.TenantID == a.Tenant && actor.UserID == a.User && appID == a.App {
			return true
		}
	}
	return false
}

func (s *service) mountErasure(mux *http.ServeMux) {
	for _, method := range []string{"POST", "GET"} {
		mux.HandleFunc(method+" "+agentAPIPrefix+"/users/{user_id}/erase", s.authenticated(s.eraseUser))
		mux.HandleFunc(method+" "+agentAPIPrefix+"/apps/{app_id}/users/{user_id}/erase", s.authenticated(s.eraseUser))
	}
}

func (s *service) eraseUser(w http.ResponseWriter, r *http.Request, actor api.Scope) {
	if _, app := appCaller(r.Context()); app || !erasureEnabled() || !erasureAdmin(actor, r.PathValue("app_id")) {
		fail(w, api.ErrForbidden)
		return
	}
	if r.ContentLength != 0 || r.URL.RawQuery != "" {
		fail(w, api.ErrInvalid)
		return
	}
	q := erasureQuery{Actor: actor, Action: "lookup", AppID: r.PathValue("app_id"), UserID: r.PathValue("user_id")}
	code := http.StatusOK
	if r.Method == "POST" {
		q.Action = "request"
		code = http.StatusAccepted
	}
	out, err := s.erasure(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	writeJSON(w, code, out)
}

func (s *service) erasure(ctx context.Context, q erasureQuery) (compliance.Status, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if s.roles.Harness {
		return s.localErasure(ctx, q)
	}
	var out compliance.Status
	if s.brain == nil || s.brain.authority == nil {
		return out, errWorkbenchUnavailable
	}
	body, err := s.brain.post(ctx, "Erasure", q)
	if err != nil {
		return out, err
	}
	defer body.Close()
	err = decodeCallJSON(io.LimitReader(body, 16<<10), &out)
	return out, err
}

func (s *service) rpcErasure(w http.ResponseWriter, r *http.Request) {
	// This method is only mounted behind gateway workload verification. A
	// development bearer must never be accepted as administrative authority.
	if s.runtimeAuthority == nil {
		fail(w, api.ErrForbidden)
		return
	}
	var q erasureQuery
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 4096), &q) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	out, err := s.localErasure(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (s *service) localErasure(ctx context.Context, q erasureQuery) (compliance.Status, error) {
	var out compliance.Status
	if !erasureEnabled() || s.db == nil || s.config.Storage.Driver != "postgres" {
		return out, errWorkbenchUnavailable
	}
	if err := compliance.CheckAccess(ctx, s.db, q.Actor); err != nil {
		return out, err
	}
	if q.Action == "check" {
		return out, nil
	}
	if q.Action == "check_upload" {
		local, err := s.uploadFingerprint()
		if err != nil || local != q.ObjectFingerprint {
			return out, errWorkbenchUnavailable
		}
		return out, nil
	}
	if !erasureAdmin(q.Actor, q.AppID) || q.AppID == "" && q.Actor.UserID == q.UserID {
		return out, api.ErrForbidden
	}
	if !api.ValidExternalID(q.UserID) {
		return out, api.ErrInvalid
	}
	owner := api.Scope{TenantID: q.Actor.TenantID, UserID: q.UserID}
	if q.AppID != "" {
		owner.TenantID = "app." + q.AppID
	}
	switch q.Action {
	case "request":
		return compliance.Request(ctx, s.db, owner)
	case "lookup":
		status, err := compliance.Lookup(ctx, s.db, owner)
		if errors.Is(err, compliance.ErrNotRequested) {
			err = store.ErrNotFound
		}
		return status, err
	default:
		return out, api.ErrInvalid
	}
}

func (s *service) allowActiveOwner(w http.ResponseWriter, r *http.Request, owner api.Scope) bool {
	return s.allowOwnerOperation(w, r, erasureQuery{Actor: owner, Action: "check"})
}

func (s *service) uploadFingerprint() (string, error) {
	if s.objects == nil {
		return "", errWorkbenchUnavailable
	}
	cfg := s.config.Objects
	return compliance.ObjectFingerprint(s3.Config{Endpoint: cfg.Endpoint, Region: cfg.Region, Bucket: s.objects.Bucket()})
}

func (s *service) allowMediaUpload(w http.ResponseWriter, r *http.Request, owner api.Scope) bool {
	if !erasureEnabled() {
		return true
	}
	fingerprint, err := s.uploadFingerprint()
	if err != nil {
		callProblem(w, 503, "object_storage_unavailable")
		return false
	}
	return s.allowOwnerOperation(w, r, erasureQuery{Actor: owner, Action: "check_upload", ObjectFingerprint: fingerprint})
}

func (s *service) allowOwnerOperation(w http.ResponseWriter, r *http.Request, q erasureQuery) bool {
	if erasureEnabled() {
		if _, err := s.erasure(r.Context(), q); err != nil {
			if errors.Is(err, api.ErrForbidden) {
				fail(w, err)
			} else {
				callProblem(w, 503, "owner_check_unavailable")
			}
			return false
		}
	}
	return true
}
