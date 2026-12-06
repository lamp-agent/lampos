package gateway

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	resiliencehost "github.com/lamp-agent/lampos/pkg/resilience/host"
)

func (c Config) validateDefcon(roles Roles, getenv func(string) string) error {
	if _, err := resiliencehost.Settings(c.Resilience.Defcon, getenv); err != nil {
		return err
	}
	if c.Resilience.Defcon.Enabled && getenv("LAMP_DEFCON_VALKEY_URL") == "" && (c.Storage.Driver != "memory" || !roles.Gateway || !roles.Harness || !roles.Realtime) {
		return errors.New("replicated DEFCON requires LAMP_DEFCON_VALKEY_URL")
	}
	for _, op := range c.Resilience.Operators {
		if op.TenantID == "" || op.UserID == "" || strings.HasPrefix(op.TenantID, "app.") || traffic.Reserved(op.TenantID) || traffic.Reserved(op.UserID) {
			return errors.New("invalid resilience operator scope")
		}
	}
	return nil
}
func (s *service) mountDefcon(mux *http.ServeMux) {
	for _, method := range []string{"GET", "PUT"} {
		mux.HandleFunc(method+" "+agentAPIPrefix+"/admin/resilience/defcon", func(w http.ResponseWriter, r *http.Request) {
			if appHeaders(r) {
				fail(w, api.ErrForbidden)
				return
			}
			// The emergency control stays reachable when tenant admission or
			// business storage is impaired. Authority comes from the local
			// credential verifier and the explicit deployment operator grant.
			owner, _, ok := s.access.authenticateDeadline(r)
			if !ok {
				w.Header().Set("WWW-Authenticate", "Bearer")
				callProblem(w, http.StatusUnauthorized, "authentication_required")
				return
			}
			s.defconControl(w, r, owner)
		})
	}
}
func (s *service) defconControl(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	allowed := false
	for _, op := range s.config.Resilience.Operators {
		if op.TenantID == owner.TenantID && op.UserID == owner.UserID {
			allowed = true
			break
		}
	}
	if !allowed || strings.HasPrefix(owner.TenantID, "app.") || traffic.Reserved(owner.TenantID) || traffic.Reserved(owner.UserID) {
		fail(w, api.ErrForbidden)
		return
	}
	c := defcon.Process()
	if c == nil {
		fail(w, api.ErrUnavailable)
		return
	}
	if r.Method == http.MethodPut {
		var req struct {
			Mode  string `json:"mode"`
			Level *int   `json:"level"`
		}
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024))
		d.DisallowUnknownFields()
		if d.Decode(&req) != nil || d.Decode(new(any)) != io.EOF {
			fail(w, fault.InvalidField("mode", 400, nil))
			return
		}
		var err error
		switch {
		case req.Mode == "auto" && req.Level == nil:
			err = c.ResumeAuto(r.Context())
		case req.Mode == "manual" && req.Level != nil && *req.Level >= 0 && *req.Level <= 3:
			err = c.Override(r.Context(), defcon.Level(*req.Level))
		default:
			fail(w, fault.InvalidField("level", 422, nil))
			return
		}
		if err != nil {
			fail(w, api.ErrUnavailable)
			return
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, c.Snapshot())
}
