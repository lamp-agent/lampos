package gateway

import (
	"errors"
	"io/fs"
	"net/http"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/resilience"
)

// Mounted exclusively on the isolated drill host after both credentials are
// verified. Session authorization precedes allocation of a scratch worker.
func (s *service) drillSandboxJob(w http.ResponseWriter, r *http.Request, o api.Scope) {
	c, ok := traffic.FromContext(r.Context())
	if !s.shadowOnly || !ok || c.Class != traffic.DrillShadow || c.TenantID != o.TenantID || c.UserID != o.UserID {
		denyDrill(w)
		return
	}
	room, err := s.repo.Get(r.Context(), o, r.PathValue("session_id"))
	if err != nil {
		fail(w, err)
		return
	}
	if room.Owner != o {
		denyDrill(w)
		return
	}
	var body struct {
		Operations []resilience.SandboxOperation `json:"operations"`
	}
	if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 32<<10), &body); err != nil {
		fail(w, api.ErrInvalid)
		return
	}
	out, err := resilience.RunSandbox(r.Context(), o, body.Operations)
	if errors.Is(err, fs.ErrNotExist) {
		callProblem(w, http.StatusNotFound, "file_not_found")
		return
	}
	if err != nil {
		fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, struct {
		Results []resilience.SandboxResult `json:"results"`
	}{out})
}
