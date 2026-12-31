package gateway

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/delivery"
	"github.com/lamp-agent/lampos/harness/registry"
)

func (s *service) authorizeOwnerFile(ctx context.Context, owner api.Scope, sid string) error {
	if !liveTicketOwner(owner) || strings.HasPrefix(owner.TenantID, "app.") {
		return api.ErrForbidden
	}
	if s.repo == nil || s.agents == nil {
		return errWorkbenchUnavailable
	}
	if err := s.guardOrgRole(ctx, owner, "viewer"); err != nil {
		return err
	}
	room, err := s.repo.Get(ctx, owner, sid)
	if err != nil {
		return err
	}
	if room.Owner != owner || room.ID != sid || room.AppID != "" || api.IsSystemAgentID(room.AgentID) {
		return api.ErrForbidden
	}
	// Resolve the recorded Agent and its active installation for this
	// session. A previously hydrated card conveys no current entitlement.
	_, err = registry.ResolveSession(ctx, s.agents, owner, room.AgentID, sid, 0)
	if errors.Is(err, registry.ErrNotFound) {
		return api.ErrUnauthorizedForAgent
	}
	return err
}

func (s *service) downloadArtifact(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	q := resourceQuery{artifactScope: requestArtifactScope(r, owner), ID: r.PathValue("ref"), Action: "download"}
	started, err := delivery.Stream(w, r, q.ID, authorizationDeadline(r.Context()), func(ctx context.Context, offset int64) (delivery.File, []byte, error) {
		q.Offset = offset
		part, err := s.agentResource(ctx, q)
		ref := part.Reference
		return delivery.File{ID: ref.ID, MIME: ref.MIME, SHA256: ref.SHA256, Size: ref.Size}, part.Bytes, err
	})
	if started || err == nil {
		return
	}
	if errors.Is(err, delivery.ErrBusy) {
		w.Header().Set("Retry-After", "1")
		callProblem(w, http.StatusTooManyRequests, "artifact_download_busy")
		return
	}
	workbenchError(w, err)
}
