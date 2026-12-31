package gateway

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/providers"
)

func (s *service) uploadAttachmentHTTP(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	if s.objects == nil && (s.media.directory == "" || erasureEnabled()) {
		callProblem(w, http.StatusServiceUnavailable, "media_unavailable")
		return
	}
	ctrl := http.NewResponseController(w)
	_ = ctrl.SetReadDeadline(time.Now().Add(45 * time.Second))
	defer ctrl.SetReadDeadline(time.Time{})
	r.Body = http.MaxBytesReader(w, r.Body, mediaLimit+(32<<10))
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		fail(w, api.ErrInvalid)
		return
	}
	var image boundary.VerifiedMedia
	switch {
	case strings.HasPrefix(mediaType, "multipart/"):
		image, err = readImageUpload(r)
	case mediaType == "image/png", mediaType == "image/jpeg", mediaType == "image/webp":
		image, err = inspectAttachment(r.Body)
		if err == nil && image.MIME() != mediaType {
			err = api.ErrInvalid
		}
	default:
		err = api.ErrInvalid
	}
	if err != nil {
		fail(w, api.ErrInvalid)
		return
	}
	if !s.allowMediaUpload(w, r, owner) {
		return
	}
	attachment, id, err := s.saveMedia(r.Context(), owner, image)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"attachment_id": id, "media_type": attachment.MIME})
}

func (s *service) resolveExternalAttachment(ctx context.Context, owner api.Scope, sessionID, id string) (api.Attachment, error) {
	_, att, err := s.readMedia(ctx, owner, id)
	notMedia := errors.Is(err, fs.ErrNotExist) || (errors.Is(err, api.ErrInvalid) && !validMediaID.MatchString(id))
	if !notMedia || sessionID == "" || s.artifacts == nil {
		return att, err
	}
	opener, ok := s.artifacts.(interface {
		OpenReference(context.Context, api.Scope, string, string, int64) (artifacts.Reference, io.ReadCloser, error)
	})
	if !ok {
		return api.Attachment{}, err
	}
	_, body, openErr := opener.OpenReference(ctx, owner, sessionID, id, mediaLimit)
	if openErr != nil {
		if errors.Is(openErr, artifacts.ErrNotFound) {
			return api.Attachment{}, err
		}
		return api.Attachment{}, openErr
	}
	defer body.Close()
	verified, err := inspectAttachment(body)
	if err != nil {
		return api.Attachment{}, err
	}
	saved, _, err := s.saveMedia(ctx, owner, verified)
	return saved, err
}

func (s *service) readSessionPlanHTTP(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	sid := r.PathValue("session_id")
	params := r.URL.Query()
	if len(params["run_id"]) > 1 {
		fail(w, api.ErrInvalid)
		return
	}
	for k := range params {
		if k != "run_id" {
			fail(w, api.ErrInvalid)
			return
		}
	}
	rid := params.Get("run_id")
	res, err := s.workbench(r.Context(), workbenchRequest{Action: "interactive.plan", Owner: owner, ID: sid, RunID: rid})
	if err != nil {
		workbenchError(w, err)
		return
	}
	if res.Plan != nil && rid == "" {
		rid = res.Plan.RunID
	}
	writeJSON(w, http.StatusOK, map[string]any{"session_id": sid, "run_id": rid, "plan": res.Plan})
}

func (s *service) createSessionCall(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	var req struct {
		Mode        providers.CallMode `json:"mode"`
		Transport   string             `json:"transport"`
		Sync        *bool              `json:"sync_call_context"`
		BinaryAudio bool               `json:"binary_audio"`
	}
	if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 4096), &req); err != nil || (req.Mode != providers.Voice && req.Mode != providers.Video) {
		callProblem(w, http.StatusBadRequest, "invalid_call_mode")
		return
	}
	if req.Transport == "" {
		req.Transport = "websocket"
	}
	if req.Transport != "websocket" && req.Transport != "livekit" && req.Transport != "auto" {
		callProblem(w, http.StatusBadRequest, "invalid_call_transport")
		return
	}
	auto := req.Transport == "auto"
	if auto {
		req.Transport = "websocket"
		if s.hasLiveKit() {
			req.Transport = "livekit"
		}
	}
	if req.Transport == "livekit" && !s.hasLiveKit() {
		callProblem(w, http.StatusServiceUnavailable, "livekit_unavailable")
		return
	}
	sid := r.PathValue("session_id")
	res, err := s.workbench(r.Context(), workbenchRequest{Action: "interactive.session", Owner: owner, ID: sid})
	if err != nil {
		workbenchError(w, err)
		return
	}
	if res.Session == nil {
		fail(w, store.ErrNotFound)
		return
	}
	if res.Session.Status != "ACTIVE" {
		callProblem(w, http.StatusConflict, "session_unavailable")
		return
	}
	target := harness.Session{
		ID: res.Session.ID, DotID: res.Session.DotID, AgentID: res.Session.AgentID,
		AgentVersion: res.Session.AgentVersion, Owner: owner, Kind: res.Session.Kind, AppID: res.Session.AppID,
	}
	syncCall := s.config.SyncCallContext
	if req.Sync != nil {
		syncCall = *req.Sync
	}
	grant, status, code := s.prepareCall(r.Context(), target, req.Mode, req.Transport, true, syncCall, req.BinaryAudio)
	if auto && code == "livekit_unavailable" {
		grant, status, code = s.prepareCall(r.Context(), target, req.Mode, "websocket", true, syncCall, req.BinaryAudio)
	}
	if code != "" {
		callProblem(w, status, code)
		return
	}
	writeJSON(w, http.StatusCreated, grant)
}

func (s *service) endSessionCall(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	if !validCallID(r.PathValue("call_id")) {
		fail(w, store.ErrNotFound)
		return
	}
	res, err := s.workbench(r.Context(), workbenchRequest{Action: "interactive.session", Owner: owner, ID: r.PathValue("session_id")})
	if err != nil {
		workbenchError(w, err)
		return
	}
	if res.Session == nil {
		fail(w, store.ErrNotFound)
		return
	}
	s.endCall(w, r, owner)
}

func scopeAppMemoryRequest(q *memoryStudioRequest, p appPrincipal) error {
	if q.Action == "correct_item" || q.Action == "list_uses" || q.Action == "delete_item" && q.History || q.SourceTitle != "" {
		return api.ErrForbidden
	}
	allowed := func(agent string) bool { return slices.Contains(p.Policy.Allowed, agent) }
	single := len(p.Policy.Allowed) == 1
	switch q.Action {
	case "read_core", "write_core":
		if q.Core.AgentID == "" && single {
			q.Core.AgentID = p.Policy.Allowed[0]
		}
		if q.Core.AgentID != "" && !allowed(q.Core.AgentID) {
			return api.ErrForbidden
		}
	case "create_item":
		if q.Item.AgentID == "" && single {
			if q.Item.Scope == harness.UserGlobal && p.Policy.Managed {
				return api.ErrForbidden
			}
			q.Item.AgentID = p.Policy.Allowed[0]
		}
		if q.Item.AgentID != "" && !allowed(q.Item.AgentID) {
			return api.ErrForbidden
		}
	case "list_items":
		if q.AgentID != "" && !allowed(q.AgentID) {
			return api.ErrForbidden
		}
		if q.AgentID == "" && p.Policy.Managed && single {
			q.AgentID = p.Policy.Allowed[0]
		}
	}
	return nil
}
