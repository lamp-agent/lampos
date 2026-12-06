package gateway

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/pkg/boundary"
)

const maxPublishedArtifactBytes = 16 << 20

// Bind the largest possible concurrent raw buffers per runtime process.
var artifactPublications = make(chan struct{}, 8)

func publishedMIME(raw string) string {
	t, _, err := mime.ParseMediaType(raw)
	if err != nil {
		return ""
	}
	switch t {
	case "audio/x-wav":
		return "audio/wav"
	case "application/x-zip-compressed":
		return "application/zip"
	case "text/csv", "application/zip", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet":
		return t
	}
	if inlineArtifactMIME(t) {
		return t
	}
	return ""
}

func (s *service) publishArtifact(w http.ResponseWriter, r *http.Request, o api.Scope) {
	ctrl := http.NewResponseController(w)
	_ = ctrl.SetReadDeadline(time.Now().Add(time.Minute))
	defer ctrl.SetReadDeadline(time.Time{})
	scope := requestArtifactScope(r, o)
	if s.brain == nil || s.roles.Harness {
		s.acceptArtifact(w, r, scope)
		return
	}
	if !validPublishRequest(w, r, scope) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()
	// Stream the bounded request through the edge without a second large buffer.
	q, err := http.NewRequestWithContext(ctx, http.MethodPost, s.brain.origin+brainPrefix+"PublishArtifact", io.LimitReader(r.Body, maxPublishedArtifactBytes+1))
	if err != nil {
		workbenchError(w, err)
		return
	}
	q.ContentLength = r.ContentLength
	grant, err := s.brain.workloadToken()
	if err != nil {
		workbenchError(w, err)
		return
	}
	meta, _ := json.Marshal(scope)
	q.Header.Set("X-Lamp-Artifact-Scope", base64.RawURLEncoding.EncodeToString(meta))
	q.Header.Set("Content-Type", r.Header.Get("Content-Type"))
	q.Header.Set("Authorization", "Bearer "+grant)
	resp, err := s.brain.client.Do(q)
	if err != nil {
		callProblem(w, 502, "runtime_unavailable")
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		var p brainFailure
		if resp.StatusCode < 400 || resp.StatusCode >= 600 || json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&p) != nil || p.Code == "" {
			callProblem(w, 502, "runtime_unavailable")
			return
		}
		if resp.StatusCode == 429 {
			w.Header().Set("Retry-After", "1")
		}
		switch p.Code {
		case "artifact_too_large", "unsupported_artifact_type", "artifact_publication_busy", "artifact_type_mismatch", "workbench_unavailable":
			callProblem(w, resp.StatusCode, p.Code)
		default:
			fail(w, p)
		}
		return
	}
	var ref artifacts.Reference
	if json.NewDecoder(io.LimitReader(resp.Body, 8192)).Decode(&ref) != nil || ref.ID == "" {
		callProblem(w, 502, "runtime_unavailable")
		return
	}
	writeJSON(w, http.StatusCreated, ref)
}

func (s *service) rpcPublishArtifact(w http.ResponseWriter, r *http.Request) {
	ctrl := http.NewResponseController(w)
	_ = ctrl.SetReadDeadline(time.Now().Add(time.Minute))
	defer ctrl.SetReadDeadline(time.Time{})
	raw := r.Header.Get("X-Lamp-Artifact-Scope")
	if len(raw) > 8192 {
		fail(w, api.ErrInvalid)
		return
	}
	b, err := base64.RawURLEncoding.DecodeString(raw)
	var scope artifactScope
	if err != nil || json.Unmarshal(b, &scope) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	s.acceptArtifact(w, r, scope)
}

func validPublishRequest(w http.ResponseWriter, r *http.Request, p artifactScope) bool {
	switch {
	case p.Owner.Validate() != nil || !resourceKey.MatchString(p.Session):
		fail(w, api.ErrInvalid)
	case r.ContentLength > maxPublishedArtifactBytes:
		callProblem(w, 413, "artifact_too_large")
	case r.ContentLength == 0:
		fail(w, api.ErrInvalid)
	case len(r.Header.Values("Content-Type")) != 1 || publishedMIME(r.Header.Get("Content-Type")) == "" || strings.TrimSpace(r.Header.Get("Content-Encoding")) != "":
		callProblem(w, 415, "unsupported_artifact_type")
	default:
		return true
	}
	return false
}

func (s *service) acceptArtifact(w http.ResponseWriter, r *http.Request, p artifactScope) {
	if !validPublishRequest(w, r, p) {
		return
	}
	if s.repo == nil || s.artifacts == nil {
		workbenchError(w, errWorkbenchUnavailable)
		return
	}
	if _, err := s.repo.Get(r.Context(), p.Owner, p.Session); err != nil {
		workbenchError(w, err)
		return
	}
	if err := s.authorizeArtifact(r.Context(), p); err != nil {
		workbenchError(w, err)
		return
	}
	select {
	case artifactPublications <- struct{}{}:
		defer func() { <-artifactPublications }()
	default:
		w.Header().Set("Retry-After", "1")
		callProblem(w, 429, "artifact_publication_busy")
		return
	}
	media, err := boundary.InspectAndSanitize(r.Body, boundary.Policy{
		MaxBytes: maxPublishedArtifactBytes, MaxPixels: attachmentPixelLimit,
		AllowedMIME: []string{publishedMIME(r.Header.Get("Content-Type"))},
	})
	if err != nil {
		switch {
		case errors.Is(err, boundary.ErrTooLarge):
			callProblem(w, 413, "artifact_too_large")
		case errors.Is(err, boundary.ErrUnsupportedMedia):
			callProblem(w, 415, "artifact_type_mismatch")
		default:
			fail(w, api.ErrInvalid)
		}
		return
	}
	ref, err := s.artifacts.Put(r.Context(), p.Owner, p.Session, media.MIME(), media.Bytes())
	if err != nil {
		workbenchError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, ref)
}
