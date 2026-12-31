package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store"
)

const artifactLinkTTL = 2 * time.Minute

var resourceKey = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,254}$`)

type artifactScope struct {
	Owner              api.Scope
	Session            string
	ActorID, ActorType string
}

func requestArtifactScope(r *http.Request, owner api.Scope) artifactScope {
	scope := artifactScope{Owner: owner, Session: r.PathValue("session_id")}
	if actor, ok := appCaller(r.Context()); ok {
		scope.ActorID, scope.ActorType = actor.Actor, actor.ActorType
		if scope.ActorType == "" {
			scope.ActorType = "HUMAN"
		}
	}
	return scope
}

type resourceQuery struct {
	artifactScope
	Action, ID, Run string
	Offset, Length  int64
}
type resourceReply struct {
	Reference artifacts.Reference `json:"reference,omitzero"`
	Bytes     []byte              `json:"bytes,omitempty"`
	Result    json.RawMessage     `json:"result,omitempty"`
	URL       string              `json:"url,omitempty"`
	Expires   time.Time           `json:"expires_at,omitzero"`
}
type artifactLink struct {
	URL     string    `json:"url"`
	Expires time.Time `json:"expires_at"`
}
type artifactPermit struct {
	artifactScope
	ID  string
	Exp int64
}

func (a *access) signArtifact(p artifactPermit) (string, error) {
	if !liveTicketOwner(p.Owner) {
		return "", api.ErrForbidden
	}
	if a == nil || len(a.signingKey) < 32 {
		return "", errWorkbenchUnavailable
	}
	b, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	body := base64.RawURLEncoding.EncodeToString(b)
	mac := hmac.New(sha256.New, a.signingKey)
	_, _ = io.WriteString(mac, "lamp.artifact.v2."+body)
	return body + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}
func (a *access) verifyArtifact(raw, sid, id string, now time.Time) (artifactPermit, error) {
	if a == nil || len(a.signingKey) < 32 || len(raw) > 8192 {
		return artifactPermit{}, api.ErrForbidden
	}
	body, sig, ok := strings.Cut(raw, ".")
	if !ok {
		return artifactPermit{}, api.ErrForbidden
	}
	mac := hmac.New(sha256.New, a.signingKey)
	_, _ = io.WriteString(mac, "lamp.artifact.v2."+body)
	want, err := base64.RawURLEncoding.DecodeString(sig)
	if err != nil || !hmac.Equal(mac.Sum(nil), want) {
		return artifactPermit{}, api.ErrForbidden
	}
	b, err := base64.RawURLEncoding.DecodeString(body)
	var p artifactPermit
	if err != nil || json.Unmarshal(b, &p) != nil || !liveTicketOwner(p.Owner) || p.Session != sid || p.ID != id || p.Exp <= now.Unix() {
		return artifactPermit{}, api.ErrForbidden
	}
	return p, nil
}

func (s *service) mountAgentResources(m *http.ServeMux) {
	const base = "/v1/agent-api/sessions/{session_id}/"
	m.HandleFunc("POST "+base+"artifacts", s.authenticated(s.publishArtifact))
	for action, path := range map[string]string{"metadata": "artifacts/{ref}", "access": "artifacts/{ref}/access", "result": "tool-results/{ref}"} {
		m.HandleFunc("GET "+base+path, s.authenticated(func(w http.ResponseWriter, r *http.Request, o api.Scope) {
			q := resourceQuery{artifactScope: requestArtifactScope(r, o), ID: r.PathValue("ref"), Action: action, Run: r.URL.Query().Get("run_id")}
			out, err := s.agentResource(r.Context(), q)
			if err != nil {
				workbenchError(w, err)
				return
			}
			switch action {
			case "metadata":
				writeJSON(w, 200, out.Reference)
			case "result":
				writeJSON(w, 200, out.Result)
			case "access":
				if out.URL == "" {
					expires := time.Now().UTC().Add(artifactLinkTTL).Truncate(time.Second)
					if actor, ok := appCaller(r.Context()); ok && actor.ExpiresAt > 0 && actor.ExpiresAt < expires.Unix() {
						expires = time.Unix(actor.ExpiresAt, 0).UTC()
					}
					ticket, e := s.access.signArtifact(artifactPermit{artifactScope: q.artifactScope, ID: q.ID, Exp: expires.Unix()})
					if e != nil {
						workbenchError(w, e)
						return
					}
					out.URL = "/v1/agent-api/sessions/" + url.PathEscape(q.Session) + "/artifacts/" + url.PathEscape(q.ID) + "/content?ticket=" + url.QueryEscape(ticket)
					out.Expires = expires
				}
				writeJSON(w, 200, artifactLink{out.URL, out.Expires})
			}
		}))
	}
	m.HandleFunc("GET "+base+"artifacts/{ref}/content", s.serveArtifact)
	m.HandleFunc("GET "+base+"artifacts/{ref}/download", s.authenticated(s.downloadArtifact))
}
func (s *service) agentResource(ctx context.Context, q resourceQuery) (resourceReply, error) {
	if q.Owner.Validate() != nil || !resourceKey.MatchString(q.Session) || !resourceKey.MatchString(q.ID) || q.Action == "result" && !resourceKey.MatchString(q.Run) {
		return resourceReply{}, api.ErrInvalid
	}
	if s.brain == nil || s.roles.Harness {
		return s.localAgentResource(ctx, q)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	resp, err := s.brain.post(ctx, "AgentResource", q)
	if err != nil {
		return resourceReply{}, err
	}
	defer resp.Close()
	var out resourceReply
	err = json.NewDecoder(io.LimitReader(resp, 2<<20)).Decode(&out)
	return out, err
}
func (s *service) rpcAgentResource(w http.ResponseWriter, r *http.Request) {
	var q resourceQuery
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 8192), &q) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	out, err := s.agentResource(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

// A business room shares its owner across actors. Recheck its current grant
// and membership on the runtime, including range requests made using a ticket.
func (s *service) authorizeArtifact(ctx context.Context, scope artifactScope) error {
	app, business := strings.CutPrefix(scope.Owner.TenantID, "app.")
	if !business {
		if scope.ActorID != "" || scope.ActorType != "" {
			return api.ErrForbidden
		}
		return nil
	}
	p := api.Participant{ActorID: scope.ActorID, ActorType: scope.ActorType, DisplayName: scope.ActorID}
	if p.Validate() != nil {
		return api.ErrForbidden
	}
	if s.repo == nil {
		return errWorkbenchUnavailable
	}
	room, err := s.repo.Get(ctx, scope.Owner, scope.Session)
	if err != nil {
		return err
	}
	if room.Owner != scope.Owner || room.AppID != app {
		return store.ErrNotFound
	}
	if err = s.authorizeAppAgent(ctx, scope.Owner, room.AgentID); err != nil {
		return err
	}
	return store.AuthorizeSessionParticipant(api.WithInitiatingParticipant(ctx, p), s.repo, room)
}

func (s *service) localAgentResource(ctx context.Context, q resourceQuery) (resourceReply, error) {
	var out resourceReply
	if err := s.authorizeArtifact(ctx, q.artifactScope); err != nil {
		return out, err
	}
	if q.Action == "download" {
		if err := s.authorizeOwnerFile(ctx, q.Owner, q.Session); err != nil {
			return out, err
		}
		src, ok := s.artifacts.(interface {
			DownloadPart(context.Context, api.Scope, string, string, int64) (artifacts.Reference, []byte, error)
		})
		if !ok {
			return out, errWorkbenchUnavailable
		}
		var err error
		out.Reference, out.Bytes, err = src.DownloadPart(ctx, q.Owner, q.Session, q.ID, q.Offset)
		// A slow final object read may have outlived its initial grant.
		if err == nil && q.Offset+int64(len(out.Bytes)) == out.Reference.Size {
			if err = s.authorizeOwnerFile(ctx, q.Owner, q.Session); err != nil {
				return resourceReply{}, err
			}
		}
		return out, resourceErr(err)
	}
	if q.Action == "result" {
		store, ok := s.runs.(interface {
			ToolCardResult(context.Context, api.Scope, string, string, string) (json.RawMessage, error)
		})
		if !ok {
			return out, errWorkbenchUnavailable
		}
		data, err := store.ToolCardResult(ctx, q.Owner, q.Session, q.Run, q.ID)
		if err != nil {
			return out, err
		}
		var result struct {
			ID     string          `json:"call_id"`
			Name   string          `json:"tool_name"`
			Result json.RawMessage `json:"result"`
		}
		if json.Unmarshal(data, &result) != nil || result.ID != q.ID || result.Name == "" || len(result.Result) == 0 {
			return out, api.ErrInvalid
		}
		result.Result, err = s.expandToolResult(ctx, q, result.Result)
		if err != nil {
			return out, err
		}
		out.Result, err = json.Marshal(result)
		return out, err
	}
	src, ok := s.artifacts.(interface {
		Inspect(context.Context, api.Scope, string, string) (artifacts.Record, error)
		BytesRange(context.Context, api.Scope, string, string, int64, int64) ([]byte, error)
	})
	if !ok {
		return out, errWorkbenchUnavailable
	}
	if q.Action == "range" {
		b, err := src.BytesRange(ctx, q.Owner, q.Session, q.ID, q.Offset, q.Length)
		out.Bytes = b
		return out, resourceErr(err)
	}
	if q.Action != "access" && q.Action != "metadata" {
		return out, api.ErrInvalid
	}
	record, err := src.Inspect(ctx, q.Owner, q.Session, q.ID)
	if err != nil {
		return out, resourceErr(err)
	}
	out.Reference = record.Reference
	if q.Action == "access" && s.objects != nil && inlineArtifactMIME(record.MIME) && !strings.HasPrefix(q.Owner.TenantID, "app.") {
		out.Expires = time.Now().UTC().Add(artifactLinkTTL).Truncate(time.Second)
		out.URL, err = s.objects.PresignGet(ctx, record.ObjectKey, artifactLinkTTL)
	}
	return out, err
}

// The harness offloads larger JSON tool results before recording the model
// transcript. Resolve only immutable records bound to this caller and session.
func (s *service) expandToolResult(ctx context.Context, q resourceQuery, raw json.RawMessage) (json.RawMessage, error) {
	var envelope struct {
		Status string `json:"status"`
		URI    string `json:"artifact_uri"`
	}
	if json.Unmarshal(raw, &envelope) != nil || envelope.Status != "ARTIFACT" || envelope.URI == "" {
		return raw, nil
	}
	id, ok := strings.CutPrefix(envelope.URI, "artifact://")
	if !ok {
		return raw, nil
	}
	ref, err := s.localAgentResource(ctx, resourceQuery{artifactScope: q.artifactScope, Action: "metadata", ID: id})
	if err != nil {
		return nil, err
	}
	const viewBudget = 224 << 10
	if ref.Reference.MIME != "application/json" || ref.Reference.Size <= 0 || ref.Reference.Size > viewBudget {
		return json.Marshal(map[string]any{"status": "ARTIFACT", "artifact_id": id, "size_bytes": ref.Reference.Size, "mime_type": ref.Reference.MIME, "preview_truncated": true})
	}
	content, err := s.localAgentResource(ctx, resourceQuery{artifactScope: q.artifactScope, Action: "range", ID: id, Length: ref.Reference.Size})
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(content.Bytes)
	if hex.EncodeToString(sum[:]) != ref.Reference.SHA256 || !json.Valid(content.Bytes) {
		return nil, api.ErrConflict
	}
	return json.RawMessage(content.Bytes), nil
}
func resourceErr(err error) error {
	if errors.Is(err, artifacts.ErrNotFound) {
		return store.ErrNotFound
	}
	return err
}

type resourceReader struct {
	s    *service
	ctx  context.Context
	q    resourceQuery
	size int64
}

func (r resourceReader) ReadAt(p []byte, off int64) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if off < 0 || off >= r.size {
		return 0, io.EOF
	}
	n := 0
	for n < len(p) && off+int64(n) < r.size {
		q := r.q
		q.Action = "range"
		q.Offset = off + int64(n)
		q.Length = min(int64(len(p)-n), r.size-q.Offset, 256<<10)
		rep, err := r.s.agentResource(r.ctx, q)
		if err != nil {
			return n, err
		}
		if int64(len(rep.Bytes)) != q.Length {
			return n, io.ErrUnexpectedEOF
		}
		n += copy(p[n:], rep.Bytes)
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
func (s *service) serveArtifact(w http.ResponseWriter, r *http.Request) {
	sid, id := r.PathValue("session_id"), r.PathValue("ref")
	p, err := s.access.verifyArtifact(r.URL.Query().Get("ticket"), sid, id, time.Now())
	if err != nil {
		fail(w, err)
		return
	}
	if err := s.guardOrgRole(r.Context(), p.Owner, "viewer"); err != nil {
		fail(w, err)
		return
	}
	// Browser media elements use the short-lived ticket directly. When a
	// caller also supplies credentials, they must identify that same viewer.
	if len(r.Header.Values("Authorization")) > 0 || appHeaders(r) {
		s.authenticated(func(w http.ResponseWriter, r *http.Request, o api.Scope) {
			if requestArtifactScope(r, o) != p.artifactScope {
				fail(w, api.ErrForbidden)
				return
			}
			s.serveArtifactBytes(w, r, p)
		})(w, r)
		return
	}
	s.serveArtifactBytes(w, r, p)
}

func (s *service) serveArtifactBytes(w http.ResponseWriter, r *http.Request, p artifactPermit) {
	q := resourceQuery{artifactScope: p.artifactScope, ID: p.ID, Action: "metadata"}
	rep, err := s.agentResource(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	w.Header().Set("Content-Type", rep.Reference.MIME)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "sandbox; default-src 'none'")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("Cache-Control", "private, no-store")
	// HTML, XML and unknown types always download from this application origin.
	if !inlineArtifactMIME(rep.Reference.MIME) {
		w.Header().Set("Content-Disposition", "attachment")
	}
	http.ServeContent(w, r, p.ID, time.Time{}, io.NewSectionReader(resourceReader{s, r.Context(), q, rep.Reference.Size}, 0, rep.Reference.Size))
}

func inlineArtifactMIME(mime string) bool {
	switch mime {
	case "application/pdf", "image/png", "image/jpeg", "image/webp", "image/gif", "image/avif", "video/mp4", "video/webm", "video/ogg", "video/quicktime", "audio/mpeg", "audio/mp4", "audio/wav", "audio/x-wav", "audio/webm", "audio/ogg", "audio/flac", "audio/aac":
		return true
	}
	return false
}
