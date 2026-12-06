package mcp

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api/sse"
	"github.com/lamp-agent/lampos/gateway/interop"
)

func (s *Server) Serve(w http.ResponseWriter, r *http.Request, c interop.Caller) {
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if !c.Policy.MCPServerEnabled || !sameOrigin(r, w.Header().Get("X-Lamp-Interop-Origin")) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if len(r.Header.Values(sessionHeader)) > 1 || len(r.Header.Values(versionHeader)) > 1 ||
		len(r.Header.Values(versionHeader)) == 1 && r.Header.Get(versionHeader) != Version {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	ref := SessionRef{Owner: c.Owner, Key: c.Key()}
	token := r.Header.Get(sessionHeader)
	var q request
	switch r.Method {
	case http.MethodPost:
		var ok bool
		q, ok = readRequest(w, r)
		if !ok {
			return
		}
		if r.Context().Err() != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if q.Method == "initialize" {
			if len(r.Header.Values(sessionHeader)) != 0 || q.ID == nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			s.initialize(r.Context(), w, ref, q)
			return
		}
	case http.MethodGet:
		if !accepts(r.Header, "text/event-stream") {
			w.WriteHeader(http.StatusNotAcceptable)
			return
		}
		if len(r.Header.Values("Last-Event-ID")) != 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
	case http.MethodDelete:
	default:
		w.Header().Set("Allow", "POST, GET, DELETE")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if token == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	ref.ID = sha256.Sum256([]byte(token))
	if r.Method == http.MethodDelete {
		w.WriteHeader(s.terminate(r.Context(), ref))
		return
	}
	if r.Method == http.MethodPost && q.ID == nil {
		if !strings.HasPrefix(q.Method, "notifications/") {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(s.notify(r.Context(), ref, q, c.QuotaExhausted))
		return
	}
	ctx, release, level, status := s.reserve(r.Context(), ref, q)
	if status != 0 {
		w.WriteHeader(status)
		return
	}
	defer release()
	if ctx.Err() != nil {
		return
	}
	// Preserve the HTTP server span when both carriers identify the same
	// parent. A relay can also carry a distinct RPC parent in the envelope.
	if s.restoreTrace != nil && q.TraceParent != "" && (q.TraceParent != r.Header.Get("Traceparent") ||
		q.TraceState != "" && q.TraceState != r.Header.Get("Tracestate")) {
		ctx = s.restoreTrace(ctx, q.TraceParent, q.TraceState)
	}
	// An exhausted caller still needs a handshake to inspect or stop work
	// admitted earlier. Check the effective action before starting any SSE.
	if c.QuotaExhausted && q.Method != "ping" && q.Method != "tools/list" && q.Method != "tools/call" {
		quotaError(w, q)
		return
	}
	if r.Method == http.MethodGet {
		releaseStream := interop.ReserveStream(ctx, w)
		if releaseStream == nil {
			return
		}
		defer releaseStream()
		s.listen(ctx, w, c, level)
		return
	}

	var result any
	var failure *fault
	var stream *sseWriter
	switch q.Method {
	case "ping":
		result = object{}
	case "logging/setLevel":
		result, failure = s.setLevel(ctx, ref, q.Params)
	case "tools/list":
		if !listParams(q.Params) {
			failure = invalidParams
		} else {
			result = object{"tools": tools(c)}
		}
	case "tools/call":
		call, err := decodeCall(q.Params)
		if c.QuotaExhausted && (err != nil || !quotaControl(call)) {
			quotaError(w, q)
			return
		}
		if err != nil {
			failure = err
			break
		}
		rid, _ := identifier(q.ID)
		digest := sha256.Sum256([]byte(token + "\x00" + rid))
		call.OperationID = hex.EncodeToString(digest[:])
		if q.Token != nil && call.Action == interop.Submit && str(q.Params["name"]) == "ask_agent" {
			releaseStream := interop.ReserveStream(ctx, w)
			if releaseStream == nil {
				return
			}
			defer releaseStream()
			stream = openStream(ctx, w)
			if !stream.comment("connected") {
				return
			}
		}
		result, failure = s.call(ctx, c, call, str(q.Params["name"]), stream, q.Token)
	case "resources/list", "resources/read", "resources/templates/list":
		result, failure = s.resources(ctx, c, q)
	case "prompts/list", "prompts/get":
		result, failure = prompts(c, q)
	default:
		failure = methodNotFound
	}
	if ctx.Err() != nil {
		return
	}
	msg := response(q.ID, result, failure)
	if stream != nil {
		stream.send(msg)
		return
	}
	sendJSON(w, http.StatusOK, msg)
}

func quotaControl(q interop.Request) bool {
	return q.Action == interop.Get || q.Action == interop.Cancel || q.Action == interop.Respond && q.Decision.Decision == "REJECT"
}

func quotaError(w http.ResponseWriter, q request) {
	if q.ID == nil {
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	sendJSON(w, http.StatusTooManyRequests, response(q.ID, nil, &fault{-32000, "Agent quota exceeded"}))
}

func (s *Server) initialize(ctx context.Context, w http.ResponseWriter, ref SessionRef, q request) {
	info, valid := asObject(q.Params["clientInfo"])
	_, caps := asObject(q.Params["capabilities"])
	if !valid || !caps || str(info["name"]) == "" || str(info["version"]) == "" || str(q.Params["protocolVersion"]) == "" {
		sendJSON(w, http.StatusOK, response(q.ID, nil, invalidParams))
		return
	}
	token := rand.Text()
	ref.ID = sha256.Sum256([]byte(token))
	session := Session{Key: ref.Key, Expires: time.Now().Add(SessionTTL), Level: levels["info"]}
	if err := s.store.Create(ctx, ref, session); err != nil {
		status := sessionStatus(err)
		if status == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", "60")
		}
		w.WriteHeader(status)
		return
	}
	w.Header().Set(sessionHeader, token)
	sendJSON(w, http.StatusOK, response(q.ID, object{
		"protocolVersion": Version,
		"capabilities":    object{"tools": object{}, "prompts": object{}, "resources": object{}, "logging": object{}},
		"serverInfo":      object{"name": "lamp", "version": "0.24.0"},
	}, nil))
}

type sseWriter struct {
	ctx        context.Context
	w          http.ResponseWriter
	controller *http.ResponseController
}

func openStream(ctx context.Context, w http.ResponseWriter) *sseWriter {
	deadline, _ := ctx.Deadline()
	sse.ObserveDeadline(ctx, deadline)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no")
	return &sseWriter{ctx, w, http.NewResponseController(w)}
}

func (s *sseWriter) write(frame []byte) bool {
	if s.ctx.Err() != nil {
		return false
	}
	until := time.Now().Add(10 * time.Second)
	if deadline, ok := s.ctx.Deadline(); ok && deadline.Before(until) {
		until = deadline
	}
	if err := s.controller.SetWriteDeadline(until); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return false
	}
	deadline, _ := s.ctx.Deadline()
	defer s.controller.SetWriteDeadline(deadline)
	if s.ctx.Err() != nil || !time.Now().Before(until) {
		return false
	}
	if _, err := s.w.Write(frame); err != nil {
		return false
	}
	return s.controller.Flush() == nil
}

func (s *sseWriter) comment(text string) bool { return s.write([]byte(": " + text + "\n\n")) }
func (s *sseWriter) send(msg object) bool {
	body, err := json.Marshal(msg)
	if err != nil {
		return false
	}
	return s.write(append(append([]byte("data: "), body...), '\n', '\n'))
}

// Unsolicited GET streams carry no task data. All progress belongs to the
// originating POST. Deliberately omit event IDs: reconnecting never replays a
// different stream; a durable task is resumed by polling its public task_id.
func (s *Server) listen(ctx context.Context, w http.ResponseWriter, c interop.Caller, level int) {
	stream := openStream(ctx, w)
	if !stream.comment("connected") {
		return
	}
	if level <= levels["info"] && !stream.send(object{"jsonrpc": "2.0", "method": "notifications/message", "params": object{"level": "info", "logger": "lamp", "data": "Connected"}}) {
		return
	}
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := s.backend.Execute(ctx, c, interop.Request{Action: interop.Check}); err != nil || !stream.comment("keepalive") {
				return
			}
		}
	}
}
