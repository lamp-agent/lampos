package gateway

import (
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/api/pulse/client"
	"github.com/lamp-agent/lampos/pkg/fault"
)

func (s *service) mountPulse(mux *http.ServeMux) {
	const base = agentAPIPrefix + "/triggers"
	for _, pattern := range []string{"GET " + base, "POST " + base, "GET " + base + "/{trigger_id}", "PUT " + base + "/{trigger_id}", "DELETE " + base + "/{trigger_id}", "POST " + base + "/{trigger_id}/events"} {
		mux.HandleFunc(pattern, s.authenticated(s.pulseHTTP))
	}
}

func (s *service) pulseHTTP(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	w.Header().Set("Cache-Control", "no-store")
	if s.pulse == nil {
		callProblem(w, 503, "scheduler_unavailable")
		return
	}
	ctx := r.Context()
	p := pulse.Caller{Owner: owner}
	app, isApp := appCaller(ctx)
	if isApp {
		p.ActorID, p.ActorType = app.Actor, app.ActorType
		if p.ActorType == "" {
			p.ActorType = "HUMAN"
		}
	}
	allows := func(id string) bool { return !isApp || slices.Contains(app.Policy.Allowed, id) }
	id := r.PathValue("trigger_id")
	checkGrant := func() bool {
		if !isApp {
			return true
		}
		row, err := s.pulse.Get(ctx, p, id)
		if err != nil {
			pulseError(w, err)
			return false
		}
		if !allows(row.AgentID) {
			fail(w, api.ErrForbidden)
			return false
		}
		return true
	}
	if r.Method == http.MethodDelete || r.Method == http.MethodPut {
		headers := r.Header.Values("If-Match")
		if len(headers) == 0 {
			callProblem(w, 428, "trigger_revision_required")
			return
		}
		if len(headers) != 1 {
			fail(w, api.ErrInvalid)
			return
		}
		raw, err := strconv.Unquote(headers[0])
		revision, err2 := strconv.ParseInt(raw, 10, 64)
		if err != nil || err2 != nil || revision < 1 || strconv.FormatInt(revision, 10) != raw || headers[0] != strconv.Quote(raw) {
			fail(w, api.ErrInvalid)
			return
		}
		if r.Method == http.MethodDelete && !checkGrant() {
			return
		}
		// The revision passed to the store is compared under the trigger lock.
		s.mutatePulse(w, r, p, id, revision, allows)
		return
	}
	if r.Method == http.MethodPost && id != "" {
		if !checkGrant() {
			return
		}
		signatures := r.Header.Values("X-Lamp-Signature-256")
		if len(signatures) > 1 || len(r.Header.Get("X-Lamp-Signature-256")) > 80 {
			fail(w, api.ErrInvalid)
			return
		}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, client.MaxEventBytes))
		if err != nil {
			pulseBodyError(w, err)
			return
		}
		rc, err := s.pulse.Ingest(ctx, p, id, raw, r.Header.Get("X-Lamp-Signature-256"))
		if err != nil {
			pulseError(w, err)
			return
		}
		writeJSON(w, 202, rc)
		return
	}
	if r.Method == http.MethodPost {
		s.mutatePulse(w, r, p, id, 0, allows)
		return
	}
	if id != "" {
		row, err := s.pulse.Get(ctx, p, id)
		if err != nil {
			pulseError(w, err)
			return
		}
		if !allows(row.AgentID) {
			fail(w, api.ErrForbidden)
			return
		}
		writeTrigger(w, 200, row)
		return
	}
	query := r.URL.Query()
	for key, values := range query {
		if (key != "session_id" && key != "agent_id" && key != "kind" && key != "after" && key != "limit") || len(values) != 1 {
			fail(w, api.ErrInvalid)
			return
		}
	}
	filter := pulse.Filter{SessionID: query.Get("session_id"), AgentID: query.Get("agent_id"), Kind: query.Get("kind"), After: query.Get("after")}
	if filter.AgentID != "" && !allows(filter.AgentID) {
		fail(w, api.ErrForbidden)
		return
	}
	if _, has := query["limit"]; has {
		n, err := strconv.Atoi(query.Get("limit"))
		if err != nil || n < 1 || n > 200 {
			fail(w, api.ErrInvalid)
			return
		}
		filter.Limit = n
	}
	rows, err := s.pulse.List(ctx, p, filter)
	if err != nil {
		pulseError(w, err)
		return
	}
	rows = slices.DeleteFunc(rows, func(t pulse.Trigger) bool { return !allows(t.AgentID) })
	for i := range rows {
		rows[i].HMACSecretRef = ""
	}
	writeWorkbenchList(w, rows)
}

func (s *service) mutatePulse(w http.ResponseWriter, r *http.Request, p pulse.Caller, id string, revision int64, allows func(string) bool) {
	if r.Method == http.MethodDelete {
		if err := s.pulse.Cancel(r.Context(), p, id, revision); err != nil {
			pulseError(w, err)
			return
		}
		w.WriteHeader(204)
		return
	}
	var spec pulse.Spec
	if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, client.MaxEventBytes), &spec); err != nil {
		pulseBodyError(w, err)
		return
	}
	if !api.ValidAgentID(spec.AgentID) || !api.ValidExternalID(spec.SessionID) {
		fail(w, api.ErrInvalid)
		return
	}
	if !allows(spec.AgentID) {
		fail(w, api.ErrForbidden)
		return
	}
	var row pulse.Trigger
	var err error
	status := 200
	if id == "" {
		row, err = s.pulse.Create(r.Context(), p, spec)
		status = 201
	} else {
		row, err = s.pulse.Update(r.Context(), p, id, revision, spec)
	}
	if err != nil {
		pulseError(w, err)
		return
	}
	writeTrigger(w, status, row)
}
func writeTrigger(w http.ResponseWriter, status int, row pulse.Trigger) {
	row.HMACSecretRef = ""
	w.Header().Set("ETag", strconv.Quote(strconv.FormatInt(row.Revision, 10)))
	writeJSON(w, status, row)
}
func pulseBodyError(w http.ResponseWriter, err error) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		callProblem(w, 413, "trigger_body_too_large")
		return
	}
	fail(w, api.ErrInvalid)
}
func pulseError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, pulse.ErrRevisionConflict):
		callProblem(w, 412, "trigger_revision_changed")
	case errors.Is(err, pulse.ErrNotFound):
		callProblem(w, 404, "trigger_not_found")
	case errors.Is(err, pulse.ErrBufferFull):
		hint := fault.Classify(err).Envelope("").RetryAfterSeconds
		w.Header().Set("Retry-After", strconv.FormatInt(hint, 10))
		callProblem(w, 429, "trigger_buffer_full")
	case errors.Is(err, api.ErrUnavailable):
		callProblem(w, 503, "scheduler_unavailable")
	default:
		fail(w, fault.Transport(err))
	}
}
