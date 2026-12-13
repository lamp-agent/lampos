// Package rpc exposes the internal Gateway/Runtime to Scheduler control API.
package rpc

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/api/pulse/client"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type WorkloadVerifier interface {
	VerifyWorkload(string, ...string) (string, error)
}

func NewHandler(ctrl pulse.Control, verifier WorkloadVerifier) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+client.Path+"{method}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if verifier == nil || !ok || len(r.Header.Values("Authorization")) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		role, err := verifier.VerifyWorkload(raw, identity.Gateway, identity.Runtime)
		if err != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var q client.Request
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, client.MaxRPCBytes))
		d.DisallowUnknownFields()
		if d.Decode(&q) != nil || d.Decode(new(any)) != io.EOF || q.Caller.Owner.Validate() != nil {
			w.WriteHeader(400)
			return
		}
		method := r.PathValue("method")
		if method != "EventStatus" && q.Lookup != (pulse.EventStatusQuery{}) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if role == identity.Runtime && !runtimeRequest(method, q) || role == identity.Gateway && q.Caller.Fence != nil {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if ctrl == nil {
			w.WriteHeader(503)
			return
		}
		ctx := r.Context()
		var out any
		switch method {
		case "Create":
			out, err = ctrl.Create(ctx, q.Caller, q.Spec)
		case "Get":
			out, err = ctrl.Get(ctx, q.Caller, q.ID)
		case "List":
			out, err = ctrl.List(ctx, q.Caller, q.Filter)
		case "Update":
			out, err = ctrl.Update(ctx, q.Caller, q.ID, q.Revision, q.Spec)
		case "Cancel":
			err = ctrl.Cancel(ctx, q.Caller, q.ID, q.Revision)
		case "Ingest":
			if len(q.Body) > client.MaxEventBytes {
				w.WriteHeader(413)
				return
			}
			out, err = ctrl.Ingest(ctx, q.Caller, q.ID, q.Body, q.Signature)
		case "EventStatus":
			reader, ok := ctrl.(pulse.EventStatusReader)
			if !ok {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			out, err = reader.EventStatus(ctx, q.Caller, q.ID, q.Lookup)
		default:
			w.WriteHeader(404)
			return
		}
		if err != nil {
			var f *fault.Fault
			switch {
			case errors.Is(err, pulse.ErrRevisionConflict):
				f = fault.HTTP(412, "revision_conflict", err)
			case errors.Is(err, pulse.ErrPendingEvents):
				f = fault.HTTP(409, "trigger_pending_events", err)
			case errors.Is(err, pulse.ErrBufferFull):
				f = fault.HTTP(429, "trigger_buffer_full", err)
			case errors.Is(err, pulse.ErrNotFound):
				f = fault.HTTP(404, "not_found", err)
			case errors.Is(err, api.ErrUnauthorizedForAgent):
				f = fault.New(fault.PolicyViolation, err)
			default:
				f = fault.Classify(fault.Transport(err))
			}
			fault.WriteHTTP(w, f)
			return
		}
		if method == "Cancel" {
			w.WriteHeader(204)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	})
	return mux
}

// Runtime tools can act only on wakeups in the delegated session. The store
// checks the live lease and the original participant in the write transaction.
func runtimeRequest(method string, q client.Request) bool {
	f := q.Caller.Fence
	if f == nil || f.RunID == "" || f.SessionID == "" || f.AgentID == "" || f.AgentVersion < 1 || f.Epoch == 0 {
		return false
	}
	switch method {
	case "Create":
		return q.Spec.Kind == "ONE_SHOT_TIMER" && q.Spec.SessionID == f.SessionID && q.Spec.AgentID == f.AgentID && q.Spec.OperationID != ""
	case "List":
		return q.Filter.Kind == "ONE_SHOT_TIMER" && q.Filter.SessionID == f.SessionID && q.Filter.AgentID == f.AgentID
	case "Cancel":
		return q.ID != ""
	default:
		return false
	}
}
