package gateway

import (
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"net/http"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/traffic"
)

func readEdgeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 16<<10), dst); err != nil {
		fail(w, api.ErrInvalid)
		return false
	}
	return true
}

// Edge metadata reads and revocations remain available while admissions pause.
func allowEdgeAllocation(w http.ResponseWriter) bool {
	if err := defcon.CheckWrite(); err != nil {
		fail(w, err)
		return false
	}
	return true
}
func (s *service) mountEdgeHTTP(mux *http.ServeMux) {
	if s.edgeAccess == nil {
		return
	}
	base := agentAPIPrefix + "/edge"
	public := func(pattern, label string, limit int, h http.HandlerFunc) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			if err := s.edgeAccess.allow(r, label, limit); err != nil {
				fail(w, err)
				return
			}
			h(w, r)
		})
	}
	native := func(pattern string, h ownedHandler) {
		mux.HandleFunc(pattern, s.authenticated(func(w http.ResponseWriter, r *http.Request, o api.Scope) {
			w.Header().Set("Cache-Control", "no-store")
			if _, ok := appCaller(r.Context()); ok || traffic.RequireLive(r.Context(), o.TenantID, o.UserID) != nil {
				fail(w, api.ErrForbidden)
				return
			}
			h(w, r, o)
		}))
	}
	public("POST "+base+"/pair/start", "pair-start", 20, func(w http.ResponseWriter, r *http.Request) {
		var v edge.PairStart
		if !readEdgeJSON(w, r, &v) {
			return
		}
		if !allowEdgeAllocation(w) {
			return
		}
		ticket, err := s.edgeRegistry.Start(r.Context(), v)
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, 201, ticket)
	})
	public("POST "+base+"/pair/poll", "pair-poll", 240, func(w http.ResponseWriter, r *http.Request) {
		var v edge.PairPoll
		if !readEdgeJSON(w, r, &v) {
			return
		}
		out, err := s.edgeRegistry.Poll(r.Context(), v)
		if err != nil {
			fail(w, err)
			return
		}
		if out.Status == edge.Approved {
			out.ServerJWKS = s.edgeAccess.jwks
		}
		writeJSON(w, 200, out)
	})
	native("POST "+base+"/pair/lookup", func(w http.ResponseWriter, r *http.Request, o api.Scope) {
		if err := s.edgeAccess.allow(r, "lookup", 30); err != nil {
			fail(w, err)
			return
		}
		var q struct {
			Code string `json:"user_code"`
		}
		if !readEdgeJSON(w, r, &q) {
			return
		}
		res, err := s.edgeRegistry.PairInfo(r.Context(), o, q.Code)
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, 200, res)
	})
	native("POST "+base+"/pair/approve", func(w http.ResponseWriter, r *http.Request, o api.Scope) {
		if err := s.edgeAccess.allow(r, "approve", 30); err != nil {
			fail(w, err)
			return
		}
		var q struct {
			Code        string `json:"user_code"`
			Fingerprint string `json:"key_fingerprint"`
		}
		if !readEdgeJSON(w, r, &q) {
			return
		}
		if !allowEdgeAllocation(w) {
			return
		}
		if err := s.edgeRegistry.Approve(r.Context(), o, q.Code, q.Fingerprint); err != nil {
			fail(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	native("GET "+base+"/devices", func(w http.ResponseWriter, r *http.Request, o api.Scope) {
		v, err := s.edgeRegistry.Devices(r.Context(), o)
		if err != nil {
			fail(w, err)
			return
		}
		if v == nil {
			v = []edge.Device{}
		}
		writeJSON(w, 200, map[string]any{"items": v})
	})
	native("DELETE "+base+"/devices/{device_id}", s.revokeEdge)
	native("DELETE "+base+"/devices/{device_id}/mounts/{mount_id}", s.revokeEdge)
	for _, method := range []string{"GET", "PUT", "DELETE"} {
		native(method+" "+agentAPIPrefix+"/sessions/{session_id}/edge-mount", s.edgeMountBinding)
	}
	public("POST "+base+"/challenge", "challenge", 120, s.edgeChallenge)
	public("POST "+base+"/local-snapshots", "local-snapshot", 120, s.localEdgeSnapshotHTTP)
	public("GET "+base+"/connect", "connect", 120, s.edgeConnect)
}

func (s *service) revokeEdge(w http.ResponseWriter, r *http.Request, o api.Scope) {
	device, mount := r.PathValue("device_id"), r.PathValue("mount_id")
	var err error
	if mount == "" {
		err = s.edgeRegistry.Revoke(r.Context(), o, device)
	} else {
		err = s.edgeRegistry.RevokeMount(r.Context(), o, device, mount)
	}
	if err != nil {
		fail(w, err)
		return
	}
	s.edgeAccess.revoked(r.Context(), device, mount)
	w.WriteHeader(http.StatusNoContent)
}
func (s *service) edgeMountBinding(w http.ResponseWriter, r *http.Request, o api.Scope) {
	sid := r.PathValue("session_id")
	var v edge.Target
	if r.Method == http.MethodGet {
		out, err := s.edgeRegistry.Binding(r.Context(), o, sid)
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, 200, out)
		return
	}
	if r.Method == http.MethodPut {
		if !allowEdgeAllocation(w) {
			return
		}
		if !readEdgeJSON(w, r, &v) {
			return
		}
		if v.DeviceID == "" || v.MountID == "" {
			fail(w, api.ErrInvalid)
			return
		}
	}
	if err := s.edgeRegistry.Bind(r.Context(), o, sid, v); err != nil {
		fail(w, err)
		return
	}
	// An idempotent PUT or delayed invalidation must preserve streams that
	// were admitted under this binding revision or a subsequent regrant.
	if v != (edge.Target{}) {
		rev, _ := s.edgeRegistry.BindingRevision(r.Context(), o, sid, v)
		s.edgeAccess.publishRevocation(r.Context(), edgeRevocation{Owner: o, Session: sid, KeepRevision: rev})
	} else {
		s.edgeAccess.sessionRevoked(r.Context(), o, sid)
	}
	if r.Method == http.MethodDelete {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, 200, v)
}
func (s *service) edgeChallenge(w http.ResponseWriter, r *http.Request) {
	var q edge.ChallengeRequest
	if !readEdgeJSON(w, r, &q) {
		return
	}
	if !edge.ValidBindingID(q.DeviceID) {
		fail(w, api.ErrInvalid)
		return
	}
	// Issue indistinguishable challenges for all well-formed device IDs. Only a
	// paired device with its private key can redeem one.
	if !allowEdgeAllocation(w) {
		return
	}
	ch, err := s.edgeAccess.challenge(r.Context(), q.DeviceID)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, ch)
}
