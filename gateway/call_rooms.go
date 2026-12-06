package gateway

import (
	"errors"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/realtime"
	"net/http"
)

func (s *service) endCall(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	id := r.PathValue("call_id")
	if !validCallID(id) {
		fail(w, store.ErrNotFound)
		return
	}
	if err := s.callRooms.Leave(r.Context(), owner, id); err != nil {
		if errors.Is(err, realtime.ErrRoomNotFound) {
			fail(w, store.ErrNotFound)
		} else {
			callProblem(w, 503, "call_registry_unavailable")
		}
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func validCallID(id string) bool {
	if len(id) != 36 {
		return false
	}
	for i, b := range []byte(id) {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if b != '-' {
				return false
			}
			continue
		}
		if (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return false
		}
	}
	return true
}
