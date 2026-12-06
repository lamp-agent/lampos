package gateway

import (
	"net/http"
	"net/url"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
)

func (s *service) deleteTask(w http.ResponseWriter, r *http.Request, owner api.Scope, id string) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	values, given := query["purge_workspace"]
	if err != nil || given && (len(values) != 1 || values[0] != "true" && values[0] != "false") {
		fail(w, api.ErrInvalid)
		return
	}
	purge := given && values[0] == "true"
	if purge && s.hands == nil {
		callProblem(w, http.StatusServiceUnavailable, "computer_unavailable")
		return
	}
	if !purge {
		if _, err := s.control().Get(r.Context(), owner, id); err != nil {
			fail(w, err)
			return
		}
	}
	// SQL closes admission and verifies owner, kind and run state, including on
	// retries after a successful archive and failed guest request.
	if err := s.archive(r.Context(), owner, id); err != nil {
		fail(w, err)
		return
	}
	if s.edgeAccess != nil {
		s.edgeAccess.sessionRevoked(r.Context(), owner, id)
	}
	if purge {
		client, err := s.hands.forOwner(owner)
		if err == nil {
			ctx, e := s.userComputerContext(r.Context(), owner, id, hands.PurgeWorkspaceScope)
			err = e
			if err == nil {
				err = s.maintainWorkspace(ctx, owner, id, func() error {
					return client.PurgeWorkspace(ctx, owner, id)
				})
			}
		}
		if err != nil {
			fail(w, err)
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *service) resetComputer(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	w.Header().Set("Cache-Control", "no-store")
	if s.hands == nil {
		callProblem(w, http.StatusServiceUnavailable, "computer_unavailable")
		return
	}
	if r.ContentLength != 0 || len(r.TransferEncoding) != 0 || r.URL.RawQuery != "" {
		fail(w, api.ErrInvalid)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if len(r.Header.Values("Idempotency-Key")) > 1 || key != "" && !hands.ValidMaintenanceID(key) {
		fail(w, api.ErrInvalid)
		return
	}
	if key == "" {
		key = newUUID()
	}
	ctx, err := s.userComputerContext(r.Context(), owner, "", hands.ResetComputerScope)
	if err != nil {
		fail(w, err)
		return
	}
	client, err := s.hands.forOwner(owner)
	if err == nil {
		// Return the operation key even on an uncertain transport outcome
		// so a retry can reconcile the same host receipt and writer.
		w.Header().Set("Idempotency-Key", key)
		err = s.maintainWorkspace(ctx, owner, key, func() error {
			return client.ResetComputer(ctx, owner, key)
		})
	}
	if err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
