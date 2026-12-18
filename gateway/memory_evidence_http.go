package gateway

import (
	"context"
	"errors"
	"net/http"
	"net/url"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store"
)

func (s *service) mountMemoryEvidence(mux *http.ServeMux) {
	for _, base := range []string{"/v1/memory", memoryStudioPrefix} {
		for route, action := range map[string]string{
			"GET " + base + "/evidence":             "list_evidence",
			"GET " + base + "/{memory_id}/evidence": "list_evidence",
			"POST " + base + "/evidence":            "create_evidence",
		} {
			mux.HandleFunc(route, s.authenticated(func(w http.ResponseWriter, r *http.Request, owner api.Scope) {
				s.memoryStudioHTTP(w, r, owner, action)
			}))
		}
	}
}

func (q *memoryStudioRequest) readEvidence(w http.ResponseWriter, r *http.Request, params url.Values) error {
	if q.Action == "create_evidence" {
		if len(params) != 0 {
			return api.ErrInvalid
		}
		q.Anchor = new(api.CreateMemoryEvidenceRequest)
		return decodeStudioJSON(w, r, q.Anchor)
	}
	q.ID = r.PathValue("memory_id")
	if q.ID == "" {
		if len(params) != 1 || len(params["memory_id"]) != 1 {
			return api.ErrInvalid
		}
		q.ID = params.Get("memory_id")
	} else if len(params) > 0 {
		return api.ErrInvalid
	}
	return nil
}

func (s *service) studioEvidence(ctx context.Context, records memory.EvidenceStore, q memoryStudioRequest) (any, error) {
	if s.db != nil {
		records = memory.Postgres{DB: s.db}
	}
	if q.Action == "list_evidence" {
		items, err := records.ListMemoryEvidence(ctx, q.Owner, q.ID)
		return api.MemoryEvidenceList{Items: items}, err
	}
	if q.Anchor == nil {
		return nil, api.ErrInvalid
	}
	a, err := records.CreateMemoryEvidence(ctx, q.Owner, *q.Anchor)
	if errors.Is(err, memory.ErrEvidenceTarget) {
		return nil, store.ErrNotFound
	}
	return a, err
}
