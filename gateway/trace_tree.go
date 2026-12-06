package gateway

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

func (s *service) traceTree(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	w.Header().Set("Cache-Control", "no-store")
	id := r.PathValue("run_id")
	if !validCallID(id) || r.URL.RawQuery != "" {
		fail(w, api.ErrInvalid)
		return
	}
	ctx := r.Context()
	deadline := authorizationDeadline(ctx)
	if !deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	result, err := s.workbench(ctx, workbenchRequest{Action: "trace.tree", Owner: owner, ID: id})
	if ctx.Err() != nil || !deadline.IsZero() && !time.Now().Before(deadline) {
		fail(w, api.ErrForbidden)
		return
	}
	if err != nil {
		workbenchError(w, err)
		return
	}
	if result.TraceTree == nil || result.TraceTree.RootRunID != id {
		workbenchError(w, errWorkbenchUnavailable)
		return
	}
	writeJSON(w, http.StatusOK, result.TraceTree)
}

// A redacted child would still leak its usage in the parent's totals. Authorize
// the entire snapshot before returning any node, including on the internal RPC.
func (s *service) localTraceTree(ctx context.Context, q workbenchRequest) (out workbenchReply, err error) {
	db, ok := s.runs.(store.RunTraceTreeStore)
	if !ok || s.repo == nil {
		return out, errWorkbenchUnavailable
	}
	if !validCallID(q.ID) {
		return out, api.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	app, business := strings.CutPrefix(q.Owner.TenantID, "app.")
	var policy appPolicy
	actor := api.Participant{ActorID: q.ActorID, ActorType: q.ActorType}
	if business {
		if !api.ValidExternalID(actor.ActorID) {
			return out, api.ErrForbidden
		}
		if actor.ActorType == "" {
			actor.ActorType = "HUMAN"
		}
		ctx = api.WithInitiatingParticipant(ctx, actor)
		if policy, err = s.localAppPolicy(ctx, appLookup{ID: app}); err != nil {
			return out, err
		}
	}
	tree, err := db.TraceTree(ctx, q.Owner, q.ID)
	if err != nil {
		return out, err
	}
	if tree.RootRunID != q.ID || len(tree.Nodes) == 0 || len(tree.Nodes) > 1024 || tree.Nodes[0].RunID != q.ID {
		return out, api.ErrForbidden
	}
	seen := make(map[string]bool, len(tree.Nodes))
	// The store checks the initiating actor on every run in its snapshot.
	// Recheck each distinct live grant and the original business room, including
	// for direct requests for a descendant that omit its parent from the result.
	sessions := make(map[string]harness.Session)
	agents := make(map[string]bool)
	var authorize func(string, int) (harness.Session, error)
	authorize = func(id string, depth int) (harness.Session, error) {
		var empty harness.Session
		if id == "" || depth > 32 {
			return empty, api.ErrForbidden
		}
		if room, ok := sessions[id]; ok {
			return room, nil
		}
		room, e := s.repo.Get(ctx, q.Owner, id)
		if !business && errors.Is(e, store.ErrNotFound) {
			room, e = s.repo.GetArchivedTask(ctx, q.Owner, id)
		}
		if e != nil {
			return empty, e
		}
		if room.ID != id || room.Owner != q.Owner || room.AgentID == "" || (business && room.AppID != app) || (!business && room.AppID != "") {
			return empty, api.ErrForbidden
		}
		if api.IsSystemAgentID(room.AgentID) {
			if e = s.authorizeSpecialistSession(ctx, room); e != nil {
				return empty, e
			}
		} else if !agents[room.AgentID] {
			if business && !slices.Contains(policy.Allowed, room.AgentID) {
				return empty, api.ErrForbidden
			}
			if s.agents != nil {
				if _, e = s.agents.Resolve(ctx, q.Owner, room.AgentID, 0); e != nil {
					return empty, api.ErrForbidden
				}
			} else if room.AgentID != api.DefaultAgentID {
				return empty, api.ErrForbidden
			}
			agents[room.AgentID] = true
		}
		if business {
			if e = store.AuthorizeSessionParticipant(ctx, s.repo, room); e != nil {
				return empty, e
			}
			if room.ExternalSessionKey == "" {
				parent, e := authorize(room.ParentSessionID, depth+1)
				if e != nil {
					return empty, e
				}
				if parent.DotID != room.DotID {
					return empty, api.ErrForbidden
				}
			}
		}
		sessions[id] = room
		return room, nil
	}
	for i, n := range tree.Nodes {
		if seen[n.RunID] || (i > 0 && !seen[n.ParentRunID]) {
			return out, api.ErrForbidden
		}
		seen[n.RunID] = true
		room, e := authorize(n.SessionID, 0)
		if e != nil {
			return out, e
		}
		if room.AgentID != n.AgentID {
			return out, api.ErrForbidden
		}
	}
	// A subtree request grants no access to its ancestors.
	tree.Nodes[0].ParentRunID = ""
	out.TraceTree = &tree
	return out, nil
}
