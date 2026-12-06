package gateway

import (
	"context"
	"io"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
)

type callTaskRequest struct {
	Owner        api.Scope `json:"owner"`
	ParentID     string    `json:"parent_session_id"`
	ChildID      string    `json:"session_id"`
	AgentID      string    `json:"agent_id"`
	AgentVersion int       `json:"agent_version"`
}

func (s *service) rpcCallTaskStatus(w http.ResponseWriter, r *http.Request) {
	var q callTaskRequest
	if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 4<<10), &q); err != nil ||
		q.Owner.Validate() != nil || !api.ValidAgentID(q.AgentID) || q.AgentVersion < 1 || q.ParentID == "" || len(q.ParentID) > 128 || q.ChildID == "" || len(q.ChildID) > 128 {
		fail(w, api.ErrInvalid)
		return
	}
	parent, err := s.repo.Get(r.Context(), q.Owner, q.ParentID)
	if err != nil {
		fail(w, err)
		return
	}
	if parent.AgentID != q.AgentID || parent.AgentVersion != q.AgentVersion {
		fail(w, api.ErrUnauthorizedForAgent)
		return
	}
	status, err := s.kernel.CallTaskStatus(r.Context(), parent, q.ChildID)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (b *brainClient) callTaskStatus(ctx context.Context, p harness.Session, childID string) (engine.CallTaskStatus, error) {
	var status engine.CallTaskStatus
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	reply, err := b.post(ctx, "CallTaskStatus", callTaskRequest{Owner: p.Owner, ParentID: p.ID, ChildID: childID, AgentID: p.AgentID, AgentVersion: p.AgentVersion})
	if err != nil {
		return status, err
	}
	defer reply.Close()
	if err := decodeCallJSON(io.LimitReader(reply, 8<<10), &status); err != nil || status.SessionID != childID ||
		status.RunID == "" || utf8.RuneCountInString(status.Summary) > 240 {
		return engine.CallTaskStatus{}, api.ErrInvalid
	}
	switch store.RunStatus(status.Status) {
	case store.RunWaitingSubagents, store.RunCompletedSuppressed, store.RunCompleted, store.RunFailed, store.RunCanceled, store.RunQuarantined, store.RunQueued, store.RunRunning,
		store.RunWaitingTimer, store.RunWaitingRemoteJob, store.RunWaitingApproval, store.RunWaitingUserInput:
		return status, nil
	default:
		return engine.CallTaskStatus{}, api.ErrInvalid
	}
}
