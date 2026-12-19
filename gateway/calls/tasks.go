package calls

import (
	"context"
	"io"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/internalrpc"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type TaskRequest struct {
	Owner        api.Scope `json:"owner"`
	ParentID     string    `json:"parent_session_id"`
	ChildID      string    `json:"session_id"`
	AgentID      string    `json:"agent_id"`
	AgentVersion int       `json:"agent_version"`
}

func (s Runtime) ServeTaskStatus(w http.ResponseWriter, r *http.Request) {
	var q TaskRequest
	if err := internalrpc.DecodeStrict(http.MaxBytesReader(w, r.Body, 4<<10), &q); err != nil ||
		q.Owner.Validate() != nil || !api.ValidAgentID(q.AgentID) || q.AgentVersion < 1 || q.ParentID == "" || len(q.ParentID) > 128 || q.ChildID == "" || len(q.ChildID) > 128 {
		s.Fail(w, api.ErrInvalid)
		return
	}
	parent, err := s.Repo.Get(r.Context(), q.Owner, q.ParentID)
	if err != nil {
		s.Fail(w, err)
		return
	}
	if parent.AgentID != q.AgentID || parent.AgentVersion != q.AgentVersion {
		s.Fail(w, api.ErrUnauthorizedForAgent)
		return
	}
	status, err := s.Kernel.CallTaskStatus(r.Context(), parent, q.ChildID)
	if err != nil {
		s.Fail(w, err)
		return
	}
	s.WriteJSON(w, http.StatusOK, status)
}

func TaskStatus(ctx context.Context, b *internalrpc.Client, p harness.Session, childID string) (engine.CallTaskStatus, error) {
	var status engine.CallTaskStatus
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	reply, err := b.Post(ctx, "CallTaskStatus", TaskRequest{Owner: p.Owner, ParentID: p.ID, ChildID: childID, AgentID: p.AgentID, AgentVersion: p.AgentVersion})
	if err != nil {
		return status, err
	}
	defer reply.Close()
	if err := internalrpc.DecodeStrict(io.LimitReader(reply, 8<<10), &status); err != nil || status.SessionID != childID ||
		status.RunID == "" || utf8.RuneCountInString(status.Summary) > 240 {
		return engine.CallTaskStatus{}, api.ErrInvalid
	}
	switch contracts.RunStatus(status.Status) {
	case contracts.RunWaitingSubagents, contracts.RunCompletedSuppressed, contracts.RunCompleted, contracts.RunFailed, contracts.RunCanceled, contracts.RunQuarantined, contracts.RunQueued, contracts.RunRunning,
		contracts.RunWaitingTimer, contracts.RunWaitingRemoteJob, contracts.RunWaitingApproval, contracts.RunWaitingUserInput:
		return status, nil
	default:
		return engine.CallTaskStatus{}, api.ErrInvalid
	}
}
