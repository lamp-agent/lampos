// Package rewind describes owner-scoped conversation timeline operations.
package rewind

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
)

const (
	Fork             = "FORK"
	Rewind           = "REWIND"
	ConversationOnly = "CONVERSATION_ONLY"
	WorkspaceOnly    = "WORKSPACE_ONLY"
	Both             = "BOTH"
	Pending          = "PENDING"
	Forked           = "FORKED"
	SafetySaved      = "SAFETY_SAVED"
	Restored         = "RESTORED"
	Completed        = "COMPLETED"
	Aborted          = "ABORTED"
)

type Request struct {
	OperationID       string  `json:"operation_id"`
	SessionID         string  `json:"session_id"`
	Kind              string  `json:"kind"`
	Mode              string  `json:"mode,omitempty"`
	TargetSeqNo       uint64  `json:"target_seq_no"`
	ExpectedRevision  *uint64 `json:"expected_revision,omitempty"`
	ExpectedHeadSeqNo *uint64 `json:"expected_head_seq_no,omitempty"`
	ForkWorkspace     bool    `json:"fork_workspace,omitempty"`
	CheckpointID      string  `json:"checkpoint_id,omitempty"`
	ChildSessionID    string  `json:"child_session_id,omitempty"`
}
type Operation struct {
	Request
	Stage              string      `json:"stage"`
	Checkpoint         *Checkpoint `json:"checkpoint,omitempty"`
	SafetyCheckpointID string      `json:"safety_checkpoint_id,omitempty"`
	CreatedAt          time.Time   `json:"created_at"`
	UpdatedAt          time.Time   `json:"updated_at"`
}
type TimelineStore interface {
	CheckpointStore
	BeginTimeline(context.Context, api.Scope, Request) (Operation, error)
	AdvanceTimeline(context.Context, api.Scope, string, string, string, string, string) (Operation, error)
	TimelineOperation(context.Context, api.Scope, string, string) (Operation, error)
}

type opKey struct{}

func WithOperation(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, opKey{}, id)
}
func OperationID(ctx context.Context) string { id, _ := ctx.Value(opKey{}).(string); return id }
func (op Operation) Terminal() bool          { return op.Stage == Completed || op.Stage == Aborted }
