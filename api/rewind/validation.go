package rewind

import (
	"crypto/sha256"
	"fmt"
	"github.com/lamp-agent/lampos/api"
	"regexp"
)

var operationName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
var ErrActiveRuns = fmt.Errorf("%w: active session runs", api.ErrConflict)
var sessionID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func ValidOperationID(id string) bool    { return operationName.MatchString(id) }
func ChildID(session, op string) string  { return scopedID("child", session, op) }
func SafetyID(session, op string) string { return scopedID("safety", session, op) }
func scopedID(kind, session, op string) string {
	h := sha256.Sum256([]byte("lamp:timeline:v1\n" + kind + "\n" + session + "\n" + op))
	h[6] = (h[6] & 15) | 0x80
	h[8] = (h[8] & 63) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", h[:4], h[4:6], h[6:8], h[8:10], h[10:16])
}
func (q Request) WantsWorkspace() bool {
	return q.Kind == Fork && q.ForkWorkspace || q.Kind == Rewind && q.Mode != ConversationOnly
}
func (q Request) Validate() error {
	if !ValidOperationID(q.OperationID) || !sessionID.MatchString(q.SessionID) || q.CheckpointID != "" && !sessionID.MatchString(q.CheckpointID) {
		return api.ErrInvalid
	}
	switch q.Kind {
	case Fork:
		if !sessionID.MatchString(q.ChildSessionID) || q.ChildSessionID == q.SessionID || q.Mode != "" {
			return api.ErrInvalid
		}
	case Rewind:
		if q.ChildSessionID != "" || q.ForkWorkspace || (q.Mode != ConversationOnly && q.Mode != WorkspaceOnly && q.Mode != Both) {
			return api.ErrInvalid
		}
	default:
		return api.ErrInvalid
	}
	if !q.WantsWorkspace() && q.CheckpointID != "" {
		return api.ErrInvalid
	}
	return nil
}
func (op Operation) AllowsTransition(from, to string) bool {
	if op.Stage != from {
		return false
	}
	switch from {
	case Pending:
		if to == Aborted {
			return true
		}
		if op.Kind == Fork {
			return to == Forked
		}
		if op.WantsWorkspace() {
			return to == SafetySaved
		}
		return to == Completed
	case Forked:
		return to == Completed || to == Aborted && op.ForkWorkspace
	case SafetySaved:
		return to == Restored || (to == Aborted && op.Checkpoint != nil)
	case Restored:
		return to == Completed
	}
	return false
}
