package hands

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

const SnapshotScope = "computer:personal:snapshot"
const MaxSnapshotReply = 16 << 20
const (
	SnapshotAbandoned = "ABANDONED"
	SnapshotApplied   = "APPLIED"
)

type SnapshotRequest struct {
	Action          string `json:"action"`
	AbandonAction   string `json:"abandon_action,omitempty"`
	OperationID     string `json:"operation_id"`
	SessionID       string `json:"session_id"`
	AgentID         string `json:"agent_id"`
	AgentVersion    int    `json:"agent_version"`
	SourceSessionID string `json:"source_session_id,omitempty"`
	PreviousDigest  string `json:"previous_digest,omitempty"`
	TargetDigest    string `json:"target_digest,omitempty"`
	SafetyDigest    string `json:"safety_digest,omitempty"`
}

type SnapshotResult struct {
	FenceOutcome  string   `json:"fence_outcome,omitempty"`
	Digest        string   `json:"digest"`
	AddedPaths    []string `json:"added_paths,omitempty"`
	ModifiedPaths []string `json:"modified_paths,omitempty"`
	DeletedPaths  []string `json:"deleted_paths,omitempty"`
	LinesAdded    int      `json:"lines_added"`
	LinesDeleted  int      `json:"lines_deleted"`
	Warnings      []string `json:"warnings,omitempty"`
}

func validManifestDigest(d string) bool {
	if len(d) != 64 {
		return false
	}
	for _, c := range d {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func (q SnapshotRequest) Validate() error {
	if !ValidSessionID(q.SessionID) || !api.ValidAgentID(q.AgentID) || q.AgentVersion < 1 || !ValidMaintenanceID(q.OperationID) {
		return api.ErrInvalid
	}
	action := q.Action
	if action == "abandon" {
		if q.AbandonAction != "restore" && q.AbandonAction != "clone" {
			return api.ErrInvalid
		}
		action = q.AbandonAction
	} else if q.AbandonAction != "" {
		return api.ErrInvalid
	}
	switch action {
	case "capture":
		if q.SourceSessionID == "" && q.TargetDigest == "" && q.SafetyDigest == "" && (q.PreviousDigest == "" || validManifestDigest(q.PreviousDigest)) {
			return nil
		}
	case "restore":
		if (q.SourceSessionID == "" || ValidSessionID(q.SourceSessionID)) && q.PreviousDigest == "" && validManifestDigest(q.TargetDigest) && validManifestDigest(q.SafetyDigest) {
			return nil
		}
	case "clone":
		if ValidSessionID(q.SourceSessionID) && q.SourceSessionID != q.SessionID && q.PreviousDigest == "" && q.SafetyDigest == "" && validManifestDigest(q.TargetDigest) {
			return nil
		}
	}
	return api.ErrInvalid
}

// ManualSnapshotScope binds the gateway's authorization to the entire request,
// including the source and destination of a workspace fork.
func ManualSnapshotScope(q SnapshotRequest) string {
	b, _ := json.Marshal(q)
	sum := sha256.Sum256(b)
	if q.Action == "abandon" {
		return SnapshotScope + "-abandon:" + hex.EncodeToString(sum[:])
	}
	return SnapshotScope + ":" + hex.EncodeToString(sum[:])
}

func IsManualSnapshotScope(scope string) bool {
	d, ok := strings.CutPrefix(scope, SnapshotScope+":")
	return ok && validManifestDigest(d) || IsSnapshotFenceScope(scope)
}

func IsSnapshotFenceScope(scope string) bool {
	d, ok := strings.CutPrefix(scope, SnapshotScope+"-abandon:")
	return ok && validManifestDigest(d)
}

func (c *Client) WorkspaceSnapshot(ctx context.Context, owner api.Scope, q SnapshotRequest) (SnapshotResult, error) {
	var out SnapshotResult
	if err := q.Validate(); err != nil {
		return out, err
	}
	err := c.callScoped(ctx, owner, q.SessionID, "/v1/hands/workspace/snapshot", q, &out)
	return out, err
}
