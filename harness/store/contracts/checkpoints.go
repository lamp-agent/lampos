package contracts

import (
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/rewind"
)

// Normalize empty path lists before comparing a retry with a JSON receipt.
func CheckpointMetadata(cp *rewind.Checkpoint) ([]byte, error) {
	_, err := hex.DecodeString(cp.ManifestDigest)
	if err != nil || len(cp.ManifestDigest) != 64 || strings.ToLower(cp.ManifestDigest) != cp.ManifestDigest ||
		!ValidID(cp.ID) || !ValidID(cp.SessionID) || cp.RunID != "" && !ValidID(cp.RunID) ||
		cp.TargetID == "" || len(cp.TargetID) > 256 || cp.FilesChangedCount < 0 || cp.LinesAdded < 0 || cp.LinesDeleted < 0 ||
		cp.TargetKind != "CLOUD_COMPUTER" && cp.TargetKind != "CLIENT_EDGE" ||
		cp.Kind != "STEP" && cp.Kind != "PRE_REWIND_SAFETY" {
		return nil, api.ErrInvalid
	}
	for _, items := range []*[]string{&cp.AddedPaths, &cp.ModifiedPaths, &cp.DeletedPaths, &cp.Warnings} {
		if len(*items) == 0 {
			*items = nil
		}
	}
	data, err := json.Marshal(CheckpointPaths{cp.AddedPaths, cp.ModifiedPaths, cp.DeletedPaths, cp.Warnings})
	if err != nil || len(data) > hands.MaxSnapshotReply {
		return nil, api.ErrInvalid
	}
	return data, nil
}

// A checkpoint with no new event is the baseline at the current visible head.
// A post-mutation checkpoint must accompany the actual tool receipt.
func ValidateRunWorkspaceCheckpoint(r Run, step RunStep, head uint64) error {
	cp := step.WorkspaceCheckpoint
	if cp == nil || cp.Kind != "STEP" || cp.SessionID != r.SessionID || cp.RunID != r.ID || cp.StepNo < 1 || cp.SeqNo != head ||
		step.Status != RunRunning || r.Kind == KindMemoryWeave || len(step.Events) > 1 ||
		len(step.Events) == 1 && step.Events[0].Role != api.Tool {
		return api.ErrInvalid
	}
	return nil
}

type CheckpointPaths struct {
	Added    []string `json:"added_paths,omitempty"`
	Modified []string `json:"modified_paths,omitempty"`
	Deleted  []string `json:"deleted_paths,omitempty"`
	Warnings []string `json:"warnings,omitempty"`
}
