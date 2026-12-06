package store

import (
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/rewind"
)

// Normalize empty path lists before comparing a retry with a JSON receipt.
func checkpointMetadata(cp *rewind.Checkpoint) ([]byte, error) {
	_, err := hex.DecodeString(cp.ManifestDigest)
	if err != nil || len(cp.ManifestDigest) != 64 || strings.ToLower(cp.ManifestDigest) != cp.ManifestDigest ||
		!validID(cp.ID) || !validID(cp.SessionID) || cp.RunID != "" && !validID(cp.RunID) ||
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
	data, err := json.Marshal(checkpointPaths{cp.AddedPaths, cp.ModifiedPaths, cp.DeletedPaths, cp.Warnings})
	if err != nil || len(data) > hands.MaxSnapshotReply {
		return nil, api.ErrInvalid
	}
	return data, nil
}
