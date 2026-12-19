package contracts

import (
	"context"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
)

// The public drill routes expose only Dot turns, app room ingress, and their
// history and journals. Their isolated loopback workers share this bounded
// checkpoint. A checkpoint can only be opened as its original compartment.
const MaxDrillCheckpointBytes = 16 << 20

type DrillToolRecorder interface {
	RecordDrillTool(context.Context, traffic.ToolReceipt, *Run) (json.RawMessage, error)
	LookupDrillTool(context.Context, traffic.ToolReceipt, *Run) (json.RawMessage, error)
}

func ValidateDrillTool(ctx context.Context, r traffic.ToolReceipt, claim *Run) error {
	c, err := traffic.ForRequest(ctx, r.TenantID, r.UserID)
	if err != nil || c != r.Compartment || r.Class != traffic.DrillShadow || !ValidID(r.SessionID) {
		return api.ErrForbidden
	}
	if claim != nil && (r.RunID != claim.ID || r.SessionID != claim.SessionID || r.TenantID != claim.Owner.TenantID || r.UserID != claim.Owner.UserID) || claim == nil && r.RunID != "" {
		return ErrStaleLeaseFence
	}
	if len(r.OperationID) != 64 || len(r.ToolName) == 0 || len(r.ToolName) > 128 || len(r.Arguments) > 4<<20 || len(r.Result) > 64<<10 || !json.Valid(r.Arguments) {
		return api.ErrInvalid
	}
	return nil
}
