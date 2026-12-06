package edge

import (
	"strings"

	"github.com/lamp-agent/lampos/api"
)

// PreviewStream binds each new tunnel to an authorized preview of the
// original run's mount. Its grant may outlive the run's execution lease.
type PreviewStream struct {
	Owner           api.Scope `json:"owner"`
	DeviceID        string    `json:"device_id"`
	MountID         string    `json:"mount_id"`
	Generation      string    `json:"connection_generation"`
	BindingRevision uint64    `json:"binding_revision"`
	SessionID       string    `json:"session_id"`
	RunID           string    `json:"run_id"`
	AgentID         string    `json:"agent_id"`
	AgentVersion    int       `json:"agent_version"`
	Port            int       `json:"port"`
	Passport        string    `json:"passport,omitempty"`
}

func (p PreviewStream) Validate() error {
	if p.Owner.Validate() != nil || strings.HasPrefix(p.Owner.TenantID, "app.") ||
		!ValidBindingID(p.DeviceID) || !ValidBindingID(p.MountID) || !ValidBindingID(p.Generation) || p.BindingRevision == 0 ||
		!ValidBindingID(p.SessionID) || !ValidBindingID(p.RunID) ||
		!api.ValidAgentID(p.AgentID) || p.AgentVersion < 1 || !api.ValidPreviewPort(p.Port) {
		return api.ErrInvalid
	}
	return nil
}
