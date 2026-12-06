package engine

import (
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
)

type previewRunKey struct{}

type PreviewEvent struct {
	hands.PreviewReceipt
	DeviceID     string `json:"device_id,omitempty"`
	MountID      string `json:"mount_id,omitempty"`
	AgentID      string `json:"agent_id"`
	AgentVersion int    `json:"agent_version"`
}

func edgePreviewEvent(s harness.Session, p HarnessProfile, target *edgeRunTarget, callID string, raw json.RawMessage) (RuntimeEvent, error) {
	var receipt PreviewEvent
	if target == nil || !p.grants("edge_expose_port") || !edgeSession(s, p) || p.AgentVersion != s.AgentVersion ||
		json.Unmarshal(raw, &receipt) != nil || receipt.SandboxID != hands.OwnerKey(s.Owner) || !hands.ValidPreviewPort(receipt.Port) ||
		!hands.ValidPreviewLabel(receipt.Label) || receipt.Visibility != "private" || receipt.DeviceID != target.DeviceID || receipt.MountID != target.MountID ||
		receipt.AgentID != target.AgentID || receipt.AgentVersion != target.AgentVersion || !target.Capabilities.Allows(edge.Preview, receipt.Port) {
		return RuntimeEvent{}, api.ErrForbidden
	}
	return RuntimeEvent{Type: "agent.preview.ready", CallID: callID, PreviewEvent: &receipt}, nil
}

func previewEvent(s harness.Session, p HarnessProfile, callID string, raw json.RawMessage) (RuntimeEvent, error) {
	var receipt hands.PreviewReceipt
	if !p.grants("expose_port") || p.SandboxPolicy != registry.PersonalComputer || p.AgentID != s.AgentID || p.AgentVersion != s.AgentVersion ||
		json.Unmarshal(raw, &receipt) != nil || receipt.SandboxID != hands.OwnerKey(s.Owner) || !hands.ValidPreviewPort(receipt.Port) ||
		!hands.ValidPreviewLabel(receipt.Label) || receipt.Visibility != "private" {
		return RuntimeEvent{}, api.ErrForbidden
	}
	return RuntimeEvent{Type: "agent.preview.ready", CallID: callID, PreviewEvent: &PreviewEvent{PreviewReceipt: receipt, AgentID: p.AgentID, AgentVersion: p.AgentVersion}}, nil
}
