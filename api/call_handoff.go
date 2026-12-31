package api

import "time"

// CallRead narrows one existing device binding to a single relative path.
// A handoff never pairs a device, creates a mount, or broadens its grant.
type CallRead struct {
	DeviceID string `json:"device_id"`
	MountID  string `json:"mount_id"`
	Path     string `json:"path"`
}

// CallTask identifies an existing user final and an existing personal session.
// Call identity, modality and transcript must come from canonical history.
type CallTask struct {
	SourceSessionID string    `json:"source_session_id"`
	SourceEventID   string    `json:"source_event_id"`
	SourceSeq       uint64    `json:"source_seq_no"`
	SessionID       string    `json:"session_id"`
	EdgeRead        *CallRead `json:"edge_read,omitempty"`
}

type CallTaskRequest struct {
	CallTask
	Text               string `json:"text"`
	ExpectedActionHash string `json:"expected_action_hash,omitempty"`
}

// CallHandoff is persisted with the confirmed run input, separately from
// the task text. The media and original transcript stay in the source session.
type CallHandoff struct {
	CallTask
	SourceAgentID string   `json:"source_agent_id"`
	SourceLineage uint64   `json:"source_lineage_revision"`
	CallID        string   `json:"call_id"`
	TurnID        string   `json:"turn_id"`
	Modality      Modality `json:"modality"`
	AgentID       string   `json:"agent_id"`
	AgentVersion  int      `json:"agent_version"`
	TargetLineage uint64   `json:"lineage_revision"`
	ActionHash    string   `json:"action_hash"`
}

// A preview contains neither a run ID nor a confirmation timestamp.
type CallTaskReceipt struct {
	CallHandoff
	Text          string    `json:"text"`
	Transcript    string    `json:"source_transcript"`
	RunID         string    `json:"run_id,omitempty"`
	ConfirmedAt   time.Time `json:"confirmed_at,omitzero"`
	Status        string    `json:"status,omitempty"`
	ResultEventID string    `json:"result_event_id,omitempty"`
	ResultSeq     uint64    `json:"result_seq_no,omitempty"`
}
