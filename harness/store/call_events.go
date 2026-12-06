package store

import (
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

func finalCallEvent(e harness.SessionEvent) bool {
	return e.Call != nil && (e.Modality == api.AudioCall || e.Modality == api.VideoCall)
}

type callTiming struct {
	TTFAMs *int64 `json:"ttfa_ms,omitempty"`
}

func callTimingJSON(c *harness.CallTurn) any {
	if c == nil || c.TTFAMs == nil {
		return nil
	}
	raw, _ := json.Marshal(callTiming{c.TTFAMs})
	return string(raw)
}

// The notification points to the authorized historical event. It contains no
// audio, image bytes, transcript text, object keys or signed retrieval URLs.
func callNotification(e harness.SessionEvent) RunEvent {
	raw, _ := json.Marshal(struct {
		ID       string       `json:"event_id"`
		Seq      uint64       `json:"seq_no"`
		CallID   string       `json:"call_id"`
		TurnID   string       `json:"turn_id"`
		Role     api.Role     `json:"role"`
		Modality api.Modality `json:"modality"`
	}{e.ID, e.Seq, e.Call.CallID, e.Call.TurnID, e.Role, e.Modality})
	return RunEvent{Type: "session.call_turn", Data: raw}
}
