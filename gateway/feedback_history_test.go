package gateway

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

func TestFeedbackHistoryRequiresCommittedPersonalReceipt(t *testing.T) {
	const id = "ae460915-c41e-4425-b62c-accf24b45d14"
	const receipt = `{"lamp_eval_agent":{"system_prompt":"private blueprint"},"lamp_feedback_run_id":"` + id + `","lamp_eval_origin_seq":7}`
	base := harness.SessionEvent{ID: "answer", SessionID: "here", Seq: 8, Role: api.Assistant, Modality: api.Text, Text: "same answer", Tool: json.RawMessage(receipt)}
	project := func(e harness.SessionEvent) eventInfo {
		t.Helper()
		v := publicEvents([]harness.SessionEvent{e})[0]
		b, err := json.Marshal(v)
		if err != nil || bytes.Contains(b, []byte("private blueprint")) || bytes.Contains(b, []byte("lamp_feedback")) || v.Tool != nil {
			t.Fatal("private answer metadata in public history")
		}
		return v
	}
	if project(base).RunID != id {
		t.Fatal("personal answer lost its producing run")
	}
	for name, change := range map[string]func(*harness.SessionEvent){
		"branch":         func(e *harness.SessionEvent) { e.SourceSessionID = "parent" },
		"old":            func(e *harness.SessionEvent) { e.Tool = nil },
		"legacy":         func(e *harness.SessionEvent) { e.Tool = json.RawMessage(`{"lamp_eval_origin_seq":7}`) },
		"origin":         func(e *harness.SessionEvent) { e.Seq = 7 },
		"external":       func(e *harness.SessionEvent) { e.ExternalMessageID = "im" },
		"participant":    func(e *harness.SessionEvent) { e.Participant = &api.Participant{} },
		"bot":            func(e *harness.SessionEvent) { e.BotHopCount = 1 },
		"voice":          func(e *harness.SessionEvent) { e.Call = &harness.CallTurn{} },
		"video":          func(e *harness.SessionEvent) { e.Modality = api.VideoCall },
		"steer":          func(e *harness.SessionEvent) { e.Subtype = "STEER" },
		"invalid":        func(e *harness.SessionEvent) { e.Tool = bytes.Replace(e.Tool, []byte(id), []byte("not-a-run"), 1) },
		"missing origin": func(e *harness.SessionEvent) { e.Tool = json.RawMessage(`{"lamp_feedback_run_id":"` + id + `"}`) },
		"scheduled": func(e *harness.SessionEvent) {
			e.Tool = json.RawMessage(receipt[:len(receipt)-1] + `,"lamp_eval_proactive":true}`)
		},
		"pulse": func(e *harness.SessionEvent) {
			e.Tool = json.RawMessage(receipt[:len(receipt)-1] + `,"lamp_personal_pulse":true}`)
		},
	} {
		other := base
		change(&other)
		if v := project(other); v.RunID != "" || (name == "pulse" && !v.PersonalPulse) {
			t.Errorf("bad %s projection", name)
		}
	}
}
