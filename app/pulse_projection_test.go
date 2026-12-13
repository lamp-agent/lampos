package app

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestPulseInboxUsesCommittedTextOnly(t *testing.T) {
	const answer = "New report <order id=\"abc\"/> ![thumbnail](https://example.invalid/preview)"
	raw, err := json.Marshal(map[string]any{
		"role": "assistant", "modality": "TEXT", "personal_pulse": true,
		"text": answer, "step": 1, "event_id": "final", "tool": map[string]string{"private": "hidden"},
		"media": []string{"hidden"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var src fields
	if err := json.Unmarshal(raw, &src); err != nil {
		t.Fatal(err)
	}
	out := displayHistory(src)
	var text string
	if json.Unmarshal(out["text"], &text) != nil || text != answer || string(out["personal_pulse"]) != "true" || out["tool"] != nil || out["media"] != nil {
		t.Fatal("inbox item leaked metadata or lost its plain text")
	}
	cp := checkpoint{}
	events, changed, err := project(neutralEvent{Seq: 1, Session: "primary", Run: "r1", Type: "agent.run.completed", Data: raw}, &cp)
	if err != nil || !changed || len(events) != 1 || events[0].Type != "ui.run.completed" || len(cp.Pending) != 0 || len(cp.Lexer) != 0 {
		t.Fatalf("unexpected rich projection %+v: %v", events, err)
	}
	if data := string(events[0].Data); strings.Contains(data, "report") || !strings.Contains(data, `"personal_pulse":true`) {
		t.Fatal("stream must carry only the committed reference")
	}
	delete(src, "personal_pulse")
	if displayHistory(src)["text"] != nil {
		t.Fatal("ordinary assistant history changed")
	}
}
