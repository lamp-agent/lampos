package openai

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/providers/internal/model"
)

func TestInterruptedResponseCannotPublishToolOrFinalTranscript(t *testing.T) {
	s := &realtimeSession{finals: make(map[string][]model.RealtimeEvent), toolBatches: make(map[string]map[string]bool)}
	frames := []string{
		`{"type":"response.output_audio_transcript.done","response_id":"r","item_id":"a","transcript":"never played"}`,
		`{"type":"response.function_call_arguments.done","response_id":"r","call_id":"c","name":"lookup","arguments":"{}"}`,
		`{"type":"response.done","response":{"id":"r","status":"cancelled","output":[{"type":"function_call","status":"incomplete","call_id":"c","name":"lookup"}]}}`,
	}
	for _, frame := range frames {
		var event upstreamEvent
		if err := json.Unmarshal([]byte(frame), &event); err != nil {
			t.Fatal(err)
		}
		if err := s.handle(event); err != nil {
			t.Fatal(err)
		}
	}
	if len(s.ready) != 1 || s.ready[0].Kind != model.Interrupt || len(s.toolBatches) != 0 || len(s.finals) != 0 {
		t.Fatalf("cancelled response produced side effects: %+v", s.ready)
	}
}

func TestNativeMissingTranscriptionDiscardsOnlyItsItem(t *testing.T) {
	s := &realtimeSession{}
	for _, frame := range []string{
		`{"type":"conversation.item.input_audio_transcription.completed","item_id":"empty","transcript":" "}`,
		`{"type":"conversation.item.input_audio_transcription.failed","item_id":"failed","error":{"code":"transcription_error"}}`,
		`{"type":"conversation.item.input_audio_transcription.completed","item_id":"next","transcript":"still connected"}`,
	} {
		var event upstreamEvent
		if err := json.Unmarshal([]byte(frame), &event); err != nil {
			t.Fatal(err)
		}
		if err := s.handle(event); err != nil {
			t.Fatal(err)
		}
	}
	if len(s.ready) != 3 || s.ready[0].Kind != model.UserTurnDiscarded || s.ready[0].TurnID != "empty" ||
		s.ready[1].Kind != model.UserTurnDiscarded || s.ready[1].TurnID != "failed" ||
		s.ready[2].Kind != model.TranscriptFinal || s.ready[2].Text != "still connected" {
		t.Fatalf("wrong transcription outcomes: %+v", s.ready)
	}
}

func TestCompletedRealtimeResponseIdentity(t *testing.T) {
	s := &realtimeSession{toolBatches: make(map[string]map[string]bool)}
	const first = `{"id":"r","status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"first"}]}]}`
	const reordered = `{"output":[{"content":[{"text":"first","type":"output_text"}],"type":"message"}],"status":"completed","id":"r"}`
	for _, payload := range []string{first, reordered} {
		if err := s.finishResponse(json.RawMessage(payload)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.finishResponse(json.RawMessage(strings.ReplaceAll(first, "first", "different"))); err == nil {
		t.Fatal("changed content under the same response ID was accepted")
	}
	s.rememberOutput(outputKey{0, "used"}, "old-output", "old-intent")
	err := s.finishResponse(json.RawMessage(`{"id":"new","status":"completed","output":[{"type":"function_call","call_id":"used","name":"lookup","arguments":"{}"}]}`))
	if err == nil || len(s.toolBatches) != 0 || len(s.completed) != 1 {
		t.Fatalf("distinct response reused a submitted live call: %v", err)
	}
}

func TestBoundedRealtimeResponseReceipts(t *testing.T) {
	s := &realtimeSession{}
	response := func(i int) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":"%d","status":"completed"}`, i))
	}
	for i := range maxCompletedResponses {
		if err := s.finishResponse(response(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.finishResponse(response(maxCompletedResponses)); err == nil {
		t.Fatal("completed response receipts grew beyond the session limit")
	}
	if err := s.finishResponse(response(0)); err != nil || len(s.completed) != maxCompletedResponses {
		t.Fatalf("lost the first response's receipt: %v", err)
	}
}
