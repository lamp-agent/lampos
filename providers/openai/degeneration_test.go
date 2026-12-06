package openai

import (
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

func TestRealtimeTranscriptBreakerTracksAssistantContentParts(t *testing.T) {
	var s realtimeSession
	feed := func(item, text string) error {
		return s.handle(upstreamEvent{Type: "response.output_text.delta", ResponseID: "generation", ItemID: item, Delta: text})
	}
	if err := feed("one", strings.Repeat(" ", 600)); err != nil {
		t.Fatal(err)
	}
	if err := feed("two", strings.Repeat(" ", 600)); err != nil {
		t.Fatal(err)
	}
	if err := feed("one", strings.Repeat(" ", 600)); !errors.Is(err, boundary.ErrDegenerateOutput) {
		t.Fatal(err)
	}
	if len(s.ready) != 2 || s.ready[0].Kind != model.TranscriptDelta {
		t.Fatal("degenerate frame released")
	}
}

func TestRealtimeToolStreamEndsBeforeCompletedCall(t *testing.T) {
	var s realtimeSession
	part := upstreamEvent{Type: "response.function_call_arguments.delta", ResponseID: "generation", ItemID: "one", Delta: strings.Repeat(" ", 600)}
	if err := s.handle(part); err != nil {
		t.Fatal(err)
	}
	other := part
	other.ItemID = "two"
	if err := s.handle(other); err != nil {
		t.Fatal(err)
	}
	if err := s.handle(part); !errors.Is(err, boundary.ErrDegenerateOutput) || len(s.ready) != 0 {
		t.Fatal(err)
	}
}
