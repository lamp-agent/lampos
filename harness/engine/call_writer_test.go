package engine

import (
	"context"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

func TestCallWriterCoalescesOnlyCompatibleFragments(t *testing.T) {
	w := newCallWriter()
	delta := providers.RealtimeEvent{Kind: providers.TranscriptDelta, TurnID: "turn", Role: api.Assistant, Text: "x"}
	for range 1000 {
		if err := w.push(delta); err != nil {
			t.Fatal(err)
		}
	}
	delta.Sequence = 1
	if err := w.push(delta); err != nil {
		t.Fatal(err)
	}
	delta.Sequence = 0
	delta.Role = api.User
	if err := w.push(delta); err != nil {
		t.Fatal(err)
	}
	if w.count != 3 || w.bytes != 1002 || w.at(0).Text != strings.Repeat("x", 1000) {
		t.Fatal("fragment order or accounting")
	}
	w.finish()
	if err := w.run(t.Context(), func(context.Context, providers.RealtimeEvent) error { return nil }); err != nil || w.bytes != 0 {
		t.Fatal(err, w.bytes)
	}
}

func TestCallWriterOverflowAndClear(t *testing.T) {
	w := newCallWriter()
	chunk := providers.RealtimeEvent{Kind: providers.AudioChunk, TurnID: "old", Data: []byte{1, 2}}
	for range 256 {
		if err := w.push(chunk); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.push(chunk); err == nil {
		t.Fatal("accepted over capacity")
	}
	if err := w.push(providers.RealtimeEvent{Kind: providers.AudioClear, TurnID: "old"}); err != nil || w.count != 1 || w.bytes != 0 {
		t.Fatal("clear", err, w.count, w.bytes)
	}
	if err := w.push(providers.RealtimeEvent{Kind: providers.TranscriptDelta, Text: strings.Repeat("x", (16<<20)+1)}); err == nil {
		t.Fatal("unbounded transcript")
	}
}
