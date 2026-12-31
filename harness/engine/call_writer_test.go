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

func TestCallWriterOnlyCutsMatchingPacedAudio(t *testing.T) {
	for _, tc := range []struct {
		name           string
		kind           providers.MediaKind
		target         string
		paced, wantCut bool
		sendErr        error
	}{
		{"chunk", providers.AudioChunk, "turn", true, true, nil},
		{"padded final packet", providers.AudioDone, "turn", true, true, nil},
		{"unrelated item", providers.AudioChunk, "other", true, false, nil},
		{"socket write", providers.AudioChunk, "turn", false, false, nil},
		{"transcript", providers.TranscriptFinal, "turn", true, false, nil},
		{"transport failure", providers.AudioChunk, "turn", true, true, api.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newCallWriter()
			w.interruptible = tc.paced
			if err := w.push(providers.RealtimeEvent{Kind: tc.kind, TurnID: "turn"}); err != nil {
				t.Fatal(err)
			}
			var cleared bool
			err := w.run(t.Context(), func(write context.Context, e providers.RealtimeEvent) error {
				if e.Kind == providers.AudioClear {
					cleared = true
					return write.Err()
				}
				if err := w.push(providers.RealtimeEvent{Kind: providers.AudioClear, TurnID: tc.target}); err != nil {
					t.Fatal(err)
				}
				w.finish()
				if (write.Err() == context.Canceled) != tc.wantCut {
					t.Fatal("incorrectly scoped cancellation")
				}
				if tc.sendErr != nil {
					return tc.sendErr
				}
				return write.Err()
			})
			if err != tc.sendErr || cleared != (tc.sendErr == nil) || w.cut != nil {
				t.Fatalf("error=%v clear=%t", err, cleared)
			}
		})
	}
}
