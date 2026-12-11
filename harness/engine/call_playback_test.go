package engine

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

func TestNoiseTurnsReleaseRoomStateWithoutClearingNewSpeech(t *testing.T) {
	r := callRoom{up: newCallWriter(), down: newCallWriter(), work: make(chan callWork, 64), mode: providers.Voice, playback: newCallPlayback(providers.RealtimeOptions{}), userModes: map[string]providers.CallMode{}, userFinals: map[string][32]byte{}}
	push := func(k providers.MediaKind, id, msg string) {
		t.Helper()
		if err := r.provider(providers.RealtimeEvent{Kind: k, TurnID: id, Role: api.User, Text: msg}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 12 {
		id := "noise" + strconv.Itoa(i)
		push(providers.SpeechStart, id, "")
		push(providers.SpeechEnd, id, "")
		if i%2 == 0 {
			push(providers.TranscriptFinal, id, "   ")
		} else {
			push(providers.UserTurnDiscarded, id, "")
		}
		if r.waitingReply || r.userSpeaking || len(r.userModes) != 0 || len(r.userFinals) != 0 {
			t.Fatal("discarded speech retained", i)
		}
	}
	push(providers.SpeechStart, "real", "")
	push(providers.UserTurnDiscarded, "noise11", "")
	if !r.userSpeaking {
		t.Fatal("older discarded ASR cleared new speech")
	}
	push(providers.SpeechEnd, "real", "")
	push(providers.TranscriptFinal, "real", "hello")
	close(r.work)
	n := 0
	for item := range r.work {
		if item.event.Kind == providers.TranscriptFinal {
			n++
			if item.event.Text != "hello" {
				t.Fatal(item)
			}
		}
	}
	if n != 1 || len(r.userModes) != 0 || len(r.userFinals) != 1 {
		t.Fatalf("finals %d, pending %d", n, len(r.userModes))
	}
}

func TestCallControlPrecedesBufferedAudioAndPreservesStopOrder(t *testing.T) {
	w := newCallWriter()
	for _, e := range []providers.RealtimeEvent{
		{Kind: providers.AudioChunk, TurnID: "old", Data: []byte{0, 0}},
		{Kind: providers.AudioChunk, TurnID: "next", Data: []byte{0, 0}},
		{Kind: providers.AudioClear, TurnID: "old"},
		{Kind: providers.Interrupt, TurnID: "old", CancelOnly: true},
		{Kind: providers.Interrupt, TurnID: "old", Offset: 300 * time.Millisecond},
	} {
		if err := w.push(e); err != nil {
			t.Fatal(err)
		}
	}
	w.finish()
	var written []providers.RealtimeEvent
	err := w.run(context.Background(), func(_ context.Context, e providers.RealtimeEvent) error { written = append(written, e); return nil })
	if err != nil || len(written) != 4 || written[0].Kind != providers.AudioClear || !written[1].CancelOnly || written[2].Offset != 300*time.Millisecond || written[3].TurnID != "next" {
		t.Fatal(written, err)
	}
}

type recordedPeer struct {
	testStream
	out chan providers.RealtimeEvent
}

func newRecordedPeer() *recordedPeer {
	return &recordedPeer{testStream: testStream{events: make(chan providers.RealtimeEvent, 20)}, out: make(chan providers.RealtimeEvent, 30)}
}

func (p *recordedPeer) Send(ctx context.Context, e providers.RealtimeEvent) error {
	select {
	case p.out <- e:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *recordedPeer) next(t *testing.T, ctx context.Context, kind providers.MediaKind) providers.RealtimeEvent {
	t.Helper()
	for {
		e := awaitAdmissionTest(t, ctx, p.out)
		if e.Kind == kind {
			return e
		}
	}
}

func TestDuplexBargeInCommitsThirtyPercentOnceWhileToolRuns(t *testing.T) {
	for _, trigger := range []string{"server VAD", "server audio clear", "client barge-in", "disconnect"} {
		t.Run(trigger, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			client, model := newRecordedPeer(), newRecordedPeer()
			started := make(chan struct{})
			release := make(chan struct{})
			f := &fixtures{invoke: func(ctx context.Context, _ providers.ToolCall) (json.RawMessage, error) {
				close(started)
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-release:
					return json.RawMessage(`{"ok":true}`), nil
				}
			}}
			p := DefaultPrimaryProfile()
			p.ToolNames = []string{"inspect"}
			h, s := setup(t, Config{Primary: p, Tools: f, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
				return providers.Loopback{}, nil
			}, Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
				return &realtimeFixture{stream: model}, nil
			}})
			req := CallRequest{Owner: s.Owner, SessionID: s.ID, CallID: uuid(), Mode: providers.Voice, SyncCallContext: true, Options: providers.RealtimeOptions{PlaybackACK: true}}
			result := make(chan error, 1)
			go func() { result <- (StreamDriver{h}).Run(ctx, req, client) }()
			op := call("slow", "inspect", "{}")
			model.events <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &op}
			awaitAdmissionTest(t, ctx, started)
			client.events <- providers.RealtimeEvent{Kind: providers.SetMode, Mode: providers.Video}
			model.next(t, ctx, providers.SetMode)
			item := providers.RealtimeEvent{Role: api.Assistant, TurnID: "item", ResponseID: "response", Text: "一二三四五六七八九十"}
			item.Kind = providers.TranscriptDelta
			model.events <- item
			client.next(t, ctx, providers.TranscriptDelta)
			latency := time.Duration(0)
			model.events <- providers.RealtimeEvent{Kind: providers.AudioChunk, Role: api.Assistant, TurnID: "item", ResponseID: "response", Data: make([]byte, 48000), TTFA: &latency}
			client.next(t, ctx, providers.AudioChunk)
			model.events <- providers.RealtimeEvent{Kind: providers.AudioDone, Role: api.Assistant, TurnID: "item"}
			item.Kind = providers.TranscriptFinal
			model.events <- item
			client.next(t, ctx, providers.AudioDone)
			played := 300 * time.Millisecond
			progress := played
			if trigger == "server VAD" {
				progress = 200 * time.Millisecond
			}
			client.events <- providers.RealtimeEvent{Kind: providers.PlaybackAck, TurnID: "item", Offset: progress}
			client.events <- providers.RealtimeEvent{Kind: providers.AudioChunk, Data: []byte{0, 0}}
			model.next(t, ctx, providers.AudioChunk)
			switch trigger {
			case "server VAD":
				model.events <- providers.RealtimeEvent{Kind: providers.SpeechStart, TurnID: "user"}
				clear := client.next(t, ctx, providers.AudioClear)
				first := model.next(t, ctx, providers.Interrupt)
				if clear.TurnID != "item" || !first.CancelOnly || first.TurnID != "item" {
					t.Fatal(clear, first)
				}
				client.events <- providers.RealtimeEvent{Kind: providers.Interrupt, TurnID: "item", Offset: played}
			case "server audio clear":
				model.events <- providers.RealtimeEvent{Kind: providers.AudioClear, TurnID: "item"}
				client.next(t, ctx, providers.AudioClear)
				client.events <- providers.RealtimeEvent{Kind: providers.Interrupt, TurnID: "item", Offset: played}
			case "client barge-in":
				client.events <- providers.RealtimeEvent{Kind: providers.Interrupt, TurnID: "item", Offset: played}
				client.next(t, ctx, providers.AudioClear)
			case "disconnect":
				close(client.events)
			}
			if trigger != "disconnect" {
				stop := model.next(t, ctx, providers.Interrupt)
				if stop.CancelOnly || stop.Offset != played || stop.TurnID != "item" || stop.Text != "一二三 [interrupted]" {
					t.Fatal(stop)
				}
				final := client.next(t, ctx, providers.TranscriptFinal)
				if final.Text != stop.Text {
					t.Fatal(final)
				}
				model.events <- item // canceled response sent a late, full transcript
				close(release)
				model.next(t, ctx, providers.ToolResultSubmit)
				close(model.events)
			}
			if err := awaitAdmissionTest(t, ctx, result); err != nil {
				t.Fatal(err)
			}
			window, err := h.cfg.Store.Recall(ctx, s.Owner, s.ID)
			if err != nil {
				t.Fatal(err)
			}
			turns := 0
			for _, e := range window.Events {
				if e.Call != nil && e.Role == api.Assistant {
					turns++
					if e.Text != "一二三 [interrupted]" || e.Modality != api.VideoCall || e.Call.TTFAMs == nil || *e.Call.TTFAMs != 0 {
						t.Fatal(e)
					}
				}
			}
			if turns != 1 {
				t.Fatalf("got %d final assistant turns: %+v", turns, window)
			}
		})
	}
}
