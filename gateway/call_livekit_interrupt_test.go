package gateway

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/calls"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/realtime"
)

// One model chunk can hold seconds of audio. Both VAD and manual
// interruption must be able to cancel a single blocked, paced Send.
func TestLiveKitInterruptDuringBlockedPlayout(t *testing.T) {
	for _, trigger := range []string{"manual", "server-vad"} {
		t.Run(trigger, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			const address = "wss://sfu.example.test"
			s, wire, model, _ := newLiveKitFixture(t, address, testRoomSigner(t, address, "test", strings.Repeat("k", 32)))
			s.liveKitCalls.Close()
			slow := &blockedLiveKitOutput{testLiveKitWire: wire, started: make(chan struct{})}
			s.liveKitCalls = calls.NewBridge(t.Context(), func(context.Context, string, string, string) (realtime.LiveKitMediaTransport, error) {
				return slow, nil
			})
			handler := s.handler(func() bool { return true })
			requestAPI(t, handler, "POST", "/v1/realtime/calls", "person", `{"mode":"VOICE_ONLY","transport":"livekit","sync_call_context":false}`, "", 201)
			send := func(raw string) { wire.in <- realtime.LiveKitPacket{Data: []byte(raw)} }
			send(`{"type":"client.ready"}`)
			wire.next(t, ctx, "call.ready")
			play := func(turn string, n int) {
				model.in <- providers.RealtimeEvent{Kind: providers.AudioChunk, Role: api.Assistant, TurnID: turn, Data: bytes.Repeat([]byte{32, 0}, n*calls.LiveKitPCMFrame/2)}
			}
			play("first", 200)
			wire.next(t, ctx, providers.AudioChunk)
			select {
			case <-slow.started:
			case <-ctx.Done():
				t.Fatal("audio write did not start")
			}
			const cut = `{"type":"client.barge_in","turn_id":"first","played_audio_ms":0}`
			started := time.Now()
			if trigger == "manual" {
				send(cut)
			} else {
				model.in <- providers.RealtimeEvent{Kind: providers.SpeechStart, Role: api.User, TurnID: "new-user"}
			}
			fast, finish := context.WithTimeout(ctx, time.Second)
			defer finish()
			if f := wire.next(t, fast, providers.AudioClear); f.TurnID != "first" {
				t.Fatal("cleared wrong turn")
			}
			t.Logf("clear received after %s while a 4 s chunk was blocked", time.Since(started))
			if trigger == "server-vad" {
				send(cut)
			}
			wire.next(t, ctx, providers.TranscriptFinal)
			// Unknown playback references must never arm a cut for a future turn.
			send(`{"type":"client.barge_in","turn_id":"next","played_audio_ms":0}`)
			send(`{"type":"audio.commit"}`)
			waitCallEvent(t, ctx, model, providers.CommitAudio)
			play("next", 1)
			if f := wire.next(t, ctx, providers.AudioChunk); f.TurnID != "next" || f.OffsetMS != 20 {
				t.Fatal("next turn marker lost")
			}
			select {
			case <-wire.pcm:
			case <-ctx.Done():
				t.Fatal("following turn did not play")
			}
		})
	}
}

type blockedLiveKitOutput struct {
	*testLiveKitWire
	started chan struct{}
}

func (w *blockedLiveKitOutput) PublishAudio(ctx context.Context, pcm []byte, at time.Time) error {
	select {
	case <-w.started:
		return w.testLiveKitWire.PublishAudio(ctx, pcm, at)
	default:
		close(w.started)
		<-ctx.Done()
		return ctx.Err()
	}
}
