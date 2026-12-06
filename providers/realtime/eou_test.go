package realtime_test

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

func TestComposedVADRejectsRumbleHissAndIsolatedOnset(t *testing.T) {
	const rate = 24000
	tones := func(ms int, frequencies ...float64) []byte {
		data := make([]byte, 2*ms*rate/1000)
		for i := range len(data) / 2 {
			var v float64
			for _, hz := range frequencies {
				v += 7000 * math.Sin(2*math.Pi*hz*float64(i)/rate)
			}
			binary.LittleEndian.PutUint16(data[2*i:], uint16(int16(v)))
		}
		return data
	}
	click := make([]byte, 2*rate/100)
	binary.LittleEndian.PutUint16(click[120:], 32767)
	noise := slices.Concat(tones(600, 60, 120), tones(100, 6600, 7200), click,
		tones(10, 700, 1300), testWave(30, 0).Data)
	voice := tones(30, 700, 1300, 2300)
	semantic := false
	ctx, session, fixture := openVADHTTP(t, model.RealtimeOptions{
		Mode: model.Voice, ServerVAD: true,
		VAD: &model.VADConfig{SilenceDurationMS: 80, SemanticEOU: &semantic},
	}, func(int32) string { return "" })
	pcm := slices.Concat(noise, voice, testWave(80, 0).Data)
	for i := 0; i < len(pcm); i += 137 * 2 {
		sessionSend(t, ctx, session, model.RealtimeEvent{Kind: model.AudioChunk, Data: pcm[i:min(i+137*2, len(pcm))]})
	}
	verifyVADWAVs(t, ctx, session, fixture, pcm, rate, []sampleSpan{{len(noise) / 2, len(pcm) / 2}})
	_ = receiveUntil(t, ctx, session, model.UserTurnDiscarded, api.User)
}

func TestComposedVADAdaptsToSteadyBackgroundLevel(t *testing.T) {
	const rate = 24000
	for _, adapt := range []bool{true, false} {
		name := "fixed"
		if adapt {
			name = "adaptive"
		}
		t.Run(name, func(t *testing.T) {
			semantic := false
			ctx, session, fixture := openVADHTTP(t, model.RealtimeOptions{
				Mode: model.Voice, ServerVAD: true,
				VAD: &model.VADConfig{SilenceDurationMS: 80, AdaptiveNoiseFloor: &adapt, SemanticEOU: &semantic},
			}, func(int32) string { return "" })
			pcm := slices.Concat(testWave(2000, 1100).Data, testWave(30, 1700).Data,
				testWave(30, 13000).Data, testWave(80, 0).Data)
			sessionSend(t, ctx, session, model.RealtimeEvent{Kind: model.AudioChunk, Data: pcm})
			wanted := 2000
			if adapt {
				wanted += 30
			}
			verifyVADWAVs(t, ctx, session, fixture, pcm, rate, []sampleSpan{{wanted * rate / 1000, len(pcm) / 2}})
		})
	}
}

func TestComposedSemanticEOUHoldsAndKeepsOneSpokenTurn(t *testing.T) {
	for _, hesitation := range []string{"um...", "嗯…", "let me think.", "I need the dates and", "第一，"} {
		t.Run(hesitation, func(t *testing.T) {
			const full = "Could you send me the itinerary?"
			ctx, session, fixture := openVADHTTP(t, model.RealtimeOptions{
				Mode: model.Voice, ServerVAD: true, RequireTurnAck: true,
			}, func(n int32) string {
				if n == 1 {
					return hesitation
				}
				return full
			})
			sessionSend(t, ctx, session, testWave(30, 14000))
			start := receiveUntil(t, ctx, session, model.SpeechStart, api.User)
			sessionSend(t, ctx, session, testWave(180, 0))
			select {
			case <-fixture.wavs:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			stillThinking, cancel := context.WithTimeout(ctx, 60*time.Millisecond)
			defer cancel()
			if e, err := session.Receive(stillThinking); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("hesitation committed early: %+v, %v", e, err)
			}
			if fixture.chat.Load() != 0 {
				t.Fatal("LLM request arrived before semantic EOU")
			}
			sessionSend(t, ctx, session, testWave(30, 16000))
			sessionSend(t, ctx, session, testWave(180, 0))
			complete, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
			defer cancel()
			end := receiveUntil(t, complete, session, model.SpeechEnd, api.User)
			final := receiveUntil(t, complete, session, model.TranscriptFinal, api.User)
			if start.TurnID != end.TurnID || end.TurnID != final.TurnID || final.Text != full {
				t.Fatalf("expected one complete speech turn, got %+v, %+v, %+v", start, end, final)
			}
			if fixture.asr.Load() != 2 || fixture.chat.Load() != 0 {
				t.Fatalf("unexpected dispatch counts before ack, ASR %d, chat %d", fixture.asr.Load(), fixture.chat.Load())
			}
			if err := session.(model.RealtimeTurnAcknowledger).AcknowledgeUserTurn(ctx, final.TurnID); err != nil {
				t.Fatal(err)
			}
			_ = receiveUntil(t, ctx, session, model.AudioDone, api.Assistant)
		})
	}
}

func TestComposedSemanticEOUCommitsAfterBoundedSilence(t *testing.T) {
	ctx, session, fixture := openVADHTTP(t, model.RealtimeOptions{Mode: model.Voice, ServerVAD: true},
		func(int32) string { return "嗯..." })
	sessionSend(t, ctx, session, testWave(30, 14000))
	_ = receiveUntil(t, ctx, session, model.SpeechStart, api.User)
	sessionSend(t, ctx, session, testWave(180, 0))
	select {
	case <-fixture.wavs:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	sessionSend(t, ctx, session, testWave(900, 0))
	_ = receiveUntil(t, ctx, session, model.SpeechEnd, api.User)
	_ = receiveUntil(t, ctx, session, model.TranscriptFinal, api.User)
	if fixture.asr.Load() != 1 {
		t.Fatalf("ASR ran %d times for an unchanged utterance", fixture.asr.Load())
	}
}
