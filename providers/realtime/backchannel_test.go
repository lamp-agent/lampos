package realtime_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"github.com/lamp-agent/lampos/providers/realtime"
)

func TestIsBackchannelUtteranceBilingual(t *testing.T) {
	cases := []struct {
		text  string
		durMS int
		want  bool
	}{
		{"嗯", 220, true},
		{"嗯嗯。", 380, true},
		{"uh-huh", 400, true},
		{"uh huh", 360, true},
		{"mm-hmm!", 500, true},
		{"mhm", 300, true},
		{"hmm", 320, true},
		{"好", 280, false},
		{"好的", 350, false},
		{"可以", 350, false},
		{"ok", 400, false},
		{"okay", 420, false},
		{"yes", 350, false},
		{"sure", 350, false},
		{"嗯", 650, false},
		{"等等", 250, false},
		{"wait, stop", 300, false},
		{"不对，换个方案", 400, false},
		{"", 150, true},
	}
	for _, tc := range cases {
		if got := realtime.IsBackchannelUtterance(tc.text, tc.durMS); got != tc.want {
			t.Errorf("IsBackchannelUtterance(%q, %d) = %v, want %v", tc.text, tc.durMS, got, tc.want)
		}
	}
}

func TestComposedSpeculativeTranscriptFiresDuringHesitationHold(t *testing.T) {
	gotCh := make(chan string, 1)
	ctx, session, fixture := openVADHTTP(t, model.RealtimeOptions{
		Mode:      model.Voice,
		ServerVAD: true,
		OnSpeculativeTranscript: func(_ context.Context, partial string) {
			select {
			case gotCh <- partial:
			default:
			}
		},
	}, func(n int32) string {
		if n == 1 {
			return "上周二讨论的订单分片，嗯……"
		}
		return "上周二讨论的订单分片方案是什么？"
	})
	sessionSend(t, ctx, session, testWave(30, 14000))
	_ = receiveUntil(t, ctx, session, model.SpeechStart, api.User)
	sessionSend(t, ctx, session, testWave(180, 0))
	select {
	case <-fixture.wavs:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case partial := <-gotCh:
		if partial != "上周二讨论的订单分片，嗯……" {
			t.Fatalf("unexpected speculative partial: %q", partial)
		}
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("expected speculative partial transcript during hesitation hold")
	}
	sessionSend(t, ctx, session, testWave(30, 16000))
	sessionSend(t, ctx, session, testWave(180, 0))
	_ = receiveUntil(t, ctx, session, model.TranscriptFinal, api.User)
}

type funcTranscriber func(context.Context, []byte, int) (string, error)

func (f funcTranscriber) Transcribe(ctx context.Context, pcm []byte, rate int) (string, error) {
	return f(ctx, pcm, rate)
}

type funcChatStreamer func(context.Context, model.ChatRequest, func(model.ChatDelta) error) error

func (f funcChatStreamer) Stream(ctx context.Context, req model.ChatRequest, emit func(model.ChatDelta) error) error {
	return f(ctx, req, emit)
}

type funcSynthesizer func(context.Context, string, string, func([]byte) error) error

func (f funcSynthesizer) Synthesize(ctx context.Context, text, voice string, emit func([]byte) error) error {
	return f(ctx, text, voice, emit)
}

func TestComposedSmartBackchannelKeepsAssistantPlaying(t *testing.T) {
	for _, tc := range []struct {
		name           string
		secondReply    string
		expectCanceled bool
		wantChatCalls  int32
	}{
		{
			name:           "soft_backchannel_preserves_playback",
			secondReply:    "嗯嗯",
			expectCanceled: false,
			wantChatCalls:  1,
		},
		{
			name:           "explicit_interrupt_cancels_playback",
			secondReply:    "等等，换个方案",
			expectCanceled: true,
			wantChatCalls:  2,
		},
		{
			name:           "directive_confirmation_is_not_swallowed",
			secondReply:    "好的",
			expectCanceled: true,
			wantChatCalls:  2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var asrCalls, chatCalls, ttsCalls atomic.Int32
			ttsStarted := make(chan struct{}, 1)
			ttsCanceled := make(chan struct{}, 1)
			releaseTTS := make(chan struct{})
			var releaseOnce atomic.Bool

			asr := funcTranscriber(func(context.Context, []byte, int) (string, error) {
				if asrCalls.Add(1) == 1 {
					return "Explain PG17 sharding.", nil
				}
				return tc.secondReply, nil
			})
			chat := funcChatStreamer(func(_ context.Context, _ model.ChatRequest, emit func(model.ChatDelta) error) error {
				n := chatCalls.Add(1)
				if n == 1 {
					return emit(model.ChatDelta{Text: "First sentence explains sharding. ", FinishReason: "stop"})
				}
				return emit(model.ChatDelta{Text: "Switched plan.", FinishReason: "stop"})
			})
			tts := funcSynthesizer(func(ctx context.Context, _ string, _ string, emit func([]byte) error) error {
				n := ttsCalls.Add(1)
				if err := emit(testWave(20, 880).Data); err != nil {
					return err
				}
				if n == 1 {
					select {
					case ttsStarted <- struct{}{}:
					default:
					}
					select {
					case <-ctx.Done():
						select {
						case ttsCanceled <- struct{}{}:
						default:
						}
						return ctx.Err()
					case <-releaseTTS:
					}
				}
				return nil
			})

			provider, err := realtime.NewComposed(asr, chat, tts, "alloy")
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			smart := true
			semantic := false
			session, err := provider.Open(ctx, model.RealtimeOptions{
				Mode:      model.Voice,
				ServerVAD: true,
				VAD:       &model.VADConfig{SilenceDurationMS: 80, SemanticEOU: &semantic, SmartBackchannel: &smart},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if releaseOnce.CompareAndSwap(false, true) {
					close(releaseTTS)
				}
				_ = session.Close()
			}()

			// Start Turn 1 and wait until assistant synthesis is actively in-flight.
			sessionSend(t, ctx, session, testWave(30, 14000))
			_ = receiveUntil(t, ctx, session, model.SpeechStart, api.User)
			sessionSend(t, ctx, session, testWave(80, 0))
			_ = receiveUntil(t, ctx, session, model.TranscriptFinal, api.User)
			select {
			case <-ttsStarted:
			case <-ctx.Done():
				t.Fatal("timed out waiting for Turn 1 TTS playback start")
			}

			// Feed 50 ms of overlapping speech (>= 40 ms active onset, <= 550 ms backchannel window).
			sessionSend(t, ctx, session, testWave(50, 14000))
			sessionSend(t, ctx, session, testWave(80, 0))

			if !tc.expectCanceled {
				_ = receiveUntil(t, ctx, session, model.UserTurnDiscarded, api.User)
				select {
				case <-ttsCanceled:
					t.Fatal("soft backchannel unexpectedly canceled active assistant playback")
				default:
				}
				if releaseOnce.CompareAndSwap(false, true) {
					close(releaseTTS)
				}
				_ = receiveUntil(t, ctx, session, model.AudioDone, api.Assistant)
			} else {
				select {
				case <-ttsCanceled:
				case <-time.After(1500 * time.Millisecond):
					t.Fatal("explicit interruption did not cancel active assistant playback")
				}
				final := receiveUntil(t, ctx, session, model.TranscriptFinal, api.User)
				if final.Text != tc.secondReply {
					t.Fatalf("unexpected Turn 2 transcript: %q, want %q", final.Text, tc.secondReply)
				}
				_ = receiveUntil(t, ctx, session, model.AudioDone, api.Assistant)
			}

			if got := chatCalls.Load(); got != tc.wantChatCalls {
				t.Fatalf("chat calls = %d, want %d", got, tc.wantChatCalls)
			}
		})
	}
}
