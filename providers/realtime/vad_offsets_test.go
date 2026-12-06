package realtime_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"github.com/lamp-agent/lampos/providers/openai"
)

type vadHTTP struct {
	wavs      chan []byte
	asr, chat atomic.Int32
	tts       atomic.Int32
}

func openVADHTTP(t *testing.T, opts model.RealtimeOptions, transcript func(int32) string) (context.Context, model.RealtimeSession, *vadHTTP) {
	t.Helper()
	f := &vadHTTP{wavs: make(chan []byte, 16)}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/audio/transcriptions", func(w http.ResponseWriter, r *http.Request) {
		file, _, err := r.FormFile("file")
		if err != nil {
			t.Error(err)
			http.Error(w, "invalid WAV", http.StatusBadRequest)
			return
		}
		defer r.MultipartForm.RemoveAll()
		defer file.Close()
		wav, err := io.ReadAll(file)
		if err != nil {
			t.Error(err)
			return
		}
		f.wavs <- wav
		_ = json.NewEncoder(w).Encode(map[string]string{"text": transcript(f.asr.Add(1))})
	})
	mux.HandleFunc("POST /v1/chat/completions", func(w http.ResponseWriter, _ *http.Request) {
		f.chat.Add(1)
		chatChunk(w, "Ready.")
		chatDone(w)
	})
	mux.HandleFunc("POST /v1/audio/speech", func(w http.ResponseWriter, _ *http.Request) {
		f.tts.Add(1)
		w.Header().Set("Content-Type", "audio/pcm")
		_, _ = w.Write([]byte{1, 2})
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	ep := func(protocol string) providers.Endpoint {
		return providers.Endpoint{BaseURL: server.URL + "/v1", Protocol: protocol, Model: "vad-test", Timeout: 4 * time.Second, MaxConcurrency: 1}
	}
	chat, err := openai.New(ep("openai-chat"), server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	config := providers.Config{Endpoints: map[string]providers.Endpoint{
		"stt": ep("openai-asr"), "chat": ep("openai-chat"), "tts": ep("openai-tts"),
		"call": {Protocol: "composed_sts", ASR: "stt", Chat: "chat", TTS: "tts", Timeout: 5 * time.Second, MaxConcurrency: 1},
	}}
	routes, err := providers.NewRealtimeEndpoints(config, map[string]providers.ChatProvider{"chat": chat}, server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	s, err := routes["call"].Open(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return ctx, s, f
}

type sampleSpan struct{ start, end int }

func verifyVADWAVs(t *testing.T, ctx context.Context, s model.RealtimeSession, f *vadHTTP, pcm []byte, rate int, spans []sampleSpan) {
	t.Helper()
	seen := make(map[string]bool)
	for _, span := range spans {
		start := receiveUntil(t, ctx, s, model.SpeechStart, api.User)
		end := receiveUntil(t, ctx, s, model.SpeechEnd, api.User)
		if start.TurnID == "" || start.TurnID != end.TurnID || seen[start.TurnID] {
			t.Fatalf("invalid speech turn IDs %q, %q", start.TurnID, end.TurnID)
		}
		seen[start.TurnID] = true
		offset := func(sample int) time.Duration { return time.Duration(sample) * time.Second / time.Duration(rate) }
		if start.Offset != offset(span.start) || end.Offset != offset(span.end) {
			t.Fatalf("boundaries for %s: got [%v,%v), want [%v,%v)", start.TurnID, start.Offset, end.Offset, offset(span.start), offset(span.end))
		}
		select {
		case wav := <-f.wavs:
			want := pcm[2*span.start : 2*span.end]
			if len(wav) < 44 || string(wav[:4]) != "RIFF" || string(wav[8:12]) != "WAVE" ||
				binary.LittleEndian.Uint32(wav[24:28]) != uint32(rate) || binary.LittleEndian.Uint32(wav[40:44]) != uint32(len(want)) ||
				!bytes.Equal(wav[44:], want) {
				t.Fatalf("ASR WAV for %s differs from the input samples [%d,%d); received %d bytes including header", start.TurnID, span.start, span.end, len(wav))
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func TestComposedVADCallOffsetsMatchASRWAVs(t *testing.T) {
	for _, tc := range []struct {
		name            string
		gapMS, fragment int
	}{
		{"two turns in one packet", 500, 0},
		{"prefix and partial windows across packets", 650, 173},
	} {
		t.Run(tc.name, func(t *testing.T) {
			semantic := false
			ctx, s, f := openVADHTTP(t, model.RealtimeOptions{Mode: model.Voice, ServerVAD: true,
				VAD: &model.VADConfig{PrefixPaddingMS: 120, SemanticEOU: &semantic}}, func(int32) string { return "" })
			// Retain the final 120 ms of pre-speech PCM, then end after 500 ms
			// of quiet. Small nonzero levels distinguish the two silent regions.
			rate := 24000
			samples := rate / 1000
			pcm := slices.Concat(testWave(180, 41).Data, testWave(20, 13000).Data, testWave(tc.gapMS, 51).Data,
				testWave(20, 17000).Data, testWave(1, 19000).Data[:14])
			step := len(pcm)
			if tc.fragment != 0 {
				step = tc.fragment * 2
			}
			for i := 0; i < len(pcm); i += step {
				sessionSend(t, ctx, s, model.RealtimeEvent{Kind: model.AudioChunk, Data: pcm[i:min(i+step, len(pcm))]})
			}
			sessionSend(t, ctx, s, model.RealtimeEvent{Kind: model.CommitAudio})
			secondStartMS := 200 + tc.gapMS - min(120, tc.gapMS-500)
			verifyVADWAVs(t, ctx, s, f, pcm, rate, []sampleSpan{
				{60 * samples, 700 * samples},
				{secondStartMS * samples, len(pcm) / 2},
			})
		})
	}
}

func TestComposedManualCommitCallOffsetsFollowNegotiatedSampleRate(t *testing.T) {
	const rate = 11025
	ctx, s, f := openVADHTTP(t, model.RealtimeOptions{Mode: model.Voice, AudioIn: model.MediaFormat{SampleRateHz: rate}}, func(int32) string { return "" })
	pcm := testWave(6, 7000).Data[:244]
	commit := model.RealtimeEvent{Kind: model.CommitAudio}
	sessionSend(t, ctx, s, commit)
	sessionSend(t, ctx, s, model.RealtimeEvent{Kind: model.AudioChunk, Data: pcm[:6]})
	sessionSend(t, ctx, s, model.RealtimeEvent{Kind: model.AudioChunk, Data: pcm[6:240]})
	sessionSend(t, ctx, s, commit)
	sessionSend(t, ctx, s, commit)
	sessionSend(t, ctx, s, model.RealtimeEvent{Kind: model.AudioChunk, Data: pcm[240:]})
	sessionSend(t, ctx, s, commit)
	verifyVADWAVs(t, ctx, s, f, pcm, rate, []sampleSpan{{0, 120}, {120, 122}})
}

func TestComposedEmptyASRDiscardsEachTurnBeforeValidSpeech(t *testing.T) {
	ctx, s, f := openVADHTTP(t, model.RealtimeOptions{Mode: model.Voice, ServerVAD: true, RequireTurnAck: true}, func(n int32) string {
		if n <= 12 {
			return "   "
		}
		return "recognized"
	})
	pcm := slices.Concat(testWave(20, 15000).Data, testWave(500, 0).Data)
	seen := make(map[string]bool)
	for i := 0; i < 13; i++ {
		sessionSend(t, ctx, s, model.RealtimeEvent{Kind: model.AudioChunk, Data: pcm})
		start := receiveUntil(t, ctx, s, model.SpeechStart, api.User)
		end := receiveUntil(t, ctx, s, model.SpeechEnd, api.User)
		result, err := s.Receive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if start.TurnID == "" || seen[start.TurnID] || end.TurnID != start.TurnID || result.TurnID != start.TurnID || result.Role != api.User {
			t.Fatalf("incorrect association of turn %d: %q %q %q %s", i, start.TurnID, end.TurnID, result.TurnID, result.Role)
		}
		seen[start.TurnID] = true
		if i < 12 {
			if result.Kind != model.UserTurnDiscarded || result.Text != "" {
				t.Fatalf("unexpected terminal event for empty turn: %+v", result)
			}
			continue
		}
		if result.Kind != model.TranscriptFinal || result.Text != "recognized" || f.chat.Load() != 0 || f.tts.Load() != 0 {
			t.Fatalf("unexpected final %+v or premature model requests, chat %d, TTS %d", result, f.chat.Load(), f.tts.Load())
		}
		if err := s.(model.RealtimeTurnAcknowledger).AcknowledgeUserTurn(ctx, result.TurnID); err != nil {
			t.Fatal(err)
		}
	}
	receiveUntil(t, ctx, s, model.AudioDone, api.Assistant)
	if f.asr.Load() != 13 || f.chat.Load() != 1 || f.tts.Load() != 1 {
		t.Fatalf("ASR, chat, TTS calls = %d,%d,%d", f.asr.Load(), f.chat.Load(), f.tts.Load())
	}
}
