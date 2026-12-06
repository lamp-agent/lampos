package realtime_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"github.com/lamp-agent/lampos/providers/openai"
)

type composedFixture struct {
	chat     func(http.ResponseWriter, *http.Request)
	speech   func(http.ResponseWriter, *http.Request)
	asrCalls atomic.Int32
}

func (f *composedFixture) open(t *testing.T, options model.RealtimeOptions) (context.Context, model.RealtimeSession) {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/audio/transcriptions", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseMultipartForm(1 << 20); err != nil {
			t.Error(err)
			http.Error(w, "form", 400)
			return
		}
		defer r.MultipartForm.RemoveAll()
		file, _, err := r.FormFile("file")
		if err != nil {
			t.Error(err)
			return
		}
		defer file.Close()
		wav, err := io.ReadAll(file)
		if err != nil || len(wav) <= 44 || string(wav[:4]) != "RIFF" {
			t.Error("ASR received no WAV utterance")
			return
		}
		_, _ = fmt.Fprintf(w, `{"text":"utterance %d"}`, f.asrCalls.Add(1))
	})
	mux.HandleFunc("POST /v1/chat/completions", f.chat)
	mux.HandleFunc("POST /v1/audio/speech", f.speech)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	endpoint := func(protocol string) model.Endpoint {
		return model.Endpoint{Protocol: protocol, BaseURL: server.URL + "/v1", Model: protocol + "-fixture", Timeout: 4 * time.Second, MaxConcurrency: 2}
	}
	chat, err := openai.New(endpoint("openai-chat"), server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg := providers.Config{Endpoints: map[string]providers.Endpoint{
		"asr": endpoint("openai-asr"), "chat": endpoint("openai-chat"), "tts": endpoint("openai-tts"),
		"call": {Protocol: "composed_sts", ASR: "asr", Chat: "chat", TTS: "tts", Voice: "alloy", Timeout: 5 * time.Second, MaxConcurrency: 1},
	}}
	endpoints, err := providers.NewRealtimeEndpoints(cfg, map[string]providers.ChatProvider{"chat": chat}, server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	session, err := endpoints["call"].Open(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return ctx, session
}

func sessionSend(t *testing.T, ctx context.Context, s model.RealtimeSession, e model.RealtimeEvent) {
	t.Helper()
	if err := s.Send(ctx, e); err != nil {
		t.Fatalf("send %s: %v", e.Kind, err)
	}
}

func receiveUntil(t *testing.T, ctx context.Context, s model.RealtimeSession, kind model.MediaKind, role api.Role) model.RealtimeEvent {
	t.Helper()
	for {
		e, err := s.Receive(ctx)
		if err != nil {
			t.Fatalf("waiting for %s %s: %v", role, kind, err)
		}
		if e.Kind == kind && (role == "" || e.Role == role) {
			return e
		}
	}
}

func testWave(ms int, level int16) model.RealtimeEvent {
	pcm := make([]byte, 48*ms)
	for i := 0; i < len(pcm); i += 2 {
		v := int16(float64(level) * math.Sin(2*math.Pi*700*float64(i/2)/24000))
		binary.LittleEndian.PutUint16(pcm[i:], uint16(v))
	}
	return model.RealtimeEvent{Kind: model.AudioChunk, Data: pcm, Format: model.MediaFormat{MIME: "audio/pcm", Channels: 1, SampleRateHz: 24000}}
}

func samplePNG(t *testing.T, c uint8) []byte {
	t.Helper()
	im := image.NewRGBA(image.Rect(0, 0, 1, 1))
	im.Set(0, 0, color.RGBA{R: c, A: 255})
	var b bytes.Buffer
	if err := png.Encode(&b, im); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func chatChunk(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	raw, _ := json.Marshal(text)
	_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":%s}}]}\n\n", raw)
	w.(http.Flusher).Flush()
}

func chatDone(w http.ResponseWriter) {
	_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
}

func TestComposedPipelineStreamsFirstSentenceWithLatestFrames(t *testing.T) {
	releaseChat := make(chan struct{})
	requests := make(chan []byte, 1)
	spoken := make(chan string, 2)
	f := composedFixture{}
	f.chat = func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		requests <- body
		chatChunk(w, "第一句。")
		select {
		case <-releaseChat:
		case <-r.Context().Done():
			return
		}
		chatChunk(w, "第二句。")
		chatDone(w)
	}
	f.speech = func(w http.ResponseWriter, r *http.Request) {
		var q struct{ Input, Voice string }
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil || q.Voice != "alloy" {
			t.Error("invalid TTS request")
			return
		}
		spoken <- q.Input
		w.Header().Set("Content-Type", "audio/pcm")
		_, _ = w.Write([]byte{1, 2})
	}
	call := model.ToolCall{ID: "seed-call", Name: "clock", Arguments: "{}"}
	ctx, s := f.open(t, model.RealtimeOptions{Mode: model.Video, RequireTurnAck: true, Instructions: "session context", Context: []model.Message{
		{Role: api.User, Parts: []model.Part{{Text: "seed question"}}},
		{Role: api.Assistant, ToolCalls: []model.ToolCall{call}},
		{Role: api.Tool, ToolCallID: call.ID, Parts: []model.Part{{Text: "private-old-tool-output"}}},
	}})
	var frames []string
	for n := range 4 {
		pngBytes := samplePNG(t, uint8(n*50))
		frames = append(frames, "data:image/png;base64,"+base64.StdEncoding.EncodeToString(pngBytes))
		sessionSend(t, ctx, s, model.RealtimeEvent{Kind: model.VideoFrame, Format: model.MediaFormat{MIME: "image/png"}, Data: pngBytes})
	}
	sessionSend(t, ctx, s, testWave(40, 20000))
	sessionSend(t, ctx, s, model.RealtimeEvent{Kind: model.CommitAudio})
	user := receiveUntil(t, ctx, s, model.TranscriptFinal, api.User)
	if user.Text != "utterance 1" || user.TurnID == "" {
		t.Fatalf("unexpected ASR final: %+v", user)
	}
	if err := s.(model.RealtimeHistoryEditor).ReplaceToolOutputs(ctx, []model.ToolOutputEdit{{SeedIndex: 3, CallID: call.ID, Text: "tool output compacted"}}); err != nil {
		t.Fatal(err)
	}
	if err := s.(model.RealtimeTurnAcknowledger).AcknowledgeUserTurn(ctx, user.TurnID); err != nil {
		t.Fatal(err)
	}
	var raw []byte
	select {
	case raw = <-requests:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var body struct {
		Stream   bool
		Messages []struct {
			Role    string
			Content json.RawMessage
		}
	}
	if err := json.Unmarshal(raw, &body); err != nil || !body.Stream || len(body.Messages) != 5 {
		t.Fatalf("invalid VLM messages: %s", raw)
	}
	for _, value := range []string{"session context", "seed question", "tool output compacted", "utterance 1"} {
		if !bytes.Contains(raw, []byte(value)) {
			t.Errorf("missing projected content %q", value)
		}
	}
	if bytes.Contains(raw, []byte("private-old-tool-output")) {
		t.Error("VLM received masked canonical output")
	}
	var parts []struct {
		Type     string
		ImageURL struct{ URL string } `json:"image_url"`
	}
	if err := json.Unmarshal(body.Messages[4].Content, &parts); err != nil {
		t.Fatal(err)
	}
	var images []string
	for _, part := range parts {
		if part.Type == "image_url" {
			images = append(images, part.ImageURL.URL)
		}
	}
	if !slices.Equal(images, frames[1:]) {
		t.Fatalf("expected latest 3 frames, got %d", len(images))
	}
	audio := receiveUntil(t, ctx, s, model.AudioChunk, "")
	if !bytes.Equal(audio.Data, []byte{1, 2}) || audio.TurnID == "" || audio.TTFA == nil || *audio.TTFA < 0 {
		t.Fatalf("invalid first audio or TTFA: %+v", audio)
	}
	close(releaseChat)
	answer := receiveUntil(t, ctx, s, model.TranscriptFinal, api.Assistant)
	if answer.Text != "第一句。第二句。" || answer.TurnID != audio.TurnID {
		t.Fatalf("unexpected final assistant: %+v", answer)
	}
	for _, want := range []string{"第一句。", "第二句。"} {
		select {
		case got := <-spoken:
			if strings.TrimSpace(got) != want {
				t.Fatalf("TTS got %q, want %q", got, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func TestComposedBargeInCancelsSynthesisAndDiscardsOldOutput(t *testing.T) {
	for _, first := range []string{"speech detector", "playback interrupt"} {
		t.Run(first, func(t *testing.T) {
			var n atomic.Int32
			secondRequest := make(chan []byte, 1)
			oldSpeechEnded := make(chan struct{})
			f := composedFixture{}
			f.chat = func(w http.ResponseWriter, r *http.Request) {
				raw, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				switch n.Add(1) {
				case 1:
					// The model delivers both sentences in a single delta. The
					// second sentence is queued, but has no playable samples.
					chatChunk(w, "ABCDEFGHI. Never speak these queued words.")
				case 2:
					secondRequest <- raw
					chatChunk(w, "New answer.")
				default:
					t.Error("unexpected additional inference")
					return
				}
				chatDone(w)
			}
			f.speech = func(w http.ResponseWriter, r *http.Request) {
				var q struct{ Input string }
				if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
					t.Error(err)
					return
				}
				w.Header().Set("Content-Type", "audio/pcm")
				switch q.Input {
				case "ABCDEFGHI.":
					_, _ = w.Write(bytes.Repeat([]byte{9, 9}, 480)) // 20 ms generated, 6 ms heard
					w.(http.Flusher).Flush()
					<-r.Context().Done()
					close(oldSpeechEnded)
				case "New answer.":
					_, _ = w.Write([]byte{7, 8})
				default:
					t.Errorf("unexpected TTS input %q", q.Input)
				}
			}
			ctx, s := f.open(t, model.RealtimeOptions{Mode: model.Video, ServerVAD: true, VAD: &model.VADConfig{SilenceDurationMS: 50}})
			frame := samplePNG(t, 13)
			sessionSend(t, ctx, s, model.RealtimeEvent{Kind: model.ScreenFrame, Data: frame, Format: model.MediaFormat{MIME: "image/png"}})
			sessionSend(t, ctx, s, testWave(30, 24000))
			start := receiveUntil(t, ctx, s, model.SpeechStart, api.User)
			sessionSend(t, ctx, s, testWave(60, 0))
			end := receiveUntil(t, ctx, s, model.SpeechEnd, api.User)
			if end.TurnID != start.TurnID {
				t.Fatal("VAD ended a different turn")
			}
			var audio model.RealtimeEvent
			for generated := 0; generated < 960; {
				e, err := s.Receive(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if e.Kind == model.TranscriptDelta && strings.Contains(e.Text, "queued words") {
					t.Fatal("published the queued sentence before its TTS started")
				}
				if e.Kind == model.AudioChunk {
					audio = e
					generated += len(e.Data)
				}
			}
			interrupt := model.RealtimeEvent{Kind: model.Interrupt, TurnID: audio.TurnID, ResponseID: audio.ResponseID, Offset: 6 * time.Millisecond}
			if first == "speech detector" {
				sessionSend(t, ctx, s, testWave(30, 24000))
			} else {
				sessionSend(t, ctx, s, interrupt)
			}
			select {
			case <-oldSpeechEnded:
			case <-time.After(time.Second):
				t.Fatal("old synthesis HTTP request still active after interruption")
			}
			if first == "speech detector" {
				sessionSend(t, ctx, s, interrupt)
			} else {
				sessionSend(t, ctx, s, testWave(30, 24000))
			}
			sessionSend(t, ctx, s, model.RealtimeEvent{Kind: model.SetMode, Mode: model.Voice})
			sessionSend(t, ctx, s, testWave(60, 0))
			heardNewAudio := false
			for {
				e, err := s.Receive(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if e.TurnID == audio.TurnID && (e.Kind == model.AudioChunk || e.Kind == model.TranscriptDelta || e.Kind == model.TranscriptFinal) {
					t.Fatalf("old response escaped into the new turn: %s", e.Kind)
				}
				if e.Kind == model.AudioChunk {
					if !bytes.Equal(e.Data, []byte{7, 8}) {
						t.Fatal("new turn emitted old PCM")
					}
					heardNewAudio = true
				}
				if e.Kind == model.TranscriptFinal && e.Role == api.Assistant {
					if !heardNewAudio || e.Text != "New answer." {
						t.Fatalf("unexpected new turn: %+v", e)
					}
					break
				}
			}
			raw := <-secondRequest
			if !bytes.Contains(raw, []byte("ABC [interrupted]")) || !bytes.Contains(raw, []byte("utterance 2")) ||
				bytes.Contains(raw, []byte("DEFGHI")) || bytes.Contains(raw, []byte("queued words")) ||
				bytes.Contains(raw, []byte(base64.StdEncoding.EncodeToString(frame))) {
				t.Fatalf("next turn contains stale vision or unheard speech: %s", raw)
			}
		})
	}
}

func TestComposedAnnouncementKeepsModelBoundariesOutOfSpeech(t *testing.T) {
	const speech = "The report is ready."
	f := composedFixture{
		chat: func(http.ResponseWriter, *http.Request) { t.Error("announcement reached the chat model") },
		speech: func(w http.ResponseWriter, r *http.Request) {
			var payload struct{ Input string }
			if json.NewDecoder(r.Body).Decode(&payload) != nil || payload.Input != speech {
				t.Error("TTS received model markup")
			}
			w.Header().Set("Content-Type", "audio/pcm")
			_, _ = w.Write([]byte{1, 2})
		},
	}
	ctx, s := f.open(t, model.RealtimeOptions{Mode: model.Voice})
	sessionSend(t, ctx, s, model.RealtimeEvent{Kind: model.Announce, Text: "<boundary>" + speech + "</boundary>", VerbatimSpeech: speech})
	if final := receiveUntil(t, ctx, s, model.TranscriptFinal, api.Assistant); final.Text != speech {
		t.Fatalf("unexpected announced text %q", final.Text)
	}
}

func TestComposedToolBatchWaitsForAllResultsInModelOrder(t *testing.T) {
	var calls atomic.Int32
	nextRequest := make(chan []byte, 1)
	f := composedFixture{}
	f.chat = func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"first","function":{"name":"clock","arguments":"{}"}},{"index":1,"id":"second","function":{"name":"clock","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}

data: [DONE]

`)
			return
		}
		nextRequest <- raw
		chatChunk(w, "Done.")
		chatDone(w)
	}
	f.speech = func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "audio/pcm")
		_, _ = w.Write([]byte{1, 2})
	}
	ctx, s := f.open(t, model.RealtimeOptions{Mode: model.Voice, Tools: []model.ToolDefinition{{Name: "clock", Parameters: json.RawMessage(`{"type":"object"}`)}}})
	sessionSend(t, ctx, s, testWave(20, 22000))
	sessionSend(t, ctx, s, model.RealtimeEvent{Kind: model.CommitAudio})
	batch := receiveUntil(t, ctx, s, model.ToolBatchReady, api.Assistant)
	if len(batch.ToolCalls) != 2 || batch.ToolCalls[0].ID != "first" || batch.ToolCalls[1].ID != "second" {
		t.Fatalf("unexpected batch: %+v", batch)
	}
	for _, id := range []string{"second", "first"} {
		sessionSend(t, ctx, s, model.RealtimeEvent{Kind: model.ToolResultSubmit, ToolResult: &model.ToolResult{CallID: id, Output: json.RawMessage(`"checked"`)}})
	}
	answer := receiveUntil(t, ctx, s, model.TranscriptFinal, api.Assistant)
	if answer.Text != "Done." || calls.Load() != 2 {
		t.Fatalf("tool continuation %q, chats %d", answer.Text, calls.Load())
	}
	var body struct {
		Messages []struct {
			Role string
			ID   string `json:"tool_call_id"`
		}
	}
	if err := json.Unmarshal(<-nextRequest, &body); err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, m := range body.Messages {
		if m.Role == "tool" {
			ids = append(ids, m.ID)
		}
	}
	if !slices.Equal(ids, []string{"first", "second"}) {
		t.Fatalf("tool result order %v", ids)
	}
}
