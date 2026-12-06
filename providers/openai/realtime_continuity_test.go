package openai_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/openai"
)

type wireEvent map[string]any

// Exchange real WebSocket frames in both directions. Each read is tied to a
// concrete protocol step so the error/cancel races need no time-based sleeps.
type realtimePeer struct {
	t       *testing.T
	ctx     context.Context
	conn    *websocket.Conn
	msgs    chan wireEvent
	session providers.RealtimeSession
}

func phase5Peer(t *testing.T, o providers.RealtimeOptions) *realtimePeer {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	p := &realtimePeer{t: t, ctx: ctx, msgs: make(chan wireEvent, 32)}
	connected := make(chan *websocket.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/realtime" || r.URL.Query().Get("model") != "omni" ||
			r.Header.Get("Authorization") != "Bearer test-key" || r.Header.Get("OpenAI-Beta") != "" {
			http.Error(w, "invalid handshake", http.StatusBadRequest)
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		connected <- conn
		for {
			var event wireEvent
			if err := wsjson.Read(r.Context(), conn, &event); err != nil {
				return
			}
			select {
			case p.msgs <- event:
			case <-ctx.Done():
				return
			}
			if event["type"] == "session.update" {
				if err := wsjson.Write(r.Context(), conn, wireEvent{"type": "session.updated"}); err != nil {
					return
				}
			}
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(cancel)
	client, err := openai.NewRealtime(providers.Endpoint{Protocol: "openai_realtime", BaseURL: "ws" + strings.TrimPrefix(server.URL, "http") + "/v1",
		Model: "omni", APIKeyEnv: "NATIVE_TEST", Timeout: 5 * time.Second, MaxConcurrency: 1, Voice: "marin"}, server.Client(), func(string) string { return "test-key" })
	if err != nil {
		t.Fatal(err)
	}
	p.session, err = client.Open(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.session.Close() })
	p.conn = <-connected
	return p
}

func (p *realtimePeer) read(kind string) wireEvent {
	p.t.Helper()
	select {
	case msg := <-p.msgs:
		if msg["type"] != kind {
			p.t.Fatalf("expected %s; received %v", kind, msg)
		}
		return msg
	case <-p.ctx.Done():
		p.t.Fatalf("missing %s", kind)
	}
	return nil
}

func (p *realtimePeer) emit(frame wireEvent) {
	p.t.Helper()
	if err := wsjson.Write(p.ctx, p.conn, frame); err != nil {
		p.t.Fatal(err)
	}
}

func (p *realtimePeer) receive(kind providers.MediaKind) providers.RealtimeEvent {
	p.t.Helper()
	e, err := p.session.Receive(p.ctx)
	if err != nil || e.Kind != kind {
		p.t.Fatalf("expected %s, got %+v, %v", kind, e, err)
	}
	return e
}

func (p *realtimePeer) send(e providers.RealtimeEvent) {
	p.t.Helper()
	if err := p.session.Send(p.ctx, e); err != nil {
		p.t.Fatal(err)
	}
}

func TestNativeGAConfigurationFramesAndSpeechOffsets(t *testing.T) {
	p := phase5Peer(t, providers.RealtimeOptions{Mode: providers.Voice, AudioIn: providers.MediaFormat{MIME: "audio/pcma"},
		AudioOut: providers.MediaFormat{MIME: "audio/pcmu"}, Instructions: "Talk briefly.", ServerVAD: true,
		VAD: &providers.VADConfig{Threshold: 0.6, PrefixPaddingMS: 200, SilenceDurationMS: 350}})
	cfg := p.read("session.update")["session"].(map[string]any)
	audio := cfg["audio"].(map[string]any)
	in, out := audio["input"].(map[string]any), audio["output"].(map[string]any)
	vad := in["turn_detection"].(map[string]any)
	if cfg["type"] != "realtime" || cfg["instructions"] != "Talk briefly." || out["voice"] != "marin" ||
		in["format"].(map[string]any)["type"] != "audio/pcma" || out["format"].(map[string]any)["type"] != "audio/pcmu" ||
		len(out["format"].(map[string]any)) != 1 || vad["threshold"] != 0.6 || vad["prefix_padding_ms"] != float64(200) || vad["silence_duration_ms"] != float64(350) {
		t.Fatal(cfg)
	}
	p.send(providers.RealtimeEvent{Kind: providers.AudioChunk, Data: []byte{1, 2, 3}})
	if got := p.read("input_audio_buffer.append")["audio"]; got != "AQID" {
		t.Fatal(got)
	}
	if err := p.session.Send(p.ctx, providers.RealtimeEvent{Kind: providers.AudioChunk, Data: []byte{0, 0}, Format: providers.MediaFormat{MIME: "audio/pcm16"}}); err == nil {
		t.Fatal("codec mismatch")
	}
	frame := providers.RealtimeEvent{Kind: providers.ScreenFrame, Data: []byte{255, 216}, Format: providers.MediaFormat{MIME: "image/jpeg"}}
	if p.session.Send(p.ctx, frame) == nil {
		t.Fatal("screen frame accepted before vision enabled")
	}
	p.send(providers.RealtimeEvent{Kind: providers.SetMode, Mode: providers.Video})
	p.send(frame)
	img, _ := json.Marshal(p.read("conversation.item.create")["item"])
	if !strings.Contains(string(img), "data:image/jpeg;base64,/9g=") {
		t.Fatal(string(img))
	}
	p.send(providers.RealtimeEvent{Kind: providers.SetMode, Mode: providers.Voice})
	if p.session.Send(p.ctx, frame) == nil {
		t.Fatal("screen frame accepted after vision disabled")
	}
	p.emit(wireEvent{"type": "input_audio_buffer.speech_started", "audio_start_ms": 123, "item_id": "user"})
	p.emit(wireEvent{"type": "input_audio_buffer.speech_stopped", "audio_end_ms": 945, "item_id": "user"})
	for i, kind := range []providers.MediaKind{providers.SpeechStart, providers.SpeechEnd} {
		e := p.receive(kind)
		if e.Role != api.User || e.TurnID != "user" || e.Offset != []time.Duration{123 * time.Millisecond, 945 * time.Millisecond}[i] {
			t.Fatal(e)
		}
	}
	p.send(providers.RealtimeEvent{Kind: providers.Announce, Text: "task-result"})
	response := p.read("response.create")["response"].(map[string]any)
	data, _ := json.Marshal(response["input"])
	if strings.Contains(response["instructions"].(string), "task-result") || response["tool_choice"] != "none" || !strings.Contains(string(data), `"text":"task-result"`) {
		t.Fatal(response)
	}
}

func TestNativeBargeInTargetsAudioPartAndSurvivesCancelRace(t *testing.T) {
	p := phase5Peer(t, providers.RealtimeOptions{Mode: providers.Voice, AudioOut: providers.MediaFormat{MIME: "audio/pcmu"}})
	p.read("session.update")
	p.emit(wireEvent{"type": "response.created", "response": wireEvent{"id": "r1"}})
	audio := wireEvent{"type": "response.output_audio.delta", "item_id": "a1", "content_index": 2, "response_id": "r1",
		"delta": base64.StdEncoding.EncodeToString(make([]byte, 800))}
	p.emit(audio)
	e := p.receive(providers.AudioChunk)
	if e.ResponseID != "r1" || e.TurnID != "a1" || e.ContentIndex != 2 || e.Format.MIME != "audio/pcmu" || e.Format.SampleRateHz != 8000 || e.TTFA == nil || *e.TTFA < 0 {
		t.Fatal(e)
	}
	p.emit(wireEvent{"type": "response.output_audio.done", "response_id": "r1", "item_id": "a1", "content_index": 2})
	e = p.receive(providers.AudioDone)
	if e.ResponseID != "r1" || e.TurnID != "a1" || e.ContentIndex != 2 {
		t.Fatal(e)
	}
	interrupt := providers.RealtimeEvent{Kind: providers.Interrupt, TurnID: "a1", ResponseID: "r1", ContentIndex: 2, Offset: 30 * time.Millisecond}
	p.send(interrupt)
	cancel := p.read("response.cancel")
	if cancel["response_id"] != "r1" || cancel["event_id"] == nil {
		t.Fatal(cancel)
	}
	truncate := p.read("conversation.item.truncate")
	if truncate["item_id"] != "a1" || truncate["content_index"] != float64(2) || truncate["audio_end_ms"] != float64(30) {
		t.Fatal(truncate)
	}
	p.emit(wireEvent{"type": "error", "error": wireEvent{"code": "response_cancel_not_active", "event_id": cancel["event_id"]}})
	p.emit(audio) // Buffered upstream audio arrives after the interruption.
	p.emit(wireEvent{"type": "response.done", "response": wireEvent{"id": "r1", "status": "completed", "output": []wireEvent{
		{"type": "function_call", "name": "unused", "call_id": "must-not-run", "arguments": "{}"},
	}}})
	e = p.receive(providers.Interrupt)
	if e.TurnID != "a1" || e.ResponseID != "r1" || e.ContentIndex != 2 {
		t.Fatal(e)
	}
	p.emit(wireEvent{"type": "response.created", "response": wireEvent{"id": "r2"}})
	delete(audio, "response_id")
	p.emit(audio) // A late compatibility delta retains the old item's response.
	p.emit(wireEvent{"type": "input_audio_buffer.speech_started", "item_id": "user2"})
	p.receive(providers.SpeechStart)
	interrupt.Offset = 20 * time.Millisecond
	p.send(interrupt)
	p.read("conversation.item.truncate") // No response.cancel for the newer generation.
	wrong := interrupt
	wrong.ResponseID = "r2"
	if p.session.Send(p.ctx, wrong) == nil {
		t.Fatal("mixed response and item accepted")
	}
	p.emit(wireEvent{"type": "error", "error": wireEvent{"code": "response_cancel_not_active", "event_id": "unrelated"}})
	if _, err := p.session.Receive(p.ctx); err == nil || !strings.Contains(err.Error(), "response_cancel_not_active") {
		t.Fatal(err)
	}
}

func TestNativeBargeInBeforeFirstAudio(t *testing.T) {
	p := phase5Peer(t, providers.RealtimeOptions{Mode: providers.Voice})
	p.read("session.update")
	p.emit(wireEvent{"type": "response.audio_transcript.delta", "item_id": "msg", "response_id": "resp", "content_index": 0, "delta": "A"})
	e := p.receive(providers.TranscriptDelta)
	p.send(providers.RealtimeEvent{Kind: providers.Interrupt, TurnID: e.TurnID, ResponseID: e.ResponseID})
	p.read("response.cancel")
	msg := p.read("conversation.item.truncate")
	if msg["item_id"] != "msg" || msg["audio_end_ms"] != float64(0) {
		t.Fatal(msg)
	}
}

func TestNativeDeferredPlaybackTruncationCannotCancelNextResponse(t *testing.T) {
	p := phase5Peer(t, providers.RealtimeOptions{Mode: providers.Voice})
	p.read("session.update")
	p.emit(wireEvent{"type": "response.created", "response": wireEvent{"id": "first"}})
	p.emit(wireEvent{"type": "response.output_audio.delta", "item_id": "old-item", "response_id": "first", "content_index": 1,
		"delta": base64.StdEncoding.EncodeToString(make([]byte, 4800))})
	output := p.receive(providers.AudioChunk)
	stop := providers.RealtimeEvent{Kind: providers.Interrupt, TurnID: output.TurnID, ResponseID: output.ResponseID, ContentIndex: output.ContentIndex, CancelOnly: true}
	p.send(stop)
	if msg := p.read("response.cancel"); msg["response_id"] != "first" {
		t.Fatal(msg)
	}
	p.emit(wireEvent{"type": "response.done", "response": wireEvent{"id": "first", "status": "cancelled"}})
	p.receive(providers.Interrupt)
	p.emit(wireEvent{"type": "response.created", "response": wireEvent{"id": "next"}})
	p.emit(wireEvent{"type": "input_audio_buffer.speech_stopped", "item_id": "user"})
	p.receive(providers.SpeechEnd)
	stop.CancelOnly = false
	stop.Offset = 30 * time.Millisecond
	p.send(stop)
	msg := p.read("conversation.item.truncate")
	if msg["item_id"] != "old-item" || msg["content_index"] != float64(1) || msg["audio_end_ms"] != float64(30) {
		t.Fatal(msg)
	}
	p.send(stop) // Duplicate browser acknowledgement is already represented upstream.
	p.send(providers.RealtimeEvent{Kind: providers.AudioChunk, Data: []byte{0, 0}})
	p.read("input_audio_buffer.append")
}
