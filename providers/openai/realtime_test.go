package openai_test

import(
	"context"
	"encoding/json"
	"fmt"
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

func TestRealtimeWebSocket(t *testing.T) {
	verified := make(chan error, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/realtime" || r.URL.Query().Get("model") != "rt" || r.Header.Get("Authorization") != "Bearer fixture" {
			http.Error(w, "bad headers", 400)
			return
		}
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			verified <- err
			return
		}
		defer c.CloseNow()
		ctx, cancel := context.WithTimeout(r.Context(), 3 * time.Second)
		defer cancel()
		verified <- peerScript(ctx, c)
	}))
	defer srv.Close()
	e := providers.Endpoint{Protocol: "openai-realtime", BaseURL: "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/realtime", Model: "rt", APIKeyEnv: "RT_KEY", Timeout: 4 * time.Second, MaxConcurrency: 1}
	p, err := openai.NewRealtime(e, srv.Client(), func(string) string {
		return "fixture"
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5 * time.Second)
	defer cancel()
	s, err := p.Open(ctx, providers.RealtimeOptions{Mode: providers.Video, ServerVAD: true, Tools: []providers.ToolDefinition{{Name: "lookup", Parameters: json.RawMessage(`{"type":"object"}`)}}, Context: []providers.Message{{Role: api.User, Parts: []providers.Part{{Text: "last note"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Send(ctx, providers.RealtimeEvent{Kind: providers.AudioChunk, Data: []byte{1, 2}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Send(ctx, providers.RealtimeEvent{Kind: providers.VideoFrame, Format: providers.MediaFormat{MIME: "image/jpeg"}, Data: []byte{0xff, 0xd8}}); err != nil {
		t.Fatal(err)
	}
	for i, kind := range []providers.MediaKind{providers.SpeechStart, providers.TranscriptDelta, providers.TranscriptFinal, providers.AudioChunk, providers.TranscriptDelta, providers.TranscriptFinal, providers.ToolBatchReady} {
		event, err := s.Receive(ctx)
		if err != nil || event.Kind != kind {
			t.Fatalf("event %d: %+v, %v", i, event, err)
		}
		switch i {
		case 2:
			if event.Role != api.User || event.TurnID != "u1" || event.Text != "hello" {
				t.Fatal(event)
			}
		case 3:
			if event.Format.SampleRateHz != 24000 || len(event.Data) != 2 || event.Data[1] != 2 {
				t.Fatal(event)
			}
		case 5:
			if event.Role != api.Assistant || event.Text != "hi" || event.TurnID != "a1" {
				t.Fatal(event)
			}
		case 6:
			if len(event.ToolCalls) != 2 || event.ToolCalls[0].Name != "lookup" || event.ToolCalls[1].Name != "lookup" {
				t.Fatal(event)
			}
			for _, call := range event.ToolCalls {
				err := s.Send(ctx, providers.RealtimeEvent{Kind: providers.ToolResultSubmit, ToolResult: &providers.ToolResult{CallID: call.ID, Output: json.RawMessage(`{"ok":true}`)}})
				if err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if err := s.Send(ctx, providers.RealtimeEvent{Kind: providers.Interrupt}); err != nil {
		t.Fatal(err)
	}
	if err := <-verified; err != nil {
		t.Fatal(err)
	}
}

func peerScript(ctx context.Context, c *websocket.Conn) error {
	read := func(wantType string) (map[string]any, error) {
		var o map[string]any
		if err := wsjson.Read(ctx, c, &o); err != nil {
			return nil, err
		}
		if o["type"] != wantType {
			return nil, fmt.Errorf("got %v want %s", o["type"], wantType)
		}
		return o, nil
	}
	got, err := read("session.update")
	if err != nil {
		return err
	}
	b, err := json.Marshal(got["session"])
	if err != nil {
		return err
	}
	if !strings.Contains(string(b), `"type":"server_vad"`) || !strings.Contains(string(b), `"rate":24000`) || !strings.Contains(string(b), `"name":"lookup"`) {
		return fmt.Errorf("invalid session config: %s", b)
	}
	write := func(payload string) error {
		return c.Write(ctx, websocket.MessageText, []byte(payload))
	}
	if err := write(`{"type":"session.updated"}`); err != nil {
		return err
	}
	h, err := read("conversation.item.create")
	if err != nil {
		return err
	}
	if b, _ := json.Marshal(h); !strings.Contains(string(b), `"text":"last note"`) {
		return fmt.Errorf("missing history: %s", b)
	}
	audio, err := read("input_audio_buffer.append")
	if err != nil {
		return err
	}
	if audio["audio"] != "AQI=" {
		return fmt.Errorf("invalid audio")
	}
	img, err := read("conversation.item.create")
	if err != nil {
		return err
	}
	if b, _ := json.Marshal(img); !strings.Contains(string(b), "data:image/jpeg;base64,") {
		return fmt.Errorf("bad image")
	}

	for _, m := range []string{
		`{"type":"input_audio_buffer.speech_started","item_id":"u1"}`,
		`{"type":"conversation.item.input_audio_transcription.delta","item_id":"u1","delta":"hel"}`,
		`{"type":"conversation.item.input_audio_transcription.completed","item_id":"u1","transcript":"hello"}`,
		`{"type":"response.output_audio.delta","item_id":"a1","delta":"AQI="}`,
		`{"type":"response.output_audio_transcript.delta","item_id":"a1","delta":"h"}`,
		`{"type":"response.output_audio_transcript.done","response_id":"r1","item_id":"a1","transcript":"hi"}`,
		`{"type":"response.function_call_arguments.done","response_id":"r1","call_id":"c1","arguments":"{}","name":"lookup"}`,
		`{"type":"response.done","response":{"id":"r1","status":"completed","output":[{"type":"function_call","status":"completed","call_id":"c1","name":"lookup","arguments":"{}"},{"type":"function_call","status":"completed","call_id":"c2","name":"lookup","arguments":"{}"}]}}`,
	} {
		if err := write(m); err != nil {
			return err
		}
	}
	for _, id := range []string{"c1", "c2"} {
		res, err := read("conversation.item.create")
		if err != nil {
			return err
		}
		b, _ := json.Marshal(res["item"])
		if !strings.Contains(string(b), id) || !strings.Contains(string(b), "function_call_output") {
			return fmt.Errorf("unexpected tool result: %s", b)
		}
	}
	if _, err := read("response.create"); err != nil {
		return err
	}
	_, err = read("response.cancel")
	return err
}

func TestUnsupportedRealtimeProtocol(t *testing.T) {
	e := providers.Endpoint{Protocol: "omni-realtime", BaseURL: "ws://localhost:9000/v1/realtime", Model: "omni", Timeout: time.Second, MaxConcurrency: 1}
	if _, err := openai.NewRealtime(e, nil, nil); err == nil {
		t.Fatal("accepted incompatible protocol")
	}
}
