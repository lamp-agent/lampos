package calls

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/jpeg"
	"image/png"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/providers"
)

func TestCallClientPlaybackAndMode(t *testing.T) {
	p := &Socket{managed: true, mode: providers.Voice}
	receive := func(input string) (providers.RealtimeEvent, error) {
		return p.receiveManaged(t.Context(), websocket.MessageText, []byte(input))
	}
	for _, tc := range []struct {
		body string
		kind providers.MediaKind
	}{
		{`{"type":"client.set_mode","mode":"VIDEO_CALL"}`, providers.SetMode},
		{`{"type":"client.playback","turn_id":"item","played_audio_ms":40}`, providers.PlaybackAck},
		{`{"type":"client.barge_in","turn_id":"item","played_audio_ms":80}`, providers.Interrupt},
	} {
		e, err := receive(tc.body)
		if err != nil || e.Kind != tc.kind {
			t.Fatal(e, err)
		}
		if e.Kind == providers.Interrupt && (e.Offset != 80*time.Millisecond || e.TurnID != "item") {
			t.Fatal(e)
		}
	}
	if p.mode != providers.Video {
		t.Fatal("video toggle lost")
	}
	for _, input := range []string{`{"type":"client.playback","played_audio_ms":1}`, `{"type":"client.barge_in","played_audio_ms":-1}`, `{"type":"client.set_mode","mode":"unknown"}`, `{"type":"client.playback","turn_id":"item","played_audio_ms":10,"role":"user"}`} {
		if _, err := receive(input); err == nil {
			t.Fatal("accepted", input)
		}
	}
}

func TestCallBinaryJPEGDoesNotConsumeNextAudio(t *testing.T) {
	var frame bytes.Buffer
	if err := jpeg.Encode(&frame, image.NewGray(image.Rect(0, 0, 4, 4)), nil); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		p := &Socket{conn: conn, mode: providers.Voice, managed: true}
		events := []providers.MediaKind{providers.SetMode, providers.ScreenFrame, providers.AudioChunk}
		for _, want := range events {
			event, err := p.Receive(r.Context())
			if err != nil || event.Kind != want || (want == providers.ScreenFrame && !bytes.Equal(event.Data, frame.Bytes())) {
				t.Errorf("decoded %s, wanted %s: %v", event.Kind, want, err)
				return
			}
		}
		_ = conn.Close(websocket.StatusNormalClosure, "finished")
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	for _, part := range []struct {
		kind websocket.MessageType
		data []byte
	}{
		{websocket.MessageText, []byte(`{"type":"client.set_mode","mode":"VIDEO_CALL"}`)},
		{websocket.MessageText, []byte(`{"type":"client.binary","kind":"screen.frame","mime":"image/jpeg"}`)},
		{websocket.MessageBinary, frame.Bytes()},
		{websocket.MessageBinary, []byte{0xff, 0xd8}},
	} {
		if err := conn.Write(ctx, part.kind, part.data); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err = conn.Read(ctx); websocket.CloseStatus(err) != websocket.StatusNormalClosure {
		t.Fatal("incomplete binary image sequence", err)
	}
}

func TestWireCallFrameValidation(t *testing.T) {
	var frame bytes.Buffer
	if err := png.Encode(&frame, image.NewGray(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	video, _ := json.Marshal(InboundFrame{Type: providers.VideoFrame, MIME: "image/png", Data: frame.Bytes()})
	if _, err := parseCallFrame(video, providers.Video); err != nil {
		t.Fatal("valid PNG rejected", err)
	}
	if _, err := parseCallFrame(video, providers.Voice); err == nil {
		t.Fatal("video in voice-only call")
	}
	for _, raw := range []string{
		`{"type":"audio.chunk","data":"AQ=="}`,
		`{"type":"audio.chunk","data":"AAAA","sample_rate_hz":16000}`,
		`{"type":"audio.chunk","data":"AAA=","role":"assistant"}`,
		`{"type":"tool.call.ready"}`,
		`{"type":"video.frame","data":"AQID","mime":"image/jpeg"}`,
		`{"type":"response.interrupt","data":"AA=="}`,
		`{"type":"audio.commit"} {}`,
	} {
		if _, err := parseCallFrame([]byte(raw), providers.Video); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}
