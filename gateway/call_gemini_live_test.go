package gateway

import (
	"bytes"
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
	"github.com/lamp-agent/lampos/gateway/calls"
	"github.com/lamp-agent/lampos/providers"
)

// Exercise the same ticket, WebSocket, playback coordinator and provider route
// used by a browser. The only stand-in is the remote Gemini endpoint.
func TestManagedCallGeminiLive(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dialed := make(chan *websocket.Conn, 1)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		dialed <- conn
		<-ctx.Done()
	}))
	t.Cleanup(provider.Close)

	t.Setenv("LAMP_TEST_VOICE_OWNER", "voice-owner")
	t.Setenv("LAMP_CALL_SIGNING_KEY", strings.Repeat("s", 32))
	cfg := Config{
		Storage: StorageConfig{Driver: "memory"}, MediaDir: t.TempDir(),
		Principals: []Principal{{"tenant", "owner", "LAMP_TEST_VOICE_OWNER"}},
		Providers: providers.Config{
			Endpoints: map[string]providers.Endpoint{
				"text": {Protocol: "loopback", Model: "echo", Timeout: time.Second, MaxConcurrency: 1},
				"call": {Protocol: "gemini-live", BaseURL: provider.URL, Model: "fixture", Timeout: 10 * time.Second, MaxConcurrency: 1},
			},
			Routes: map[providers.Role][]string{
				providers.DotChat: {"text"}, providers.Compactor: {"text"}, providers.Worker: {"text"},
				providers.Judge: {"text"}, providers.DotRealtime: {"call"},
			},
		},
	}
	s, err := newService(t.Context(), cfg, Roles{Gateway: true, Harness: true, Realtime: true}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	handler := s.handler(func() bool { return true })
	public := httptest.NewServer(handler)
	t.Cleanup(public.Close)
	res := requestAPI(t, handler, "POST", "/v1/realtime/calls", "voice-owner", `{"mode":"VOICE_ONLY"}`, "", http.StatusCreated)
	var grant callAccess
	if err := json.Unmarshal(res.Body.Bytes(), &grant); err != nil {
		t.Fatal(err)
	}
	client, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(public.URL, "http")+grant.SignalingURL,
		&websocket.DialOptions{Subprotocols: []string{callProtocol, ticketPrefix + grant.Token}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()
	var peer *websocket.Conn
	select {
	case peer = <-dialed:
	case <-ctx.Done():
		t.Fatal("managed call did not open the Gemini endpoint")
	}
	write := func(conn *websocket.Conn, frame string) {
		t.Helper()
		if err := conn.Write(ctx, websocket.MessageText, []byte(frame)); err != nil {
			t.Fatal(err)
		}
	}
	var setup struct{ Setup struct{ Model string } }
	if err := wsjson.Read(ctx, peer, &setup); err != nil || setup.Setup.Model != "models/fixture" {
		t.Fatal("Gemini setup", setup, err)
	}
	write(peer, `{"setupComplete":{}}`)
	pcm := []byte{1, 0, 2, 0}
	if err := client.Write(ctx, websocket.MessageBinary, pcm); err != nil {
		t.Fatal(err)
	}
	var input struct {
		RealtimeInput struct {
			MediaChunks []struct {
				MIMEType string
				Data     []byte
			}
		}
	}
	if err := wsjson.Read(ctx, peer, &input); err != nil {
		t.Fatal(err)
	}
	chunks := input.RealtimeInput.MediaChunks
	if len(chunks) != 1 || chunks[0].MIMEType != "audio/pcm;rate=24000" || !bytes.Equal(chunks[0].Data, pcm) {
		t.Fatal("unexpected upstream microphone input", input)
	}
	next := func(want providers.MediaKind) calls.OutboundFrame {
		t.Helper()
		var event calls.OutboundFrame
		if err := wsjson.Read(ctx, client, &event); err != nil || event.Type != want {
			t.Fatalf("want %s, got %s: %v", want, event.Type, err)
		}
		return event
	}
	replyPCM := bytes.Repeat([]byte{3, 0}, 480) // 20 ms at 24 kHz.
	turn := `{"serverContent":{"modelTurn":{"parts":[{"text":"Hello"},{"inlineData":{"mimeType":"audio/pcm;rate=24000","data":"` +
		base64.StdEncoding.EncodeToString(replyPCM) + `"}}]}}}`
	write(peer, turn)
	delta := next(providers.TranscriptDelta)
	audio := next(providers.AudioChunk)
	if delta.Role != api.Assistant || delta.Text != "Hello" || delta.TurnID == "" || audio.TurnID != delta.TurnID ||
		audio.SampleRateHz != 24000 || !bytes.Equal(audio.Data, replyPCM) {
		t.Fatal("unexpected first turn", delta, audio)
	}
	write(peer, `{"serverContent":{"turnComplete":true}}`)
	if done := next(providers.AudioDone); done.TurnID != audio.TurnID {
		t.Fatal("audio completion belongs to a different turn", done)
	}
	if err := wsjson.Write(ctx, client, map[string]any{"type": "client.playback", "turn_id": audio.TurnID, "played_audio_ms": 20}); err != nil {
		t.Fatal(err)
	}
	if final := next(providers.TranscriptFinal); final.TurnID != audio.TurnID || final.Text != delta.Text {
		t.Fatal("unexpected final transcript", final)
	}
	write(peer, turn)
	next(providers.TranscriptDelta)
	second := next(providers.AudioChunk)
	write(peer, `{"serverContent":{"interrupted":true}}`)
	if clear := next(providers.AudioClear); clear.TurnID != second.TurnID || clear.TurnID == audio.TurnID {
		t.Fatal("interruption cleared the wrong turn", clear)
	}
}
