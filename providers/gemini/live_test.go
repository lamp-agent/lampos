package gemini_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers/gemini"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"go.uber.org/goleak"
)

func liveEndpoint(origin string) model.Endpoint {
	return model.Endpoint{Protocol: "gemini-live", BaseURL: origin, Model: "models/fixture", APIKeyEnv: "GEMINI_KEY", Timeout: 10 * time.Second, MaxConcurrency: 1}
}

func wantFrame(ctx context.Context, c *websocket.Conn, body string) error {
	var want, got any
	if err := json.Unmarshal([]byte(body), &want); err != nil {
		return err
	}
	if err := wsjson.Read(ctx, c, &got); err != nil {
		return err
	}
	if !reflect.DeepEqual(got, want) {
		return fmt.Errorf("got %+v, want %s", got, body)
	}
	return nil
}

func livePeer(ctx context.Context, c *websocket.Conn) error {
	if err := wantFrame(ctx, c, `{"setup":{"model":"models/fixture","generationConfig":{"responseModalities":["AUDIO"]},"systemInstruction":{"parts":[{"text":"Answer briefly"}]},"tools":[{"functionDeclarations":[{"name":"lookup","parametersJsonSchema":{"type":"object"}}]}],"historyConfig":{"initialHistoryInClientContent":true},"inputAudioTranscription":{},"outputAudioTranscription":{}}}`); err != nil {
		return err
	}
	if err := wsjson.Write(ctx, c, json.RawMessage(`{"setupComplete":{}}`)); err != nil {
		return err
	}
	for _, expected := range []string{
		`{"clientContent":{"turns":[{"role":"user","parts":[{"text":"Previous turn"}]}],"turnComplete":true}}`,
		`{"realtimeInput":{"mediaChunks":[{"mimeType":"audio/pcm;rate=16000","data":"AQI="}]}}`,
		`{"realtimeInput":{"mediaChunks":[{"mimeType":"image/jpeg","data":"/9g="}]}}`,
		`{"realtimeInput":{"mediaChunks":[{"mimeType":"image/jpeg","data":"/9k="}]}}`,
	} {
		if err := wantFrame(ctx, c, expected); err != nil {
			return err
		}
	}
	for _, frame := range []string{
		`{"voiceActivity":{"type":"ACTIVITY_START","audioOffset":"0.01s"}}`,
		`{"serverContent":{"inputTranscription":{"text":"find it"}}}`,
		`{"voiceActivity":{"type":"ACTIVITY_END","audioOffset":"0.7s"}}`,
		`{"serverContent":{"inputTranscription":{"finished":true}}}`,
		`{"toolCall":{"functionCalls":[{"id":"call-1","name":"lookup","args":{"n":1}}]}}`,
	} {
		if err := wsjson.Write(ctx, c, json.RawMessage(frame)); err != nil {
			return err
		}
	}
	if err := wantFrame(ctx, c, `{"toolResponse":{"functionResponses":[{"id":"call-1","name":"lookup","response":{"value":3}}]}}`); err != nil {
		return err
	}
	if err := wsjson.Write(ctx, c, json.RawMessage(`{"serverContent":{"modelTurn":{"parts":[{"text":"private","thought":true},{"inlineData":{"mimeType":"audio/pcm;rate=24000","data":"AwQ="}},{"inlineData":{"mimeType":"audio/pcm;rate=24000","data":"BQY="}},{"text":"found"}]},"turnComplete":true}}`)); err != nil {
		return err
	}
	// Input ASR may trail a new response's first audio frame. It is data,
	// never a VAD trigger for that response.
	if err := wsjson.Write(ctx, c, json.RawMessage(`{"serverContent":{"modelTurn":{"parts":[{"inlineData":{"mimeType":"audio/pcm","data":"Bwg="}}]}}}`)); err != nil {
		return err
	}
	if err := wsjson.Write(ctx, c, json.RawMessage(`{"serverContent":{"inputTranscription":{"text":"Again","finished":true}}}`)); err != nil {
		return err
	}
	if err := wantFrame(ctx, c, `{"clientContent":{"turnComplete":false}}`); err != nil {
		return err
	}
	return wsjson.Write(ctx, c, json.RawMessage(`{"serverContent":{"interrupted":true}}`))
}

func TestLiveMultimodalCall(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	peer := make(chan error, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RequestURI() != "/proxy/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent" || r.Header.Get("x-goog-api-key") != "fixture-key" {
			http.Error(w, "unexpected upgrade", http.StatusBadRequest)
			return
		}
		c, err := websocket.Accept(w, r, nil)
		if err == nil {
			defer c.CloseNow()
			err = livePeer(ctx, c)
		}
		peer <- err
		if err != nil {
			t.Error(err)
		}
	}))
	defer srv.Close()
	ep := liveEndpoint(srv.URL + "/proxy")
	p, err := gemini.NewLive(ep, srv.Client(), func(string) string { return "fixture-key" })
	if err != nil {
		t.Fatal(err)
	}
	session, err := p.Open(ctx, model.RealtimeOptions{Mode: model.Video, ServerVAD: true, Instructions: "Answer briefly",
		Context: []model.Message{{Role: api.User, Parts: []model.Part{{Text: "Previous turn"}}}},
		Tools:   []model.ToolDefinition{{Name: "lookup", Parameters: json.RawMessage(`{"type":"object"}`)}}})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	send := func(e model.RealtimeEvent) {
		t.Helper()
		if err := session.Send(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	next := func(kind model.MediaKind) model.RealtimeEvent {
		t.Helper()
		e, err := session.Receive(ctx)
		if err != nil || e.Kind != kind {
			t.Fatalf("got %s, %v; want %s", e.Kind, err, kind)
		}
		return e
	}
	send(model.RealtimeEvent{Kind: model.AudioChunk, Format: model.MediaFormat{SampleRateHz: 16000}, Data: []byte{1, 2}})
	send(model.RealtimeEvent{Kind: model.VideoFrame, Data: []byte{0xff, 0xd8}})
	send(model.RealtimeEvent{Kind: model.ScreenFrame, Data: []byte{0xff, 0xd9}})
	next(model.SpeechStart)
	next(model.TranscriptDelta)
	next(model.SpeechEnd)
	if e := next(model.TranscriptFinal); e.Role != api.User || e.Text != "find it" {
		t.Fatal(e)
	}
	call := next(model.ToolCallReady).ToolCall
	if call == nil || call.ID != "call-1" || call.Name != "lookup" || call.Arguments != `{"n":1}` {
		t.Fatal(call)
	}
	send(model.RealtimeEvent{Kind: model.ToolResultSubmit, ToolResult: &model.ToolResult{CallID: call.ID, Output: json.RawMessage(`{"value":3}`)}})
	audio := next(model.AudioChunk)
	if !bytes.Equal(audio.Data, []byte{3, 4}) || audio.Format.SampleRateHz != 24000 || audio.TurnID == "" || audio.TTFA == nil || *audio.TTFA < 0 {
		t.Fatal(audio)
	}
	if e := next(model.AudioChunk); e.TTFA != nil || e.TurnID != audio.TurnID {
		t.Fatal("audio latency reported twice", e)
	}
	if e := next(model.TranscriptDelta); e.Text != "found" || e.TurnID != audio.TurnID {
		t.Fatal(e)
	}
	next(model.AudioDone)
	if e := next(model.TranscriptFinal); e.Text != "found" || e.TurnID != audio.TurnID {
		t.Fatal(e)
	}
	second := next(model.AudioChunk)
	if second.TurnID == audio.TurnID {
		t.Fatal("distinct answers shared an item ID")
	}
	next(model.TranscriptDelta)
	if e := next(model.TranscriptFinal); e.Role != api.User || e.Text != "Again" {
		t.Fatal(e)
	}
	send(model.RealtimeEvent{Kind: model.Interrupt, TurnID: second.TurnID})
	if e := next(model.AudioClear); e.TurnID != second.TurnID {
		t.Fatal(e)
	}
	if err := <-peer; err != nil {
		t.Fatal(err)
	}
}

func TestLiveCloseReleasesBothDirectionsAndSlot(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	stop := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		if _, _, err := c.Read(ctx); err != nil {
			return
		}
		if err := wsjson.Write(ctx, c, json.RawMessage(`{"setupComplete":{}}`)); err != nil {
			return
		}
		select {
		case <-stop:
		case <-ctx.Done():
		}
	}))
	defer srv.Close()
	defer close(stop)
	ep := liveEndpoint(srv.URL)
	ep.Protocol = "gemini_live"
	p, err := gemini.NewLive(ep, srv.Client(), func(string) string { return "key" })
	if err != nil {
		t.Fatal(err)
	}
	s, err := p.Open(ctx, model.RealtimeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := p.Open(ctx, model.RealtimeOptions{}); !errors.Is(err, api.ErrQuotaExceeded) {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	writing := make(chan struct{})
	go func() {
		chunk := model.RealtimeEvent{Kind: model.AudioChunk, Data: make([]byte, 1<<20)}
		close(writing)
		for {
			if err := s.Send(ctx, chunk); err != nil {
				results <- err
				return
			}
		}
	}()
	go func() { _, err := s.Receive(ctx); results <- err }()
	<-writing
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		select {
		case err := <-results:
			if err == nil {
				t.Fatal("I/O succeeded after Close")
			}
		case <-ctx.Done():
			t.Fatal("Close did not release I/O")
		}
	}
	reopened, err := p.Open(ctx, model.RealtimeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	reopened.Close()
}

func TestLiveManualTurnsAndCancelledTool(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	peer := make(chan error, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err == nil {
			defer c.CloseNow()
			err = manualTurnPeer(ctx, c)
		}
		peer <- err
	}))
	defer srv.Close()
	p, err := gemini.NewLive(liveEndpoint(srv.URL), srv.Client(), func(string) string { return "fixture-key" })
	if err != nil {
		t.Fatal(err)
	}
	s, err := p.Open(ctx, model.RealtimeOptions{Tools: []model.ToolDefinition{{Name: "lookup", Parameters: json.RawMessage(`{"type":"object"}`)}}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, e := range []model.RealtimeEvent{
		{Kind: model.AudioChunk, Data: []byte{1, 2}}, {Kind: model.CommitAudio},
	} {
		if err := s.Send(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	e, err := s.Receive(ctx)
	if err != nil || e.Kind != model.ToolBatchReady || len(e.ToolCalls) != 2 {
		t.Fatal(e, err)
	}
	// The following turn boundary proves the receiver has already processed
	// the earlier cancellation when the tool executor submits its results.
	if e, err := s.Receive(ctx); err != nil || e.Kind != model.AudioDone {
		t.Fatal(e, err)
	}
	for _, call := range e.ToolCalls {
		if err := s.Send(ctx, model.RealtimeEvent{Kind: model.ToolResultSubmit, ToolResult: &model.ToolResult{CallID: call.ID, Output: json.RawMessage(`{"v":1}`)}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-peer; err != nil {
		t.Fatal(err)
	}
}

func manualTurnPeer(ctx context.Context, c *websocket.Conn) error {
	var setup struct {
		Setup struct {
			RealtimeInputConfig struct{ AutomaticActivityDetection struct{ Disabled bool } }
		}
	}
	if err := wsjson.Read(ctx, c, &setup); err != nil {
		return err
	}
	if !setup.Setup.RealtimeInputConfig.AutomaticActivityDetection.Disabled {
		return errors.New("manual turn enabled upstream VAD")
	}
	if err := wsjson.Write(ctx, c, json.RawMessage(`{"setupComplete":{}}`)); err != nil {
		return err
	}
	for _, want := range []string{
		`{"realtimeInput":{"activityStart":{}}}`,
		`{"realtimeInput":{"mediaChunks":[{"mimeType":"audio/pcm;rate=24000","data":"AQI="}]}}`,
		`{"realtimeInput":{"activityEnd":{}}}`,
	} {
		if err := wantFrame(ctx, c, want); err != nil {
			return err
		}
	}
	for _, frame := range []string{
		`{"toolCall":{"functionCalls":[{"id":"stale","name":"lookup","args":{}},{"id":"current","name":"lookup","args":{}}]}}`,
		`{"toolCallCancellation":{"ids":["stale"]}}`,
		`{"serverContent":{"turnComplete":true}}`,
	} {
		if err := wsjson.Write(ctx, c, json.RawMessage(frame)); err != nil {
			return err
		}
	}
	return wantFrame(ctx, c, `{"toolResponse":{"functionResponses":[{"id":"current","name":"lookup","response":{"v":1}}]}}`)
}

func TestLiveRejectsUnsafeOriginsAndRedactsCloseReason(t *testing.T) {
	for _, origin := range []string{"http://external.test", "ws://external.test", "https://user:secret@external.test", "wss://external.test?key=secret"} {
		if _, err := gemini.NewLive(liveEndpoint(origin), nil, nil); err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatal("unsafe origin accepted or exposed")
		}
	}
	for _, origin := range []string{"", "https://upstream.test", "wss://upstream.test", "ws://[::1]"} {
		if _, err := gemini.NewLive(liveEndpoint(origin), nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err == nil {
			defer c.CloseNow()
			_, _, _ = c.Read(r.Context())
			_ = c.Close(websocket.StatusPolicyViolation, r.Header.Get("x-goog-api-key"))
		}
	}))
	defer srv.Close()
	p, err := gemini.NewLive(liveEndpoint(srv.URL), srv.Client(), func(string) string { return "secret-value" })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Open(t.Context(), model.RealtimeOptions{}); err == nil || strings.Contains(err.Error(), "secret-value") {
		t.Fatal("setup rejection lost or exposed credential")
	}
}
