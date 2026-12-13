package gemini

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"go.opentelemetry.io/otel/trace"
)

const livePath = "/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent"

type liveProvider struct {
	endpoint model.Endpoint
	url      string
	http     *http.Client
	lookup   func(string) string
	slots    chan struct{}
}

func NewLive(e model.Endpoint, httpClient *http.Client, lookup func(string) string) (model.RealtimeProvider, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}
	if (e.Protocol != "gemini-live" && e.Protocol != "gemini_live") || !validModel(e.Model) {
		return nil, errors.New("expected a Gemini Live endpoint and model")
	}
	base := e.BaseURL
	if base == "" {
		base = model.DefaultGeminiLiveOrigin
	}
	u, err := url.Parse(base)
	if err != nil {
		return nil, errors.New("invalid Gemini Live origin")
	}
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	}
	if !strings.HasSuffix(u.Path, livePath) {
		u = u.JoinPath(livePath)
	}
	if lookup == nil {
		lookup = os.Getenv
	}
	return &liveProvider{e, u.String(), model.EndpointClient(httpClient), lookup, make(chan struct{}, e.MaxConcurrency)}, nil
}

type liveSession struct {
	conn    *websocket.Conn
	life    context.Context
	release func()
	once    sync.Once

	// Pending function IDs and interruption acknowledgements cross between
	// the single sender and single receiver.
	mu                    sync.Mutex
	calls                 map[string]string
	lastInterrupt         string
	modelName             string
	responseStarted       time.Time
	responseSpan          trace.Span
	gotFragment, gotAudio bool

	mode           model.CallMode
	inputRate      int
	manualActivity bool
	inputActive    bool

	turn                   uint64
	userTurn               uint64
	userStarted, userEnded bool
	userText, modelText    strings.Builder
	ready                  []model.RealtimeEvent
}

type liveObject = map[string]any

func pcmRate(f model.MediaFormat, fallback int) (int, error) {
	rate := f.SampleRateHz
	if rate == 0 {
		rate = fallback
	}
	if (f.MIME != "" && f.MIME != "audio/pcm" && f.MIME != "audio/pcm16") ||
		(f.Channels != 0 && f.Channels != 1) || rate < 8000 || rate > 192000 {
		return 0, errors.New("expected mono PCM audio")
	}
	return rate, nil
}

func (p *liveProvider) Open(ctx context.Context, o model.RealtimeOptions) (model.RealtimeSession, error) {
	if err := model.RequireLiveEndpoint(ctx); err != nil {
		return nil, err
	}
	if o.Budget != nil {
		return nil, errors.New("Gemini Live does not support per-response budget admission")
	}
	if o.Mode == "" {
		o.Mode = model.Voice
	}
	if o.Mode != model.Voice && o.Mode != model.Video {
		return nil, errors.New("invalid Gemini Live call mode")
	}
	inputRate, err := pcmRate(o.AudioIn, 24000)
	if err != nil {
		return nil, err
	}
	if rate, err := pcmRate(o.AudioOut, 24000); err != nil || rate != 24000 {
		return nil, errors.New("Gemini Live outputs 24 kHz mono PCM")
	}
	history, err := historyRequest(p.endpoint.Model, model.ChatRequest{Messages: o.Context})
	if err != nil {
		return nil, err
	}
	generation := liveObject{"responseModalities": []string{"AUDIO"}}
	voice := o.Voice
	if voice == "" {
		voice = p.endpoint.Voice
	}
	if voice != "" {
		generation["speechConfig"] = liveObject{"voiceConfig": liveObject{"prebuiltVoiceConfig": liveObject{"voiceName": voice}}}
	}
	setup := liveObject{
		"model": "models/" + strings.TrimPrefix(p.endpoint.Model, "models/"), "generationConfig": generation,
		"inputAudioTranscription": liveObject{}, "outputAudioTranscription": liveObject{},
	}
	if !o.ServerVAD {
		setup["realtimeInputConfig"] = liveObject{"automaticActivityDetection": liveObject{"disabled": true}}
	}
	if o.Instructions != "" {
		if history.System == nil {
			history.System = &content{}
		}
		history.System.Parts = append([]part{{Text: &o.Instructions}}, history.System.Parts...)
	}
	if history.System != nil {
		setup["systemInstruction"] = history.System
	}
	if len(history.Contents) > 0 {
		setup["historyConfig"] = liveObject{"initialHistoryInClientContent": true}
	}
	defs, _, err := toolDefinitions(o.Tools, nil)
	if err != nil {
		return nil, err
	}
	if len(defs) > 0 {
		setup["tools"] = defs
	}
	headers := make(http.Header)
	if p.endpoint.APIKeyEnv != "" {
		key := p.lookup(p.endpoint.APIKeyEnv)
		if key == "" {
			return nil, errors.New("missing configured Gemini credential")
		}
		headers.Set("x-goog-api-key", key)
	}
	life, cancel := context.WithTimeout(ctx, p.endpoint.Timeout)
	if err := model.AcquireSlot(life, p.slots); err != nil {
		cancel()
		return nil, err
	}
	release := func() { cancel(); <-p.slots }
	conn, resp, err := websocket.Dial(life, p.url, &websocket.DialOptions{HTTPClient: p.http, HTTPHeader: headers})
	if err != nil {
		defer release()
		if resp != nil {
			if resp.Body != nil {
				_ = resp.Body.Close()
			}
			return nil, fault.UpstreamHTTP(resp.StatusCode, 0, nil)
		}
		return nil, liveIOError(life, err)
	}
	conn.SetReadLimit(16 << 20)
	s := &liveSession{
		conn: conn, life: life, release: release, mode: o.Mode, inputRate: inputRate,
		manualActivity: !o.ServerVAD, modelName: strings.TrimPrefix(p.endpoint.Model, "models/"), turn: 1, userTurn: 1, calls: make(map[string]string),
	}
	context.AfterFunc(life, func() { _ = s.Close() })
	if err := s.write(life, liveObject{"setup": setup}); err != nil {
		s.Close()
		return nil, err
	}
	var ack struct {
		SetupComplete *struct{}
		Error         *wireError
	}
	if err := wsjson.Read(life, conn, &ack); err != nil {
		err = liveIOError(life, err)
		s.Close()
		return nil, err
	}
	if ack.Error != nil || ack.SetupComplete == nil {
		s.Close()
		if ack.Error != nil {
			return nil, ack.Error.fault()
		}
		return nil, errors.New("Gemini Live did not acknowledge setup")
	}
	if len(history.Contents) > 0 {
		if err := s.write(life, liveObject{"clientContent": liveObject{"turns": history.Contents, "turnComplete": true}}); err != nil {
			s.Close()
			return nil, err
		}
	}
	return s, nil
}

// Remote close reasons and upgrade errors can include server-controlled text.
func liveIOError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	switch websocket.CloseStatus(err) {
	case websocket.StatusNormalClosure, websocket.StatusGoingAway:
		return io.EOF
	}
	return errors.New("Gemini Live connection failed")
}

func (s *liveSession) write(ctx context.Context, frame liveObject) error {
	if err := wsjson.Write(ctx, s.conn, frame); err != nil {
		return liveIOError(ctx, err)
	}
	return nil
}

func (s *liveSession) Send(ctx context.Context, e model.RealtimeEvent) error {
	if err := model.RequireLiveEndpoint(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.life.Err(); err != nil {
		return err
	}
	var mime string
	switch e.Kind {
	case model.AudioChunk:
		rate, err := pcmRate(e.Format, s.inputRate)
		if err != nil || len(e.Data) == 0 || len(e.Data)%2 != 0 {
			return errors.New("invalid Gemini Live PCM chunk")
		}
		if s.manualActivity && !s.inputActive {
			if err := s.write(ctx, liveObject{"realtimeInput": liveObject{"activityStart": liveObject{}}}); err != nil {
				return err
			}
			s.inputActive = true
		}
		mime = "audio/pcm;rate=" + strconv.Itoa(rate)
	case model.VideoFrame, model.ScreenFrame:
		if s.mode != model.Video || len(e.Data) == 0 || (e.Format.MIME != "" && e.Format.MIME != "image/jpeg" && e.Format.MIME != "image/png") {
			return errors.New("expected a video call image")
		}
		mime = e.Format.MIME
		if mime == "" {
			mime = "image/jpeg"
		}
	case model.SetMode:
		if e.Mode != model.Voice && e.Mode != model.Video {
			return errors.New("invalid Gemini Live call mode")
		}
		s.mode = e.Mode
		return nil
	case model.CommitAudio:
		if s.manualActivity {
			if !s.inputActive {
				return errors.New("no Gemini Live audio to commit")
			}
			s.inputActive = false
			s.awaitResponse()
			return s.write(ctx, liveObject{"realtimeInput": liveObject{"activityEnd": liveObject{}}})
		}
		s.awaitResponse()
		return s.write(ctx, liveObject{"realtimeInput": liveObject{"audioStreamEnd": true}})
	case model.Interrupt:
		s.mu.Lock()
		if e.TurnID != "" && e.TurnID == s.lastInterrupt {
			s.mu.Unlock()
			return nil
		}
		s.lastInterrupt = e.TurnID
		s.mu.Unlock()
		// Client content cuts off current generation. Keep the turn open for
		// the new user audio without adding text to the conversation.
		return s.write(ctx, liveObject{"clientContent": liveObject{"turnComplete": false}})
	case model.ToolResultSubmit:
		return s.submitTool(ctx, e.ToolResult)
	case model.Announce:
		if strings.TrimSpace(e.Text) == "" {
			return errors.New("empty task announcement")
		}
		s.awaitResponse()
		return s.write(ctx, liveObject{"clientContent": liveObject{"turns": []content{{Role: "user", Parts: []part{{Text: &e.Text}}}}, "turnComplete": true}})
	case model.UpdateTools:
		return errors.New("Gemini Live tool declarations require a new session")
	default:
		return errors.New("unsupported outgoing Gemini Live event")
	}
	chunk := liveObject{"mimeType": mime, "data": e.Data}
	return s.write(ctx, liveObject{"realtimeInput": liveObject{"mediaChunks": []liveObject{chunk}}})
}

func (s *liveSession) submitTool(ctx context.Context, result *model.ToolResult) error {
	if result == nil || !json.Valid(result.Output) {
		return errors.New("invalid Gemini Live tool result")
	}
	s.mu.Lock()
	name, known := s.calls[result.CallID]
	delete(s.calls, result.CallID)
	s.mu.Unlock()
	if !known {
		return errors.New("unknown Gemini Live tool call")
	}
	if name == "" {
		return nil // The server cancelled this call while the harness was finishing it.
	}
	var response json.RawMessage
	var err error
	switch {
	case result.ProjectedText:
		response, err = json.Marshal(liveObject{"output": result.ModelOutput()})
	case result.IsError:
		response, err = json.Marshal(liveObject{"error": result.Output})
	default:
		response, err = toolOutput([]model.Part{{Text: result.ModelOutput()}})
	}
	if err != nil {
		return err
	}
	reply := functionResponse{ID: result.CallID, Name: name, Response: response}
	s.awaitResponse()
	return s.write(ctx, liveObject{"toolResponse": liveObject{"functionResponses": []functionResponse{reply}}})
}

func (s *liveSession) Close() error {
	s.once.Do(func() {
		_ = s.conn.CloseNow()
		s.release()
		s.endResponse(context.Canceled)
	})
	return nil
}
