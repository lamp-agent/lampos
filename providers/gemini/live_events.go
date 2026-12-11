package gemini

import (
	"context"
	"encoding/base64"
	"errors"
	"mime"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket/wsjson"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"go.opentelemetry.io/otel/trace"
)

type liveTranscription struct {
	Text     string
	Finished bool
}

type liveContent struct {
	ModelTurn                               content
	InputTranscription, OutputTranscription *liveTranscription
	TurnComplete, Interrupted               bool
}

type liveFrame struct {
	VoiceActivity        *struct{ Type, AudioOffset string }
	ServerContent        *liveContent
	ToolCall             *struct{ FunctionCalls []functionCall }
	ToolCallCancellation *struct{ IDs []string }
	Error                *wireError
}

func (s *liveSession) Receive(ctx context.Context) (model.RealtimeEvent, error) {
	for {
		if err := ctx.Err(); err != nil {
			return model.RealtimeEvent{}, err
		}
		if err := s.life.Err(); err != nil {
			return model.RealtimeEvent{}, err
		}
		if len(s.ready) != 0 {
			e := s.ready[0]
			s.ready[0] = model.RealtimeEvent{}
			s.ready = s.ready[1:]
			return e, nil
		}
		var frame liveFrame
		if err := wsjson.Read(ctx, s.conn, &frame); err != nil {
			return model.RealtimeEvent{}, liveIOError(ctx, err)
		}
		if frame.Error != nil {
			return model.RealtimeEvent{}, frame.Error.fault()
		}
		if a := frame.VoiceActivity; a != nil {
			s.activity(a.Type, a.AudioOffset)
		}
		if frame.ServerContent != nil {
			if err := s.readContent(frame.ServerContent); err != nil {
				return model.RealtimeEvent{}, err
			}
		}
		if frame.ToolCall != nil {
			if err := s.readCalls(frame.ToolCall.FunctionCalls); err != nil {
				return model.RealtimeEvent{}, err
			}
			s.fragment(false)
		}
		if cancel := frame.ToolCallCancellation; cancel != nil {
			s.mu.Lock()
			for _, id := range cancel.IDs {
				if _, known := s.calls[id]; known {
					s.calls[id] = ""
				}
			}
			s.mu.Unlock()
		}
	}
}

func (s *liveSession) event(kind model.MediaKind, role api.Role) model.RealtimeEvent {
	e := model.RealtimeEvent{Kind: kind, Role: role}
	if role == api.User {
		e.TurnID = "gemini-user-" + strconv.FormatUint(s.userTurn, 10)
	} else {
		e.TurnID = "gemini-model-" + strconv.FormatUint(s.turn, 10)
		e.ResponseID = e.TurnID
	}
	return e
}

func (s *liveSession) transcript(text string, role api.Role) error {
	if text == "" {
		return nil
	}
	b := &s.modelText
	if role == api.User {
		b = &s.userText
	}
	if len(text) > (256<<10)-b.Len() {
		return errors.New("Gemini Live transcript exceeds turn limit")
	}
	b.WriteString(text)
	if role == api.Assistant {
		s.fragment(false)
	}
	e := s.event(model.TranscriptDelta, role)
	e.Text = text
	s.ready = append(s.ready, e)
	return nil
}

func (s *liveSession) finishUser() {
	if s.userText.Len() > 0 {
		e := s.event(model.TranscriptFinal, api.User)
		e.Text = s.userText.String()
		s.ready = append(s.ready, e)
	} else if s.userStarted {
		s.ready = append(s.ready, s.event(model.UserTurnDiscarded, api.User))
	}
	s.userText.Reset()
	s.userStarted, s.userEnded = false, false
	s.userTurn++
}

func (s *liveSession) activity(kind, offset string) {
	var event model.MediaKind
	switch kind {
	case "ACTIVITY_START":
		if s.userStarted {
			s.finishUser()
		}
		s.userStarted, event = true, model.SpeechStart
	case "ACTIVITY_END":
		if !s.userStarted || s.userEnded {
			return
		}
		s.userEnded, event = true, model.SpeechEnd
		s.awaitResponse()
	default:
		return
	}
	e := s.event(event, api.User)
	e.Offset, _ = time.ParseDuration(offset)
	s.ready = append(s.ready, e)
}

func (s *liveSession) readContent(c *liveContent) error {
	if c.Interrupted {
		clear := s.event(model.AudioClear, api.Assistant)
		s.mu.Lock()
		s.lastInterrupt = clear.TurnID
		s.mu.Unlock()
		s.ready = append(s.ready, clear)
		s.modelText.Reset()
	}
	if t := c.InputTranscription; t != nil {
		if err := s.transcript(t.Text, api.User); err != nil {
			return err
		}
		if t.Finished {
			s.finishUser()
		}
	}
	if len(c.ModelTurn.Parts) > 1024 {
		return errors.New("too many Gemini Live content parts")
	}
	for _, p := range c.ModelTurn.Parts {
		if p.Thought {
			continue
		}
		if p.Text != nil && c.OutputTranscription == nil {
			if err := s.transcript(*p.Text, api.Assistant); err != nil {
				return err
			}
		}
		if p.InlineData != nil {
			e := s.event(model.AudioChunk, api.Assistant)
			media, params, err := mime.ParseMediaType(p.InlineData.MIME)
			if err != nil || media != "audio/pcm" || (params["rate"] != "" && params["rate"] != "24000") {
				return errors.New("unexpected Gemini Live audio format")
			}
			e.Data, err = base64.StdEncoding.DecodeString(p.InlineData.Data)
			if err != nil || len(e.Data) == 0 || len(e.Data)%2 != 0 {
				return errors.New("invalid Gemini Live audio payload")
			}
			e.Format = model.MediaFormat{MIME: "audio/pcm", Channels: 1, SampleRateHz: 24000}
			e.TTFA = s.fragment(true)
			s.ready = append(s.ready, e)
		}
	}
	if t := c.OutputTranscription; t != nil {
		if err := s.transcript(t.Text, api.Assistant); err != nil {
			return err
		}
	}
	if c.TurnComplete {
		if s.userText.Len() > 0 && (!s.userStarted || s.userEnded) {
			s.finishUser()
		}
		s.ready = append(s.ready, s.event(model.AudioDone, api.Assistant))
		if text := s.modelText.String(); strings.TrimSpace(text) != "" {
			e := s.event(model.TranscriptFinal, api.Assistant)
			e.Text = text
			s.ready = append(s.ready, e)
		}
		s.modelText.Reset()
		s.turn++
		s.endResponse(nil)
	}
	return nil
}

// Live has no response-created message. Use the observed end of speech or
// client dispatch as the latency origin when the server supplies one.
func (s *liveSession) awaitResponse() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.life.Err() != nil || !s.responseStarted.IsZero() || s.gotFragment {
		return
	}
	s.responseStarted = time.Now()
	if telemetry.Enabled() {
		_, s.responseSpan = telemetry.StartGenAI(s.life, "chat", "gemini", s.modelName)
	}
}

func (s *liveSession) fragment(audio bool) *time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	elapsed := now.Sub(s.responseStarted)
	if !s.gotFragment {
		s.gotFragment = true
		if span := s.responseSpan; span != nil {
			telemetry.FirstToken(span, now)
			telemetry.RecordTTFT(trace.ContextWithSpan(s.life, span), elapsed)
		}
	}
	if !audio || s.gotAudio {
		return nil
	}
	s.gotAudio = true
	if s.responseStarted.IsZero() {
		return nil
	}
	if span := s.responseSpan; span != nil {
		telemetry.RecordTTFA(trace.ContextWithSpan(s.life, span), elapsed)
	}
	return &elapsed
}

func (s *liveSession) endResponse(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.responseSpan != nil {
		telemetry.End(s.responseSpan, err)
		s.responseSpan = nil
	}
	s.responseStarted = time.Time{}
	s.gotFragment, s.gotAudio = false, false
}

func (s *liveSession) readCalls(in []functionCall) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(in) == 0 || len(in)+len(s.calls) > 256 {
		return errors.New("invalid Gemini Live tool batch size")
	}
	calls := make([]model.ToolCall, 0, len(in))
	for _, f := range in {
		if _, known := s.calls[f.ID]; known || f.ID == "" || f.Name == "" {
			return errors.New("invalid Gemini Live function call")
		}
		args, err := objectArguments(f.Args)
		if err != nil {
			return err
		}
		s.calls[f.ID] = f.Name
		calls = append(calls, model.ToolCall{ID: f.ID, Name: f.Name, Arguments: string(args)})
	}
	e := s.event(model.ToolBatchReady, api.Assistant)
	if len(calls) == 1 {
		e.Kind, e.ToolCall = model.ToolCallReady, &calls[0]
	} else {
		e.ToolCalls = calls
	}
	s.ready = append(s.ready, e)
	return nil
}
