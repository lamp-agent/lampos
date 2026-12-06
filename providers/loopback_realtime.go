package providers

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/lamp-agent/lampos/api"
)

// RealtimeScriptStep releases its output only when the specified client event
// arrives. An empty On at the start emits the initial server greeting.
type RealtimeScriptStep struct {
	On   MediaKind
	Emit []RealtimeEvent
}

// ScriptedLoopback makes independent full-duplex sessions. The default
// microphone fixture uses a deterministic tone and captions for offline use.
type ScriptedLoopback struct{ steps []RealtimeScriptStep }

func NewScriptedLoopback(steps ...RealtimeScriptStep) *ScriptedLoopback {
	p := &ScriptedLoopback{}
	for _, step := range steps {
		events := make([]RealtimeEvent, len(step.Emit))
		for i, e := range step.Emit {
			events[i] = copyRealtimeEvent(e)
		}
		p.steps = append(p.steps, RealtimeScriptStep{step.On, events})
	}
	return p
}

type scriptSession struct {
	life           context.Context
	cancel         context.CancelFunc
	steps          []RealtimeScriptStep
	step           int
	mu             sync.Mutex
	pending        []RealtimeEvent
	notify         chan struct{}
	mode           CallMode
	serverVAD      bool
	mounted        map[string]bool
	turn           int
	assistant      int
	speaking       bool
	silenceSamples int
	clockCalled    bool
	waiting        string
	active         string
}

func (p *ScriptedLoopback) Open(ctx context.Context, o RealtimeOptions) (RealtimeSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if o.Mode != Voice && o.Mode != Video {
		return nil, errors.New("unknown scripted call mode")
	}
	life, cancel := context.WithCancel(ctx)
	s := &scriptSession{steps: p.steps, life: life, cancel: cancel, mode: o.Mode, serverVAD: o.ServerVAD, notify: make(chan struct{}, 1)}
	s.mount(o.Tools)
	if len(s.steps) > 0 && s.steps[0].On == "" {
		if err := s.emit(s.steps[0].Emit); err != nil {
			cancel()
			return nil, err
		}
		s.step++
	}
	return s, nil
}

func (s *scriptSession) mount(defs []ToolDefinition) {
	s.mounted = make(map[string]bool, len(defs))
	for _, def := range defs {
		s.mounted[def.Name] = true
	}
}

func (s *scriptSession) emit(events []RealtimeEvent) error {
	if len(s.pending)+len(events) > 128 {
		return errors.New("scripted realtime output queue is full")
	}
	for _, e := range events {
		if e.ToolCall != nil && !s.mounted[e.ToolCall.Name] {
			return errors.New("scripted tool was not mounted")
		}
		for _, c := range e.ToolCalls {
			if !s.mounted[c.Name] {
				return errors.New("scripted tool batch was not mounted")
			}
		}
	}
	for _, e := range events {
		s.pending = append(s.pending, copyRealtimeEvent(e))
	}
	select {
	case s.notify <- struct{}{}:
	default:
	}
	return nil
}

func (s *scriptSession) Send(ctx context.Context, e RealtimeEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.life.Err() != nil {
		return io.EOF
	}
	switch e.Kind {
	case SetMode:
		if e.Mode != Voice && e.Mode != Video {
			return errors.New("invalid scripted call mode")
		}
		s.mode = e.Mode
	case UpdateTools:
		s.mount(e.Tools)
	case VideoFrame, ScreenFrame:
		if s.mode != Video {
			return errors.New("vision is disabled")
		}
	case Interrupt:
		if e.TurnID != "" {
			s.pending = slices.DeleteFunc(s.pending, func(out RealtimeEvent) bool {
				return out.TurnID == e.TurnID && out.Role == api.Assistant
			})
		}
	}
	if len(s.steps) > 0 {
		if s.step < len(s.steps) && s.steps[s.step].On == e.Kind {
			if err := s.emit(s.steps[s.step].Emit); err != nil {
				return err
			}
			s.step++
		}
		return nil
	}
	switch e.Kind {
	case AudioChunk:
		return s.microphone(e)
	case CommitAudio:
		return s.finishMicrophone()
	case Announce:
		if e.Text == "" {
			return errors.New("empty fixture announcement")
		}
		return s.answer(e.Text)
	case Interrupt:
		if s.active == "" || (e.TurnID != "" && e.TurnID != s.active) {
			return nil
		}
		item := s.active
		s.active = ""
		return s.emit([]RealtimeEvent{{Kind: Interrupt, Role: api.Assistant, TurnID: item, ResponseID: e.ResponseID}})
	case ToolResultSubmit:
		if e.ToolResult == nil || s.waiting == "" || e.ToolResult.CallID != s.waiting || !json.Valid(e.ToolResult.Output) {
			return errors.New("unknown scripted tool result")
		}
		s.waiting = ""
		return s.answer("The fixture tool returned. This is the offline call response.")
	case UpdateTools, SetMode, VideoFrame, ScreenFrame, PlaybackAck:
		return nil
	default:
		return fmt.Errorf("unsupported scripted input %q", e.Kind)
	}
}

func (s *scriptSession) microphone(e RealtimeEvent) error {
	if len(e.Data) == 0 || len(e.Data)%2 != 0 || (e.Format.SampleRateHz != 0 && e.Format.SampleRateHz != 24000) ||
		(e.Format.Channels != 0 && e.Format.Channels != 1) ||
		(e.Format.MIME != "" && e.Format.MIME != "audio/pcm" && e.Format.MIME != "audio/pcm16") {
		return errors.New("scripted microphone expects 24 kHz mono PCM16")
	}
	voiced := false
	for i := 0; i < len(e.Data); i += 2 {
		x := int16(binary.LittleEndian.Uint16(e.Data[i:]))
		if x > 400 || x < -400 {
			voiced = true
			break
		}
	}
	if voiced {
		s.silenceSamples = 0
		if !s.speaking {
			s.speaking = true
			s.turn++
			user := fmt.Sprintf("fixture-user-%d", s.turn)
			return s.emit([]RealtimeEvent{{Kind: SpeechStart, Role: api.User, TurnID: user},
				{Kind: TranscriptDelta, Role: api.User, TurnID: user, Text: "Fixture microphone"}})
		}
	} else if s.speaking && s.serverVAD {
		s.silenceSamples += len(e.Data) / 2
		if s.silenceSamples >= 4800 {
			return s.finishMicrophone()
		}
	}
	return nil
}

func (s *scriptSession) finishMicrophone() error {
	if !s.speaking {
		return nil
	}
	s.speaking = false
	user := fmt.Sprintf("fixture-user-%d", s.turn)
	if err := s.emit([]RealtimeEvent{{Kind: SpeechEnd, Role: api.User, TurnID: user},
		{Kind: TranscriptFinal, Role: api.User, TurnID: user, Text: fmt.Sprintf("Fixture microphone turn %d.", s.turn)}}); err != nil {
		return err
	}
	if !s.clockCalled && s.mounted["current_time"] {
		s.clockCalled = true
		s.waiting = fmt.Sprintf("fixture-clock-%d", s.turn)
		return s.emit([]RealtimeEvent{{Kind: ToolCallReady, Role: api.Assistant, TurnID: "fixture-tool-turn",
			ToolCall: &ToolCall{ID: s.waiting, Name: "current_time", Arguments: "{}"}}})
	}
	return s.answer("I heard your microphone. This is the offline call response.")
}

func (s *scriptSession) answer(text string) error {
	s.assistant++
	item := fmt.Sprintf("fixture-assistant-%d", s.assistant)
	response := fmt.Sprintf("fixture-response-%d", s.assistant)
	s.active = item
	evt := func(k MediaKind) RealtimeEvent {
		return RealtimeEvent{Kind: k, Role: api.Assistant, TurnID: item, ResponseID: response}
	}
	part := evt(TranscriptDelta)
	part.Text = text
	events := []RealtimeEvent{part}
	// A short audible pulse train is a fixture signal, not synthesized speech.
	for chunk := 0; chunk < 4; chunk++ {
		audio := evt(AudioChunk)
		audio.Format = MediaFormat{MIME: "audio/pcm", SampleRateHz: 24000, Channels: 1}
		audio.Data = make([]byte, 9600)
		for i := range 4800 {
			if i%120 < 60 {
				binary.LittleEndian.PutUint16(audio.Data[2*i:], 900)
			}
		}
		events = append(events, audio)
	}
	final := evt(TranscriptFinal)
	final.Text = text
	return s.emit(append(events, evt(AudioDone), final))
}

func (s *scriptSession) Receive(ctx context.Context) (RealtimeEvent, error) {
	for {
		if err := ctx.Err(); err != nil {
			return RealtimeEvent{}, err
		}
		if s.life.Err() != nil {
			return RealtimeEvent{}, io.EOF
		}
		s.mu.Lock()
		if len(s.pending) != 0 {
			e := s.pending[0]
			s.pending[0] = RealtimeEvent{}
			s.pending = s.pending[1:]
			s.mu.Unlock()
			return e, nil
		}
		s.mu.Unlock()
		select {
		case <-s.notify:
		case <-s.life.Done():
			return RealtimeEvent{}, io.EOF
		case <-ctx.Done():
			return RealtimeEvent{}, ctx.Err()
		}
	}
}

func (s *scriptSession) Close() error { s.cancel(); return nil }

func (s *scriptSession) ReplaceToolOutputs(ctx context.Context, _ []ToolOutputEdit) error {
	if s.life.Err() != nil {
		return io.EOF
	}
	return ctx.Err() // The fixture retains no model history.
}
