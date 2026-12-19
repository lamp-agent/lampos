// Package realtime implements provider-neutral full-duplex model adapters.
package realtime

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"go.opentelemetry.io/otel/trace"
)

type Transcriber interface {
	Transcribe(context.Context, []byte, int) (string, error)
}

type ChatStreamer interface {
	Stream(context.Context, model.ChatRequest, func(model.ChatDelta) error) error
}

type Synthesizer interface {
	Synthesize(context.Context, string, string, func([]byte) error) error
}

type Composed struct {
	asr   Transcriber
	chat  ChatStreamer
	tts   Synthesizer
	voice string
}

func NewComposed(asr Transcriber, chat ChatStreamer, tts Synthesizer, voice string) (*Composed, error) {
	if asr == nil || chat == nil || tts == nil {
		return nil, errors.New("composed realtime requires transcription, chat and speech providers")
	}
	if voice == "" {
		voice = "alloy"
	}
	return &Composed{asr, chat, tts, voice}, nil
}

const (
	maxEvents       = 96
	maxMessages     = 4096
	maxResponseText = 64 << 10
)

type composedSession struct {
	provider              *Composed
	ctx                   context.Context
	cancel                context.CancelFunc
	wg                    sync.WaitGroup
	mu                    sync.Mutex
	changed               chan struct{}
	queue                 []model.RealtimeEvent
	failure               error
	mode                  model.CallMode
	voice                 string
	tools                 []model.ToolDefinition
	history               []model.Message
	seedOffset, seedCount int
	seenCalls             map[string]bool
	pendingCalls          map[string]*toolBatch
	input                 detector
	frames                []string
	sequence              uint64
	requireAck            bool
	recognizing           int
	probing               int
	recognitionTail       chan struct{}
	active                *generation
	last                  *answer
	previous              *answer
	awaiting              map[string]*answer
}

type generation struct {
	ctx           context.Context
	cancel        context.CancelFunc
	user          string
	userIndex     int
	frames        []string
	start         time.Time
	span          trace.Span
	recordedAudio bool
	answer        *answer
	ack           chan struct{}
	batch         *toolBatch
}

type toolBatch struct {
	index   int
	calls   []model.ToolCall
	results map[string]string
}

// Keep only the last two response cursors, so a targeted playback update for
// the interrupted response can arrive while the next utterance is starting.
type answer struct {
	id         string
	index      int
	text       strings.Builder
	audioBytes int64
	first      time.Duration
	sentences  []model.SpokenSentence
	sealed     bool
}

func (p *Composed) Open(ctx context.Context, o model.RealtimeOptions) (model.RealtimeSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d, err := newDetector(o)
	if err != nil {
		return nil, err
	}
	if (o.Mode != model.Video && o.Mode != model.Voice) || len(o.Context) >= maxMessages {
		return nil, api.ErrInvalid
	}
	for _, m := range o.Context {
		switch m.Role {
		case api.User, api.Assistant, api.System, api.Tool:
		default:
			return nil, api.ErrInvalid
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	s := &composedSession{provider: p, ctx: ctx, cancel: cancel, changed: make(chan struct{}), mode: o.Mode, voice: p.voice,
		input: d, tools: slices.Clone(o.Tools), seenCalls: map[string]bool{}, seedCount: len(o.Context), requireAck: o.RequireTurnAck}
	s.pendingCalls = make(map[string]*toolBatch)
	if o.Voice != "" {
		s.voice = o.Voice
	}
	if o.Instructions != "" {
		s.history = append(s.history, textMessage(api.System, o.Instructions))
		s.seedOffset = 1
	}
	s.history = append(s.history, o.Context...)
	return s, nil
}

func textMessage(role api.Role, text string) model.Message {
	return model.Message{Role: role, Parts: []model.Part{{Text: text}}}
}

// Call with mu held. One wakeup channel serves both the receiver waiting for
// data and a producer waiting for free capacity. Cancel never waits for either.
func (s *composedSession) wake()                         { close(s.changed); s.changed = make(chan struct{}) }
func (s *composedSession) enqueue(e model.RealtimeEvent) { s.queue = append(s.queue, e); s.wake() }

func (s *composedSession) Receive(ctx context.Context) (model.RealtimeEvent, error) {
	for {
		if err := ctx.Err(); err != nil {
			return model.RealtimeEvent{}, err
		}
		s.mu.Lock()
		if len(s.queue) > 0 {
			e := s.queue[0]
			s.queue[0] = model.RealtimeEvent{}
			s.queue = s.queue[1:]
			s.wake()
			s.mu.Unlock()
			return e, nil
		}
		notify, err := s.changed, s.failure
		s.mu.Unlock()
		if err != nil {
			return model.RealtimeEvent{}, err
		}
		select {
		case <-notify:
		case <-ctx.Done():
			return model.RealtimeEvent{}, ctx.Err()
		case <-s.ctx.Done():
			return model.RealtimeEvent{}, io.EOF
		}
	}
}

func (s *composedSession) Close() error {
	s.mu.Lock()
	s.cancel()
	s.stopActive()
	s.queue = nil
	s.wake()
	s.mu.Unlock()
	s.wg.Wait()
	return nil
}

func (s *composedSession) Send(ctx context.Context, e model.RealtimeEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.ctx.Err() != nil {
		return io.ErrClosedPipe
	}
	if s.failure != nil {
		return s.failure
	}
	switch e.Kind {
	case model.AudioChunk:
		return s.input.feed(s, e)
	case model.CommitAudio:
		return s.input.commit(s)
	case model.Interrupt:
		if e.Offset < 0 {
			return api.ErrInvalid
		}
		return s.interrupt(e)
	case model.SetMode:
		if e.Mode != model.Video && e.Mode != model.Voice {
			return api.ErrInvalid
		}
		s.mode = e.Mode
		if e.Mode == model.Voice {
			s.frames = nil
			if s.active != nil {
				s.active.frames = nil
			}
		}
	case model.VideoFrame, model.ScreenFrame:
		if s.mode != model.Video || len(e.Data) == 0 || len(e.Data) > 2<<20 || (e.Format.MIME != "image/jpeg" && e.Format.MIME != "image/png") {
			return api.ErrInvalid
		}
		if len(s.frames) == 3 {
			s.frames = s.frames[1:]
		}
		s.frames = append(s.frames, "data:"+e.Format.MIME+";base64,"+base64.StdEncoding.EncodeToString(e.Data))
	case model.UpdateTools:
		s.tools = slices.Clone(e.Tools)
	case model.ToolResultSubmit:
		return s.submit(e.ToolResult)
	case model.Announce:
		// A completed task is untrusted material. Speak the coordinator's
		// prepared announcement verbatim, without interpreting it as a prompt.
		if e.VerbatimSpeech != "" {
			e.Text = e.VerbatimSpeech
		}
		if e.Text == "" || len(e.Text) > maxResponseText {
			return api.ErrInvalid
		}
		if s.active != nil || s.input.user != "" {
			return api.ErrConflict
		}
		g := s.newGeneration("")
		s.newAnswer(g)
		s.launch(g, func() error { return s.announce(g, e.Text) })
	default:
		return fmt.Errorf("%w: unsupported composed realtime event", api.ErrInvalid)
	}
	return nil
}

func (s *composedSession) id(prefix string) string {
	s.sequence++
	return fmt.Sprintf("%s-%d", prefix, s.sequence)
}

func (s *composedSession) newGeneration(user string) *generation {
	ctx, cancel := context.WithCancel(s.ctx)
	g := &generation{ctx: ctx, cancel: cancel, user: user, userIndex: -1}
	if telemetry.Enabled() {
		g.ctx, g.span = telemetry.Start(ctx, "realtime.response")
	}
	g.start = time.Now()
	s.active = g
	return g
}

// Called under the session lock. A tool continuation shares the same turn,
// first audio timestamp and response span.
func (g *generation) stop(err error) {
	g.cancel()
	if g.span != nil {
		telemetry.End(g.span, err)
		g.span = nil
	}
}

func (s *composedSession) newAnswer(g *generation) {
	a := &answer{id: s.id("answer"), index: -1}
	s.previous, s.last = s.last, a
	g.answer = a
}

func (s *composedSession) launch(g *generation, f func() error) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := f(); err != nil {
			s.mu.Lock()
			if s.active == g && g.ctx.Err() == nil {
				s.failure = err
				g.stop(err)
				s.wake()
			}
			s.mu.Unlock()
		}
	}()
}

func (s *composedSession) stopActive() {
	if s.active == nil {
		return
	}
	g := s.active
	g.stop(context.Canceled)
	if g.answer != nil {
		id := g.answer.id
		if g.answer.index < 0 && g.answer.text.Len() > 0 && len(s.history) < maxMessages {
			// Reserve the interrupted reply's position before the next user
			// turn. A later targeted playback report replaces this marker.
			g.answer.index = len(s.history)
			s.history = append(s.history, textMessage(api.Assistant, "[interrupted]"))
		}
		s.queue = slices.DeleteFunc(s.queue, func(e model.RealtimeEvent) bool { return e.TurnID == id })
	}
	s.active = nil
	s.wake()
}

func (s *composedSession) interrupt(e model.RealtimeEvent) error {
	var a *answer
	for _, candidate := range []*answer{s.awaiting[e.TurnID], s.last, s.previous} {
		if candidate != nil && (e.TurnID == "" || e.TurnID == candidate.id) {
			a = candidate
			break
		}
	}
	if e.ContentIndex != 0 || (a != nil && e.ResponseID != "" && e.ResponseID != a.id) {
		return api.ErrInvalid
	}
	if e.TurnID == "" || (s.active != nil && s.active.answer == a && a != nil) {
		s.stopActive()
	}
	if a == nil {
		return nil
	}
	s.queue = slices.DeleteFunc(s.queue, func(x model.RealtimeEvent) bool { return x.TurnID == a.id })
	if a.sealed {
		return nil
	}
	if e.CancelOnly {
		if s.awaiting == nil {
			s.awaiting = make(map[string]*answer)
		}
		if len(s.awaiting) >= 16 && s.awaiting[a.id] == nil {
			return api.ErrConflict
		}
		s.awaiting[a.id] = a
		s.wake()
		return nil
	}
	heard := e.Text
	if heard == "" && a.text.Len() != 0 {
		duration := time.Duration(a.audioBytes) * time.Second / 48000
		heard = strings.TrimSpace(model.SentencePrefix(a.sentences, duration, e.Offset)) + " [interrupted]"
	}
	if heard != "" {
		m := textMessage(api.Assistant, strings.TrimSpace(heard))
		if a.index >= 0 {
			s.history[a.index].Parts = m.Parts
		} else if len(s.history) < maxMessages {
			a.index = len(s.history)
			s.history = append(s.history, m)
		}
	}
	a.sealed = true
	delete(s.awaiting, a.id)
	s.wake()
	return nil
}

func (s *composedSession) assistantActive() bool {
	if s.active != nil && s.active.answer != nil {
		return true
	}
	if a := s.last; a != nil && !a.sealed {
		return slices.ContainsFunc(s.queue, func(e model.RealtimeEvent) bool { return e.Kind == model.AudioChunk && e.TurnID == a.id })
	}
	return false
}

func (s *composedSession) preemptAssistantLocked() {
	s.stopActive()
	if a := s.last; a != nil {
		// A fast synthesizer can finish while older audio is still queued for
		// delivery to the coordinator. A new speaker preempts that queue too.
		if a.index >= 0 && slices.ContainsFunc(s.queue, func(e model.RealtimeEvent) bool { return e.Kind == model.AudioChunk && e.TurnID == a.id }) {
			s.history[a.index].Parts = []model.Part{{Text: "[interrupted]"}}
		}
		s.queue = slices.DeleteFunc(s.queue, func(e model.RealtimeEvent) bool { return e.TurnID == a.id })
	}
}

func (s *composedSession) AcknowledgeUserTurn(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if g := s.active; g != nil && g.user == id && g.ack != nil {
		close(g.ack)
		g.ack = nil
	}
	return nil
}

func (s *composedSession) ReplaceToolOutputs(ctx context.Context, edits []model.ToolOutputEdit) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	targets := make([]int, len(edits))
	for i, e := range edits {
		idx := -1
		if e.SeedIndex > 0 && e.SeedIndex <= s.seedCount {
			idx = s.seedOffset + e.SeedIndex - 1
		}
		if e.SeedIndex == 0 {
			for j := s.seedCount + s.seedOffset; j < len(s.history); j++ {
				if s.history[j].Role == api.Tool && s.history[j].ToolCallID == e.CallID {
					idx = j
					break
				}
			}
		}
		if idx < 0 || e.CallID == "" || s.history[idx].Role != api.Tool || s.history[idx].ToolCallID != e.CallID {
			return errors.New("unknown composed realtime tool output")
		}
		targets[i] = idx
	}
	for i, idx := range targets {
		s.history[idx].Parts = []model.Part{{Text: edits[i].Text}}
	}
	return nil
}
