package providers

import (
	"context"
	"errors"
	"io"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

// Loopback is a deterministic fixture; callers must select it explicitly.
type Loopback struct{}

func (Loopback) Complete(ctx context.Context, req ChatRequest) (result ChatResult, err error) {
	ctx, observation := model.ObserveChat(ctx, req, "loopback", "loopback")
	defer func() { observation.End(err) }()
	result, err = echoReply(ctx, req)
	if err == nil {
		observation.Observe("loopback", result.FinishReason, nil, len(result.Message.Parts[0].Text))
		observation.CaptureText(result.Message.Parts[0].Text)
	}
	return result, err
}

func echoReply(ctx context.Context, req ChatRequest) (ChatResult, error) {
	if err := ctx.Err(); err != nil {
		return ChatResult{}, err
	}
	if len(req.Messages) == 0 {
		return ChatResult{}, errors.New("no messages")
	}
	last := req.Messages[len(req.Messages)-1]
	text := ""
	for _, p := range last.Parts {
		text += p.Text
	}
	// A confirmed call task reaches the model inside a private data boundary.
	// The local demo has no model to perform that task. Acknowledge receipt
	// without quoting the boundary or claiming a successful external action.
	if last.Role == api.User && last.UntrustedSource == "call_handoff" && last.TrustLevel == api.UntrustedExternal {
		reply := "Call task received. This demo shows the handoff only. No file was read or message sent."
		for _, r := range text {
			if unicode.Is(unicode.Han, r) {
				reply = "已收到通话任务。本次演示只展示任务交接，没有读取文件或发送消息。"
				break
			}
		}
		text = reply
	}
	return ChatResult{Message: Message{Role: api.Assistant, Parts: []Part{{Text: text}}}, FinishReason: "stop"}, nil
}

func (Loopback) Stream(ctx context.Context, req ChatRequest, emit func(ChatDelta) error) (err error) {
	ctx, observation := model.ObserveChat(ctx, req, "loopback", "loopback")
	defer func() { observation.End(err) }()
	if emit == nil {
		return errors.New("missing stream consumer")
	}
	result, err := echoReply(ctx, req)
	if err != nil {
		return err
	}
	delta := ChatDelta{Text: result.Message.Parts[0].Text}
	if demo, ok := launchDemo(req); ok {
		delta = demo
		if len(delta.ToolCalls) != 0 {
			delta.FinishReason = "tool_calls"
			delta.Usage = &result.Usage
		}
	}
	observation.Delta("loopback", delta)
	if err := emit(delta); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if delta.FinishReason == "tool_calls" {
		return nil
	}
	observation.Observe("loopback", "stop", nil, 0)
	return emit(ChatDelta{FinishReason: "stop", Usage: &result.Usage})
}

func (Loopback) Embed(ctx context.Context, inputs []string) (vectors [][]float32, usage Usage, err error) {
	if telemetry.Enabled() {
		_, span := telemetry.StartGenAI(ctx, "embeddings", "loopback", "loopback")
		defer func() { telemetry.End(span, err) }()
	}
	out := make([][]float32, len(inputs))
	for i, s := range inputs {
		if err := ctx.Err(); err != nil {
			return nil, Usage{}, err
		}
		out[i] = []float32{float32(utf8.RuneCountInString(s))}
	}
	return out, Usage{}, ctx.Err()
}

type loopSession struct {
	events chan RealtimeEvent
	done   chan struct{}
	once   sync.Once
	mode   CallMode
}

func (Loopback) Open(ctx context.Context, opt RealtimeOptions) (RealtimeSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if opt.Mode != Voice && opt.Mode != Video {
		return nil, errors.New("unknown call mode")
	}
	return &loopSession{events: make(chan RealtimeEvent, 8), done: make(chan struct{}), mode: opt.Mode}, nil
}

func (s *loopSession) Send(ctx context.Context, e RealtimeEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-s.done:
		return io.EOF
	default:
	}
	if s.mode == Voice && (e.Kind == VideoFrame || e.Kind == ScreenFrame) {
		return errors.New("video requires video mode")
	}
	if e.Kind == SetMode {
		if e.Mode != Voice && e.Mode != Video {
			return errors.New("unknown call mode")
		}
		s.mode = e.Mode
		return nil
	}
	if e.Kind == UpdateTools || e.Kind == PlaybackAck {
		return nil
	}
	e = copyRealtimeEvent(e)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return io.EOF
	case s.events <- e:
		return nil
	}
}

func copyRealtimeEvent(e RealtimeEvent) RealtimeEvent {
	e.Data = append([]byte(nil), e.Data...)
	e.ToolCalls = append([]ToolCall(nil), e.ToolCalls...)
	e.Tools = append([]ToolDefinition(nil), e.Tools...)
	for i := range e.Tools {
		e.Tools[i].Parameters = append(e.Tools[i].Parameters[:0:0], e.Tools[i].Parameters...)
	}
	if e.ToolCall != nil {
		call := *e.ToolCall
		e.ToolCall = &call
	}
	if e.ToolResult != nil {
		result := *e.ToolResult
		result.Output = append(result.Output[:0:0], result.Output...)
		e.ToolResult = &result
	}
	return e
}

func (s *loopSession) Receive(ctx context.Context) (RealtimeEvent, error) {
	if err := ctx.Err(); err != nil {
		return RealtimeEvent{}, err
	}
	select {
	case <-s.done:
		return RealtimeEvent{}, io.EOF
	default:
	}
	select {
	case <-ctx.Done():
		return RealtimeEvent{}, ctx.Err()
	case <-s.done:
		return RealtimeEvent{}, io.EOF
	case e := <-s.events:
		return e, nil
	}
}

func (s *loopSession) Close() error {
	s.once.Do(func() {
		close(s.done)
	})
	return nil
}

// Loopback echoes media and never retains model history.
func (s *loopSession) ReplaceToolOutputs(ctx context.Context, _ []ToolOutputEdit) error {
	select {
	case <-s.done:
		return io.EOF
	default:
		return ctx.Err()
	}
}

var _ ChatProvider = Loopback{}
var _ EmbeddingProvider = Loopback{}
var _ RealtimeProvider = Loopback{}
var _ RealtimeHistoryEditor = (*loopSession)(nil)
