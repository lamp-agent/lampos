package anthropic

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api/sse"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

const (
	maxEventBytes   = 4 << 20
	maxPublicBytes  = 4096
	maxContentIndex = 1024
	maxToolCalls    = 128
)

type wireDelta struct {
	Type        string `json:"type"`
	Text        string `json:"text"`
	PartialJSON string `json:"partial_json"`
	Thinking    string `json:"thinking"`
	Signature   string `json:"signature"`
	StopReason  string `json:"stop_reason"`
}

type streamEvent struct {
	Type         string     `json:"type"`
	Message      *reply     `json:"message"`
	Index        *int       `json:"index"`
	ContentBlock *block     `json:"content_block"`
	Delta        wireDelta  `json:"delta"`
	Usage        *wireUsage `json:"usage"`
	Error        wireError  `json:"error"`
}

type activeBlock struct {
	kind        string
	toolIndex   int
	initialArgs string
	args        strings.Builder
}

type streamState struct {
	model           string
	started         bool
	open            map[int]*activeBlock
	nextIndex       int
	calls           []model.ToolCall
	toolBytes       int
	stopReason      string
	usage           wireUsage
	publicBytesLeft int
	recorder        *turnRecorder
}

func (p Client) Stream(ctx context.Context, q model.ChatRequest, emit func(model.ChatDelta) error) (err error) {
	if emit == nil {
		return errors.New("missing stream consumer")
	}
	ctx, observation := model.ObserveChat(ctx, q, "anthropic", p.endpoint.Model)
	defer func() { observation.End(err) }()
	p.key, err = p.endpoint.BindTurn(ctx, &q, p.key)
	if err != nil {
		return err
	}
	body, err := p.body(q, true)
	if err != nil {
		return err
	}
	return p.endpoint.FirstTokenStream(ctx, emit, func(ctx context.Context, emit func(model.ChatDelta) error) error {
		return p.request(ctx, body, func(ctx context.Context, r io.Reader, hint time.Duration) error {
			state := streamState{open: make(map[int]*activeBlock), recorder: newRecorder(body.Thinking)}
			if body.Thinking != nil && body.Thinking.Display == "summarized" {
				state.publicBytesLeft = maxPublicBytes
			}
			return readEvents(r, func(event streamEvent) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				if event.Type == "error" {
					return false, streamFault(event.Error, hint)
				}
				delta, done, err := state.consume(event, p.endpoint.Pricing)
				if err != nil {
					return false, err
				}
				if done && len(delta.ToolCalls) != 0 {
					delta.Continuation = state.recorder.capture(q, delta.ToolCalls)
				}
				observation.Delta(state.model, delta)
				if delta.Text != "" || delta.PublicSummary != "" || delta.FinishReason != "" ||
					delta.Usage != nil || len(delta.Tools) != 0 || len(delta.ToolCalls) != 0 {
					return done, emit(delta)
				}
				return done, nil
			})
		})
	})
}

func (s *streamState) consume(e streamEvent, price *model.TokenPricing) (d model.ChatDelta, done bool, err error) {
	if e.Type == "message_start" {
		if s.started || e.Message == nil || len(e.Message.Content) != 0 {
			return d, false, invalidReply("invalid Anthropic message start")
		}
		s.started, s.model = true, e.Message.Model
		e.Usage = e.Message.Usage
	}
	switch e.Type {
	case "content_block_start", "content_block_delta", "content_block_stop":
		if !s.started || s.stopReason != "" || e.Index == nil || *e.Index < 0 || *e.Index >= maxContentIndex {
			return d, false, invalidReply("invalid Anthropic content block index or order")
		}
		d, err = s.content(e, *e.Index)
		if err != nil {
			return d, false, err
		}
	case "message_delta":
		if !s.started {
			return d, false, invalidReply("Anthropic message delta before start")
		}
		if e.Delta.StopReason != "" {
			if len(s.open) > 0 || s.stopReason != "" && s.stopReason != e.Delta.StopReason {
				return d, false, invalidReply("unexpected Anthropic stop reason")
			}
			s.stopReason = e.Delta.StopReason
		}
	case "message_stop":
		d.FinishReason, err = finishReason(s.stopReason)
		if err != nil {
			return d, false, err
		}
		d.ToolCalls, err = finishedCalls(d.FinishReason, s.calls)
		if err != nil {
			return d, false, err
		}
		done = true
	}
	if e.Usage != nil {
		usage, err := s.usage.apply(*e.Usage, price)
		if err != nil {
			return d, false, err
		}
		d.Usage = &usage
	}
	return d, done, nil
}

func (s *streamState) content(e streamEvent, index int) (d model.ChatDelta, err error) {
	part := s.open[index]
	switch e.Type {
	case "content_block_start":
		if index != s.nextIndex || e.ContentBlock == nil {
			return d, invalidReply("invalid Anthropic block start")
		}
		s.nextIndex++
		b := e.ContentBlock
		s.recorder.start(*b)
		part = &activeBlock{kind: b.Type}
		s.open[index] = part
		switch b.Type {
		case "text":
			d.Text = b.Text
		case "thinking":
			if b.Thinking != nil {
				d.PublicSummary = s.summary(*b.Thinking)
			}
		case "tool_use":
			if b.ID == "" || b.Name == "" || len(s.calls) >= maxToolCalls {
				return d, invalidReply("invalid Anthropic tool block")
			}
			part.toolIndex = len(s.calls)
			part.initialArgs = string(b.Input)
			s.toolBytes += len(b.ID) + len(b.Name) + len(part.initialArgs)
			if s.toolBytes > maxEventBytes {
				return d, invalidReply("Anthropic tool stream exceeds size limit")
			}
			call := model.ToolCall{ID: b.ID, Name: b.Name}
			s.calls = append(s.calls, call)
			d.Tools = []model.ToolDelta{{Index: part.toolIndex, ToolCall: call}}
		}
	case "content_block_delta":
		if part == nil {
			return d, invalidReply("Anthropic delta for unopened block")
		}
		s.recorder.append(index, e.Delta)
		switch e.Delta.Type {
		case "text_delta":
			if part.kind != "text" {
				return d, invalidReply("Anthropic text delta for non-text block")
			}
			d.Text = e.Delta.Text
		case "thinking_delta":
			if part.kind != "thinking" {
				return d, invalidReply("Anthropic thinking delta for non-thinking block")
			}
			d.PublicSummary = s.summary(e.Delta.Thinking)
		case "signature_delta":
			if part.kind != "thinking" {
				return d, invalidReply("Anthropic signature for non-thinking block")
			}
		case "input_json_delta":
			if part.kind != "tool_use" {
				return d, invalidReply("Anthropic input delta for non-tool block")
			}
			s.toolBytes += len(e.Delta.PartialJSON)
			if s.toolBytes > maxEventBytes {
				return d, invalidReply("Anthropic tool stream exceeds size limit")
			}
			part.args.WriteString(e.Delta.PartialJSON)
			d.Tools = []model.ToolDelta{{Index: part.toolIndex, ToolCall: model.ToolCall{Arguments: e.Delta.PartialJSON}}}
		}
	case "content_block_stop":
		if part == nil {
			return d, invalidReply("Anthropic stop for unopened block")
		}
		if part.kind == "tool_use" {
			args := part.args.String()
			if args == "" {
				args = part.initialArgs
				if args != "" {
					d.Tools = []model.ToolDelta{{Index: part.toolIndex, ToolCall: model.ToolCall{Arguments: args}}}
				}
			}
			s.calls[part.toolIndex].Arguments = args
		}
		delete(s.open, index)
	}
	return d, nil
}

func (s *streamState) summary(value string) string {
	if len(value) > s.publicBytesLeft {
		end := s.publicBytesLeft
		for end > 0 && !utf8.RuneStart(value[end]) {
			end--
		}
		value, s.publicBytesLeft = value[:end], 0
	} else {
		s.publicBytesLeft -= len(value)
	}
	return value
}

func readEvents(r io.Reader, consume func(streamEvent) (bool, error)) error {
	scanner := sse.NewLineScanner(r, maxEventBytes)
	var data bytes.Buffer
	var eventType string
	for scanner.Scan() {
		line := scanner.Text()
		if line != "" {
			name, value, _ := strings.Cut(line, ":")
			value = strings.TrimPrefix(value, " ")
			switch name {
			case "data":
				if data.Len()+len(value)+1 > maxEventBytes {
					return invalidReply("Anthropic SSE event exceeds size limit")
				}
				data.WriteString(value)
				data.WriteByte('\n')
			case "event":
				eventType = value
			}
			continue
		}
		if data.Len() > 0 {
			var event streamEvent
			if err := json.Unmarshal(data.Bytes(), &event); err != nil {
				return invalidReply("invalid Anthropic SSE event")
			}
			if event.Type == "" {
				event.Type = eventType
			}
			if eventType != "" && event.Type != eventType {
				return invalidReply("mismatched Anthropic SSE event type")
			}
			done, err := consume(event)
			if done || err != nil {
				return err
			}
			data.Reset()
		}
		eventType = ""
	}
	if err := scanner.Err(); err != nil {
		return fault.Transport(err)
	}
	return fault.Transport(io.ErrUnexpectedEOF)
}
