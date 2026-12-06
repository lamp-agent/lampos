package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/lamp-agent/lampos/api/sse"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

type toolFragments struct {
	id, name, args                   strings.Builder
	depth                            int
	quoted, escaped, closed, checked bool
}

// Scan only the new bytes for a possible end of the outer object. Checking
// json.Valid on every delta would be quadratic for long argument streams.
// The standard decoder remains authoritative for the complete object.
func (p *toolFragments) appendArgs(fragment string) {
	p.args.WriteString(fragment)
	if p.closed {
		return
	}
	for i := 0; i < len(fragment); i++ {
		c := fragment[i]
		switch {
		case p.escaped:
			p.escaped = false
		case p.quoted && c == '\\':
			p.escaped = true
		case c == '"':
			p.quoted = !p.quoted
		case !p.quoted && c == '{':
			p.depth++
		case !p.quoted && c == '}':
			p.depth--
			if p.depth == 0 {
				p.closed = true
				return
			}
		}
	}
}

func (p *toolFragments) ready() bool {
	if p.checked || !p.closed || p.id.Len() == 0 || p.name.Len() == 0 {
		return false
	}
	p.checked = true
	return validHintArguments(p.args.String())
}

func validHintArguments(raw string) bool {
	args := strings.TrimLeft(raw, " \t\r\n")
	return strings.HasPrefix(args, "{") && json.Valid([]byte(args))
}

func toolIndex(calls map[int]*toolFragments, delta wireCall, namedBatch bool) (int, error) {
	if delta.Index != nil {
		if *delta.Index < 0 || *delta.Index > 127 {
			return 0, errors.New("invalid streamed tool call index")
		}
		return *delta.Index, nil
	}
	if delta.ID != "" {
		match := -1
		for index, part := range calls {
			if part.id.String() == delta.ID {
				if match != -1 {
					return 0, errors.New("ambiguous streamed tool call ID")
				}
				match = index
			}
		}
		if match != -1 {
			return match, nil
		}
	}
	if delta.Function.Name == "" || (delta.ID == "" && !namedBatch) {
		open, closed, closedCount := -1, -1, 0
		for index, part := range calls {
			if delta.ID != "" && part.id.Len() != 0 {
				continue
			}
			if part.closed {
				closed, closedCount = index, closedCount+1
				continue
			}
			if open != -1 {
				return 0, errors.New("ambiguous streamed tool call without index")
			}
			open = index
		}
		if open != -1 {
			return open, nil
		}
		if delta.Function.Name == "" && closedCount == 1 {
			return closed, nil
		}
	}
	if delta.Function.Name == "" {
		return 0, errors.New("streamed tool call without index or name")
	}
	for i := 0; i < 128; i++ {
		if calls[i] == nil {
			return i, nil
		}
	}
	return 0, errors.New("too many streamed tool calls")
}

func finishChoice(d *model.ChatDelta, calls map[int]*toolFragments, messageCount int, inferred bool) error {
	switch d.FinishReason {
	case "stop":
		if len(calls) > 0 {
			return errors.New("tool fragments ended with a text stop")
		}
	case "length", "content_filter":
		// Report the interruption without releasing partial calls.
	case "tool_calls":
		if len(calls) == 0 {
			return errors.New("tool finish without calls")
		}
		seen := make(map[string]bool, len(calls))
		for i := 0; i < len(calls); i++ {
			part := calls[i]
			if part == nil || part.name.Len() == 0 {
				return errors.New("incomplete streamed tool call")
			}
			args := part.args.String()
			id := part.id.String()
			if (id == "" || inferred) && !validHintArguments(args) {
				return errors.New("incomplete streamed tool arguments")
			}
			if id == "" {
				id = compatibleCallID(messageCount, i)
			}
			if seen[id] {
				return errors.New("duplicate streamed tool call")
			}
			seen[id] = true
			d.ToolCalls = append(d.ToolCalls, model.ToolCall{ID: id, Name: part.name.String(), Arguments: args})
		}
		// Validate the ordered batch before exposing any new hints. Explicitly
		// completed malformed arguments still follow the normal tool error path.
		for i, call := range d.ToolCalls {
			if !validHintArguments(call.Arguments) {
				d.ReadyTools = nil
				break
			}
			if !calls[i].checked {
				d.ReadyTools = append(d.ReadyTools, model.ToolDelta{Index: i, ToolCall: call})
			}
		}
	default:
		return errors.New("unsupported stream finish reason")
	}
	return nil
}

func (p *Client) Stream(ctx context.Context, q model.ChatRequest, emit func(model.ChatDelta) error) (err error) {
	if emit == nil {
		return errors.New("missing stream consumer")
	}
	ctx, observation := model.ObserveChat(ctx, q, "openai", p.endpoint.Model)
	defer func() { observation.End(err) }()
	return p.endpoint.FirstTokenStream(ctx, emit, func(c context.Context, callback func(model.ChatDelta) error) error {
		return p.stream(c, q, callback, observation)
	})
}

func (p *Client) stream(ctx context.Context, q model.ChatRequest, emit func(model.ChatDelta) error, observation *model.ChatObservation) error {
	body, err := p.chatBody(q, true)
	if err != nil {
		return err
	}
	return p.request(ctx, "openai-chat", "/chat/completions", body, func(requestCtx context.Context, b io.Reader) error {
		var finish string
		var hasText, finalUsage bool
		calls := make(map[int]*toolFragments)
		var callBytes int
		summaryRemaining := maxPublicSummaryBytes
		err := readSSE(b, func(data []byte) error {
			if err := requestCtx.Err(); err != nil {
				return err
			}
			var r wireReply
			if err := json.Unmarshal(data, &r); err != nil {
				return fmt.Errorf("decode stream event: %w", err)
			}
			if len(r.Error) > 0 && string(r.Error) != "null" {
				return errors.New("upstream stream error")
			}
			var d model.ChatDelta
			switch len(r.Choices) {
			case 0:
				// include_usage adds a final frame containing only usage.
				if r.Usage == nil {
					return errors.New("empty stream frame")
				}
			case 1:
				c := r.Choices[0]
				if c.Index != 0 {
					return errors.New("unexpected stream choice index")
				}
				d.Text = c.Delta.Content
				d.PublicSummary = c.Delta.publicSummary(p.endpoint.ExposeReasoningSummary, &summaryRemaining)
				d.FinishReason = c.FinishReason
				if finish != "" {
					if r.Usage == nil || d.Text != "" || d.PublicSummary != "" || (d.FinishReason != "" && d.FinishReason != finish) || len(c.Delta.ToolCalls) != 0 {
						return errors.New("unexpected stream choice after finish")
					}
					d.FinishReason = ""
					break
				}
				hasText = hasText || d.Text != ""
				for _, t := range c.Delta.ToolCalls {
					callBytes += len(t.ID) + len(t.Function.Name) + len(t.Function.Arguments)
					if callBytes > 4<<20 {
						return errors.New("streamed tool calls exceed size limit")
					}
					index, err := toolIndex(calls, t, len(c.Delta.ToolCalls) > 1)
					if err != nil {
						return err
					}
					part := calls[index]
					if part == nil {
						part = new(toolFragments)
						calls[index] = part
					}
					if t.ID == part.id.String() && t.ID != "" {
						t.ID = ""
					}
					part.id.WriteString(t.ID)
					part.name.WriteString(t.Function.Name)
					part.appendArgs(t.Function.Arguments)
					d.Tools = append(d.Tools, model.ToolDelta{Index: index, ToolCall: model.ToolCall{ID: t.ID, Name: t.Function.Name, Arguments: t.Function.Arguments}})
				}
				// A frame may contain several deltas for the same index. Only
				// consider the assembled state after consuming the whole frame.
				if c.FinishReason == "" {
					for _, delta := range d.Tools {
						part := calls[delta.Index]
						if part.ready() {
							d.ReadyTools = append(d.ReadyTools, model.ToolDelta{Index: delta.Index, ToolCall: model.ToolCall{
								ID: part.id.String(), Name: part.name.String(), Arguments: part.args.String(),
							}})
						}
					}
				}
				if c.FinishReason != "" {
					finish = c.FinishReason
					if err := finishChoice(&d, calls, len(q.Messages), false); err != nil {
						return err
					}
				}
			default:
				return errors.New("multiple choices in a single-choice stream")
			}
			if r.Usage != nil {
				u := r.tokenUsage().WithPricing(p.endpoint.Pricing)
				d.Usage = &u
			}
			finalUsage = d.Usage != nil && (d.Usage.InputTokens > 0 || d.Usage.OutputTokens > 0) && d.Usage.ValidateAfter(model.Usage{}) == nil
			observation.Delta(string(r.Model), d)
			return emit(d)
		})
		if err != nil {
			return err
		}
		if finish != "" {
			return nil
		}
		if err := requestCtx.Err(); err != nil {
			return err
		}
		// A proxy may forward [DONE] after partial output. Require a terminal
		// usage receipt unless the endpoint explicitly uses Ollama's protocol.
		if (!finalUsage && p.endpoint.Protocol != "ollama") || (!hasText && len(calls) == 0) {
			return fmt.Errorf("stream ended without a complete choice: %w", io.ErrUnexpectedEOF)
		}
		d := model.ChatDelta{FinishReason: "stop"}
		if len(calls) > 0 {
			d.FinishReason = "tool_calls"
		}
		if err := finishChoice(&d, calls, len(q.Messages), true); err != nil {
			return err
		}
		observation.Delta("", d)
		return emit(d)
	})
}

func readSSE(b io.Reader, consume func([]byte) error) error {
	const maxEvent = 4 << 20
	s := sse.NewLineScanner(b, maxEvent)
	var data bytes.Buffer
	for s.Scan() {
		line := s.Text()
		if line != "" {
			if field, v, _ := strings.Cut(line, ":"); field == "data" {
				v = strings.TrimPrefix(v, " ")
				if data.Len()+len(v)+1 > maxEvent {
					return errors.New("provider event exceeds limit")
				}
				data.WriteString(v)
				data.WriteByte('\n')
			}
			continue
		}
		if data.Len() == 0 {
			continue
		}
		payload := bytes.TrimSpace(data.Bytes())
		if bytes.Equal(payload, []byte("[DONE]")) {
			return nil
		}
		if err := consume(payload); err != nil {
			return err
		}
		data.Reset()
	}
	if err := s.Err(); err != nil {
		return fmt.Errorf("read stream: %w", err)
	}
	return io.ErrUnexpectedEOF
}
