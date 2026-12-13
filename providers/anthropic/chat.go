package anthropic

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"math"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

type wireUsage struct {
	Input         *int64 `json:"input_tokens"`
	Output        *int64 `json:"output_tokens"`
	CacheCreation *int64 `json:"cache_creation_input_tokens"`
	CacheRead     *int64 `json:"cache_read_input_tokens"`
}

// Usage in message_delta is cumulative and can omit fields already reported
// by message_start. Keep the component counters until the message ends.
func (u *wireUsage) apply(next wireUsage, price *model.TokenPricing) (model.Usage, error) {
	for _, count := range []struct {
		prior **int64
		next  *int64
	}{{&u.Input, next.Input}, {&u.Output, next.Output}, {&u.CacheCreation, next.CacheCreation}, {&u.CacheRead, next.CacheRead}} {
		if count.next == nil {
			continue
		}
		if *count.next < 0 || *count.prior != nil && *count.next < **count.prior {
			return model.Usage{}, invalidReply("invalid Anthropic usage counter")
		}
		*count.prior = count.next
	}
	var result model.Usage
	for _, tokens := range []*int64{u.Input, u.CacheCreation, u.CacheRead} {
		if tokens == nil {
			continue
		}
		if result.InputTokens > math.MaxInt64-*tokens {
			return model.Usage{}, invalidReply("Anthropic input usage overflow")
		}
		result.InputTokens += *tokens
	}
	if u.CacheRead != nil {
		result.CachedPromptTokens = *u.CacheRead
		result.ReportedZeroCacheHits = *u.CacheRead == 0
	}
	if u.Output != nil {
		result.OutputTokens = *u.Output
	}
	if err := result.ValidateAfter(model.Usage{}); err != nil {
		return model.Usage{}, invalidReply("invalid Anthropic token totals")
	}
	result.TotalTokens = result.InputTokens + result.OutputTokens
	return result.WithPricing(price), nil
}

type reply struct {
	Type       string     `json:"type"`
	Model      string     `json:"model"`
	Role       api.Role   `json:"role"`
	Content    []block    `json:"content"`
	StopReason string     `json:"stop_reason"`
	Usage      *wireUsage `json:"usage"`
	Error      wireError  `json:"error"`
}

func finishReason(reason string) (string, error) {
	switch reason {
	case "end_turn", "stop_sequence":
		return "stop", nil
	case "tool_use":
		return "tool_calls", nil
	case "max_tokens", "model_context_window_exceeded":
		return "length", nil
	case "refusal":
		return "content_filter", nil
	default:
		return "", invalidReply("unsupported Anthropic stop reason")
	}
}

func (p Client) Complete(ctx context.Context, q model.ChatRequest) (result model.ChatResult, err error) {
	ctx, observation := model.ObserveChat(ctx, q, "anthropic", p.endpoint.Model)
	defer func() { observation.End(err) }()
	p.key, err = p.endpoint.BindTurn(ctx, &q, p.key)
	if err != nil {
		return result, err
	}
	body, err := p.body(q, false)
	if err != nil {
		return result, err
	}
	err = p.request(ctx, body, func(_ context.Context, r io.Reader, hint time.Duration) error {
		reader := bufio.NewReader(r)
		if _, err := reader.Peek(1); err != nil {
			return fault.Transport(api.TransportError{Cause: err})
		}
		var reply reply
		if err := json.NewDecoder(io.LimitReader(reader, 16<<20)).Decode(&reply); err != nil {
			return invalidReply("invalid Anthropic response body")
		}
		if reply.Type == "error" {
			return streamFault(reply.Error, hint)
		}
		if reply.Type != "message" || reply.Role != api.Assistant {
			return invalidReply("invalid Anthropic response message")
		}
		if reply.Usage != nil {
			u, err := new(wireUsage).apply(*reply.Usage, p.endpoint.Pricing)
			if err != nil {
				return err
			}
			result.Usage = u
			observation.Observe(reply.Model, "", &u, 0)
		}
		finish, err := finishReason(reply.StopReason)
		if err != nil {
			return err
		}
		result.FinishReason = finish
		result.Message.Role = api.Assistant
		var size int
		var calls []model.ToolCall
		for _, b := range reply.Content {
			switch b.Type {
			case "text":
				result.Message.Parts = append(result.Message.Parts, model.Part{Text: b.Text})
				size += len(b.Text)
				observation.CaptureText(b.Text)
			case "tool_use":
				calls = append(calls, model.ToolCall{ID: b.ID, Name: b.Name, Arguments: string(b.Input)})
				size += len(b.Name) + len(b.Input)
			}
		}
		result.Message.ToolCalls, err = finishedCalls(finish, calls)
		if err == nil && len(result.Message.ToolCalls) != 0 && body.Thinking != nil {
			recorder := newRecorder(body.Thinking)
			for _, b := range reply.Content {
				recorder.start(b)
			}
			result.Message.Continuation = recorder.capture(q, calls)
		}
		observation.Observe(reply.Model, finish, nil, size)
		return err
	})
	return result, err
}

func finishedCalls(finish string, calls []model.ToolCall) ([]model.ToolCall, error) {
	switch finish {
	case "length", "content_filter":
		return nil, nil
	case "stop":
		if len(calls) != 0 {
			return nil, invalidReply("Anthropic tool calls ended with a text stop")
		}
	case "tool_calls":
		if len(calls) == 0 {
			return nil, invalidReply("Anthropic tool stop without tool calls")
		}
		seen := make(map[string]bool, len(calls))
		for _, call := range calls {
			if call.ID == "" || call.Name == "" || seen[call.ID] || !isJSONObject(call.Arguments) {
				return nil, invalidReply("invalid or duplicate Anthropic tool call")
			}
			seen[call.ID] = true
		}
	}
	return calls, nil
}
