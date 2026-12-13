package openai

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

type wireFunction struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type wireCall struct {
	Index    *int         `json:"index,omitempty"`
	ID       string       `json:"id,omitempty"`
	Type     string       `json:"type,omitempty"`
	Function wireFunction `json:"function"`
}

type wireMessage struct {
	Role    api.Role `json:"role"`
	Content string   `json:"content"`
	// Optional extension for compatible endpoints that expose a public summary.
	// Deliberately leave raw reasoning and reasoning_content unmapped.
	PublicSummary    string          `json:"reasoning_summary,omitempty"`
	ReasoningDetails json.RawMessage `json:"reasoning_details,omitempty"`
	ToolCalls        []wireCall      `json:"tool_calls"`
}

const maxPublicSummaryBytes = 8 << 10

func appendPublicSummary(raw string, remaining *int) string {
	if len(raw) > *remaining {
		end := *remaining
		for end > 0 && !utf8.RuneStart(raw[end]) {
			end--
		}
		*remaining = 0
		return raw[:end]
	}
	*remaining -= len(raw)
	return raw
}

func (m wireMessage) publicSummary(expose bool, remaining *int) string {
	if m.PublicSummary != "" || !expose || len(m.ReasoningDetails) == 0 || *remaining == 0 {
		return appendPublicSummary(m.PublicSummary, remaining)
	}
	var details []struct {
		Type    string `json:"type"`
		Summary string `json:"summary"`
	}
	if json.Unmarshal(m.ReasoningDetails, &details) != nil {
		return ""
	}
	var summary strings.Builder
	for _, detail := range details {
		if detail.Type == "reasoning.summary" {
			summary.WriteString(appendPublicSummary(detail.Summary, remaining))
		}
	}
	return summary.String()
}

type wireChoice struct {
	Index        int         `json:"index"`
	Message      wireMessage `json:"message"`
	Delta        wireMessage `json:"delta"`
	FinishReason string      `json:"finish_reason"`
}

type wireUsage struct {
	Input         int64  `json:"prompt_tokens"`
	Output        int64  `json:"completion_tokens"`
	Total         int64  `json:"total_tokens"`
	CacheHit      *int64 `json:"prompt_cache_hit_tokens"`
	PromptDetails struct {
		CachedTokens *int64 `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
}

// Optional telemetry metadata must not change acceptance of compatible
// providers' replies or allocate a model name on every disabled SSE frame.
type responseModel string

func (m *responseModel) UnmarshalJSON(data []byte) error {
	if telemetry.Enabled() && len(data) <= 1024 {
		var id string
		if json.Unmarshal(data, &id) == nil {
			*m = responseModel(id)
		}
	}
	return nil
}

type wireReply struct {
	Model   responseModel   `json:"model"`
	Choices []wireChoice    `json:"choices"`
	Usage   *wireUsage      `json:"usage"`
	Error   json.RawMessage `json:"error"`
}

func (r wireReply) tokenUsage() model.Usage {
	if r.Usage == nil {
		return model.Usage{}
	}
	u := model.Usage{InputTokens: r.Usage.Input, OutputTokens: r.Usage.Output, TotalTokens: r.Usage.Total}
	hits := r.Usage.PromptDetails.CachedTokens
	if hits == nil {
		hits = r.Usage.CacheHit
	}
	if hits != nil {
		u.CachedPromptTokens = *hits
		u.ReportedZeroCacheHits = *hits == 0
	}
	return u
}

func messageBody(m model.Message) (map[string]any, error) {
	out := map[string]any{"role": m.Role}
	if m.ToolCallID != "" {
		out["tool_call_id"] = m.ToolCallID
	}
	if len(m.Parts) == 1 && m.Parts[0].ImageURL == "" {
		out["content"] = m.Parts[0].Text
	} else if len(m.Parts) > 0 {
		parts := make([]map[string]any, 0, len(m.Parts))
		for _, p := range m.Parts {
			if p.ImageURL != "" {
				if p.Text != "" {
					return nil, errors.New("a part must hold one modality")
				}
				parts = append(parts, map[string]any{"type": "image_url", "image_url": map[string]string{"url": p.ImageURL}})
			} else {
				parts = append(parts, map[string]any{"type": "text", "text": p.Text})
			}
		}
		out["content"] = parts
	} else {
		out["content"] = nil
	}
	if len(m.ToolCalls) > 0 {
		calls := make([]wireCall, len(m.ToolCalls))
		for i, t := range m.ToolCalls {
			calls[i] = wireCall{ID: t.ID, Type: "function", Function: wireFunction{t.Name, t.Arguments}}
		}
		out["tool_calls"] = calls
	}
	return out, nil
}

func (p *Client) chatBody(req model.ChatRequest, stream bool) (map[string]any, error) {
	if len(req.Messages) == 0 {
		return nil, errors.New("empty chat history")
	}
	ms := make([]map[string]any, 0, len(req.Messages))
	for _, m := range req.Messages {
		x, err := messageBody(m)
		if err != nil {
			return nil, err
		}
		if p.endpoint.CacheControl && m.CacheBreakpoint && m.Role == api.System && len(m.Parts) == 1 && m.Parts[0].Text != "" && m.Parts[0].ImageURL == "" {
			x["content"] = []map[string]any{{"type": "text", "text": m.Parts[0].Text, "cache_control": map[string]string{"type": "ephemeral"}}}
		}
		ms = append(ms, x)
	}
	modelID := req.Model
	if modelID == "" {
		modelID = p.endpoint.Model
	}
	body := map[string]any{"model": modelID, "messages": ms, "stream": stream}
	if effort := p.endpoint.ReasoningEffort; effort != "" {
		body["reasoning_effort"] = effort
	}
	if req.MaxCompletionTokens < 0 {
		return nil, errors.New("negative completion token limit")
	}
	if req.MaxCompletionTokens > 0 {
		field := "max_completion_tokens"
		if p.endpoint.Protocol == "ollama" {
			field = "max_tokens"
		}
		body[field] = req.MaxCompletionTokens
	}
	if choice := req.ToolChoice; choice != nil {
		switch choice.Mode {
		case "auto", "none", "required":
			if choice.Name != "" {
				return nil, errors.New("function name requires function mode")
			}
			body["tool_choice"] = choice.Mode
		case "function":
			found := false
			for _, tool := range req.Tools {
				if tool.Name == choice.Name && tool.Name != "" {
					found = true
					break
				}
			}
			if !found {
				return nil, errors.New("selected function is missing from tools")
			}
			body["tool_choice"] = map[string]any{"type": "function", "function": map[string]string{"name": choice.Name}}
		default:
			return nil, errors.New("unsupported tool choice")
		}
	}
	if stream {
		body["stream_options"] = map[string]bool{"include_usage": true}
	}
	if len(req.Tools) > 0 {
		defs := make([]map[string]any, 0, len(req.Tools))
		ordered, err := model.CanonicalTools(req.Tools)
		if err != nil {
			return nil, err
		}
		for _, t := range ordered {
			defs = append(defs, map[string]any{"type": "function", "function": map[string]any{"name": t.Name, "description": t.Description, "parameters": t.Parameters}})
		}
		if p.endpoint.CacheControl {
			defs[len(defs)-1]["cache_control"] = map[string]string{"type": "ephemeral"}
		}
		body["tools"] = defs
	}
	return body, nil
}

func (p *Client) Complete(ctx context.Context, q model.ChatRequest) (result model.ChatResult, err error) {
	ctx, observation := model.ObserveChat(ctx, q, "openai", p.endpoint.Model)
	defer func() { observation.End(err) }()
	body, err := p.chatBody(q, false)
	if err != nil {
		return model.ChatResult{}, err
	}
	var r wireReply
	err = p.request(ctx, "openai-chat", "/chat/completions", body, func(_ context.Context, b io.Reader) error {
		return decodeReply(b, &r)
	})
	if err != nil {
		return model.ChatResult{}, err
	}
	if len(r.Error) > 0 && string(r.Error) != "null" {
		return model.ChatResult{}, errors.New("upstream chat error")
	}
	if len(r.Choices) != 1 || r.Choices[0].Index != 0 || r.Choices[0].Message.Role != api.Assistant {
		return model.ChatResult{}, errors.New("invalid chat response")
	}
	c := r.Choices[0]
	m := model.Message{Role: c.Message.Role, Parts: []model.Part{{Text: c.Message.Content}}}
	size := len(c.Message.Content)
	for i, t := range c.Message.ToolCalls {
		size += len(t.Function.Name) + len(t.Function.Arguments)
		if t.ID == "" && t.Function.Name != "" && validHintArguments(t.Function.Arguments) {
			t.ID = compatibleCallID(len(q.Messages), i)
		}
		m.ToolCalls = append(m.ToolCalls, model.ToolCall{ID: t.ID, Name: t.Function.Name, Arguments: t.Function.Arguments})
	}
	usage := r.tokenUsage().WithPricing(p.endpoint.Pricing)
	var receipt *model.Usage
	if r.Usage != nil {
		receipt = &usage
	}
	observation.Observe(string(r.Model), c.FinishReason, receipt, size)
	observation.CaptureText(c.Message.Content)
	return model.ChatResult{Message: m, Usage: usage, FinishReason: c.FinishReason}, nil
}

func compatibleCallID(messages, index int) string {
	return fmt.Sprintf("call_compat_%d_%d", messages, index)
}
