package anthropic

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"net/url"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

type requestBody struct {
	Model      string        `json:"model"`
	MaxTokens  int64         `json:"max_tokens"`
	Messages   []wireMessage `json:"messages"`
	System     []block       `json:"system,omitempty"`
	Tools      []tool        `json:"tools,omitempty"`
	ToolChoice *toolChoice   `json:"tool_choice,omitempty"`
	Thinking   *thinking     `json:"thinking,omitempty"`
	Stream     bool          `json:"stream,omitempty"`
}

type wireMessage struct {
	Role    api.Role `json:"role"`
	Content []block  `json:"content"`
}

type block struct {
	Type         string          `json:"type"`
	Text         string          `json:"text,omitempty"`
	Source       *imageSource    `json:"source,omitempty"`
	ID           string          `json:"id,omitempty"`
	Name         string          `json:"name,omitempty"`
	Input        json.RawMessage `json:"input,omitempty"`
	ToolUseID    string          `json:"tool_use_id,omitempty"`
	Content      []block         `json:"content,omitempty"`
	Thinking     *string         `json:"thinking,omitempty"`
	Signature    string          `json:"signature,omitempty"`
	Data         string          `json:"data,omitempty"`
	CacheControl *cacheControl   `json:"cache_control,omitempty"`
}

type imageSource struct {
	Type      string `json:"type"`
	MediaType string `json:"media_type,omitempty"`
	Data      string `json:"data,omitempty"`
	URL       string `json:"url,omitempty"`
}

type cacheControl struct {
	Type string `json:"type"`
}

type tool struct {
	Name         string          `json:"name"`
	Description  string          `json:"description,omitempty"`
	InputSchema  json.RawMessage `json:"input_schema"`
	Strict       bool            `json:"strict,omitempty"`
	CacheControl *cacheControl   `json:"cache_control,omitempty"`
}

type toolChoice struct {
	Type string `json:"type"`
	Name string `json:"name,omitempty"`
}

type thinking struct {
	Type         string `json:"type"`
	BudgetTokens int64  `json:"budget_tokens,omitempty"`
	Display      string `json:"display"`
}

func (p *Client) body(q model.ChatRequest, stream bool) (requestBody, error) {
	body := requestBody{Model: q.Model, MaxTokens: q.MaxCompletionTokens, Stream: stream}
	if body.Model == "" {
		body.Model = p.endpoint.Model
	}
	if body.MaxTokens == 0 {
		body.MaxTokens = max(4096, min(p.endpoint.ThinkingBudgetTokens, math.MaxInt64-1024)+1024)
	}
	if body.MaxTokens < 0 {
		return body, errors.New("negative completion token limit")
	}
	defs, err := model.CanonicalTools(q.Tools)
	if err != nil {
		return body, err
	}
	var strictTools, optionalParams int
	for _, d := range defs {
		var schema map[string]json.RawMessage
		if json.Unmarshal(d.Parameters, &schema) != nil || string(schema["type"]) != `"object"` {
			return body, errors.New("Anthropic tool input schema must describe an object")
		}
		// Keep the canonical host schema, including constraints outside the
		// grammar subset. The runtime still validates every proposed call.
		optional, compatible := strictSchema(schema)
		strict := compatible && strictTools < 20 && optionalParams+optional <= 24
		if strict {
			strictTools++
			optionalParams += optional
		}
		body.Tools = append(body.Tools, tool{Name: d.Name, Description: d.Description, InputSchema: d.Parameters, Strict: strict})
	}
	var breakpoints int
	if p.endpoint.CacheControl && len(body.Tools) > 0 {
		body.Tools[len(body.Tools)-1].CacheControl = &cacheControl{Type: "ephemeral"}
		breakpoints++
	}
	body.ToolChoice, err = encodeToolChoice(q.ToolChoice, defs)
	if err != nil {
		return body, err
	}
	budget := min(p.endpoint.ThinkingBudgetTokens, body.MaxTokens-1)
	forced := body.ToolChoice != nil && (body.ToolChoice.Type == "any" || body.ToolChoice.Type == "tool")
	enabled := !forced && (p.endpoint.AdaptiveThinking || budget >= 1024)
	for _, m := range q.Messages {
		blocks, err := messageBlocks(m)
		if err != nil {
			return body, err
		}
		if len(blocks) == 0 {
			continue
		}
		if enabled && m.Continuation != nil {
			blocks = restoreBlocks(q, m, blocks)
		}
		if p.endpoint.CacheControl && m.CacheBreakpoint {
			blocks[len(blocks)-1].CacheControl = &cacheControl{Type: "ephemeral"}
			breakpoints++
		}
		switch m.Role {
		case api.System:
			body.System = append(body.System, blocks...)
		case api.Tool:
			body.appendMessage(api.User, blocks)
		case api.User, api.Assistant:
			body.appendMessage(m.Role, blocks)
		default:
			return body, errors.New("unsupported Anthropic message role")
		}
	}
	if len(body.Messages) == 0 {
		return body, errors.New("empty Anthropic conversation")
	}
	if breakpoints > 4 {
		return body, errors.New("Anthropic accepts at most four cache breakpoints")
	}
	last := body.Messages[len(body.Messages)-1]
	inToolLoop := slices.ContainsFunc(last.Content, func(b block) bool { return b.Type == "tool_result" })
	// Manual mode requires the final assistant turn to begin with a signed
	// block. Migrated or incompatible history still works in ordinary mode.
	if enabled && last.Role != api.Assistant && (p.endpoint.AdaptiveThinking || !inToolLoop || body.canContinue()) {
		display := "omitted"
		if p.endpoint.ExposeReasoningSummary {
			display = "summarized"
		}
		if p.endpoint.AdaptiveThinking {
			body.Thinking = &thinking{Type: "adaptive", Display: display}
		} else {
			body.Thinking = &thinking{Type: "enabled", BudgetTokens: budget, Display: display}
		}
	}
	return body, nil
}

func (b *requestBody) appendMessage(role api.Role, blocks []block) {
	if i := len(b.Messages) - 1; i >= 0 && b.Messages[i].Role == role {
		b.Messages[i].Content = append(b.Messages[i].Content, blocks...)
		return
	}
	b.Messages = append(b.Messages, wireMessage{Role: role, Content: blocks})
}

func encodeToolChoice(choice *model.ToolChoice, tools []model.ToolDefinition) (*toolChoice, error) {
	if choice == nil {
		return nil, nil
	}
	switch choice.Mode {
	case "auto", "none":
		return &toolChoice{Type: choice.Mode}, nil
	case "required", "any":
		if len(tools) > 0 {
			return &toolChoice{Type: "any"}, nil
		}
	case "function", "tool":
		for _, t := range tools {
			if t.Name == choice.Name {
				return &toolChoice{Type: "tool", Name: t.Name}, nil
			}
		}
	default:
		return nil, errors.New("unsupported Anthropic tool choice")
	}
	return nil, errors.New("selected Anthropic tool is missing from tools")
}

func messageBlocks(m model.Message) ([]block, error) {
	var blocks []block
	for _, part := range m.Parts {
		if part.ImageURL != "" {
			if m.Role == api.System || part.Text != "" {
				return nil, errors.New("invalid Anthropic image part")
			}
			source, err := encodeImage(part.ImageURL)
			if err != nil {
				return nil, err
			}
			blocks = append(blocks, block{Type: "image", Source: source})
		} else if part.Text != "" {
			blocks = append(blocks, block{Type: "text", Text: part.Text})
		}
	}
	if m.Role == api.Tool {
		if m.ToolCallID == "" {
			return nil, errors.New("missing Anthropic tool result ID")
		}
		return []block{{Type: "tool_result", ToolUseID: m.ToolCallID, Content: blocks}}, nil
	}
	for _, call := range m.ToolCalls {
		if m.Role != api.Assistant || call.ID == "" || call.Name == "" || !isJSONObject(call.Arguments) {
			return nil, errors.New("invalid Anthropic tool call history")
		}
		blocks = append(blocks, block{Type: "tool_use", ID: call.ID, Name: call.Name, Input: json.RawMessage(call.Arguments)})
	}
	return blocks, nil
}

func isJSONObject(s string) bool {
	return strings.HasPrefix(strings.TrimSpace(s), "{") && json.Valid([]byte(s))
}

func encodeImage(raw string) (*imageSource, error) {
	if strings.HasPrefix(raw, "data:") {
		media, data, ok := strings.Cut(strings.TrimPrefix(raw, "data:"), ";base64,")
		switch media {
		case "image/jpeg", "image/png", "image/gif", "image/webp":
			if ok && data != "" {
				if _, err := base64.StdEncoding.DecodeString(data); err == nil {
					return &imageSource{Type: "base64", MediaType: media, Data: data}, nil
				}
			}
		}
		return nil, errors.New("invalid Anthropic image data URL")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil {
		return nil, errors.New("Anthropic image URL must use HTTPS")
	}
	return &imageSource{Type: "url", URL: raw}, nil
}

// strictSchema deliberately accepts a subset of Anthropic's grammar. Other
// schemas are sent unchanged using ordinary tool calling and host validation.
func strictSchema(schema map[string]json.RawMessage) (optional int, ok bool) {
	switch string(schema["type"]) {
	case `"object"`:
		if string(schema["additionalProperties"]) != "false" {
			return 0, false
		}
	case `"array"`, `"string"`, `"number"`, `"integer"`, `"boolean"`, `"null"`:
	default:
		return 0, false
	}
	var required []string
	if raw := schema["required"]; raw != nil && json.Unmarshal(raw, &required) != nil {
		return 0, false
	}
	for key, raw := range schema {
		switch key {
		case "type", "description", "title", "additionalProperties", "required", "enum", "const", "default":
		case "properties":
			var properties map[string]map[string]json.RawMessage
			if json.Unmarshal(raw, &properties) != nil {
				return 0, false
			}
			for name, property := range properties {
				children, ok := strictSchema(property)
				if !ok {
					return 0, false
				}
				optional += children
				if !slices.Contains(required, name) {
					optional++
				}
			}
		case "items":
			var items map[string]json.RawMessage
			if json.Unmarshal(raw, &items) != nil {
				return 0, false
			}
			children, ok := strictSchema(items)
			if !ok {
				return 0, false
			}
			optional += children
		case "minItems":
			if string(raw) != "0" && string(raw) != "1" {
				return 0, false
			}
		default:
			return 0, false
		}
	}
	return optional, true
}
