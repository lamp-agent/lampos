package openai

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

// ResponsesClient adapts the stateless OpenAI Responses API.
type ResponsesClient struct {
	client *Client
}

// NewResponses accepts an origin or a versioned base URL such as https://api.openai.com/v1.
func NewResponses(e model.Endpoint, client *http.Client, lookup func(string) string) (*ResponsesClient, error) {
	if e.Protocol != "openai-responses" {
		return nil, errors.New("expected OpenAI Responses endpoint")
	}
	if err := e.Validate(); err != nil {
		return nil, err
	}
	if lookup == nil {
		lookup = os.Getenv
	}
	u, err := model.VersionedURL(e.BaseURL, "v1")
	if err != nil {
		return nil, err
	}
	e.BaseURL = u.String()
	e.Pricing = e.Pricing.Clone()
	return &ResponsesClient{client: &Client{
		endpoint: e, http: model.EndpointClient(client), slots: make(chan struct{}, e.MaxConcurrency), key: lookup,
	}}, nil
}

func (p *ResponsesClient) turn(ctx context.Context, req *model.ChatRequest) (*Client, error) {
	c := *p.client
	var err error
	c.key, err = c.endpoint.BindTurn(ctx, req, c.key)
	return &c, err
}

func (p *ResponsesClient) body(req model.ChatRequest, stream bool) (map[string]any, error) {
	if len(req.Messages) == 0 {
		return nil, errors.New("empty chat history")
	}
	modelID := req.Model
	if modelID == "" {
		modelID = p.client.endpoint.Model
	}
	body := map[string]any{"model": modelID, "stream": stream, "store": false}
	if req.MaxCompletionTokens < 0 {
		return nil, errors.New("negative completion token limit")
	}
	if req.MaxCompletionTokens > 0 {
		body["max_output_tokens"] = req.MaxCompletionTokens
	}
	if e := p.client.endpoint; e.ExposeReasoningSummary || e.ReasoningEffort != "" {
		options := make(map[string]string)
		if e.ExposeReasoningSummary {
			options["summary"] = "auto"
		}
		if e.ReasoningEffort != "" {
			options["effort"] = e.ReasoningEffort
		}
		body["reasoning"] = options
	}
	input := make([]map[string]any, 0, len(req.Messages))
	for i, m := range req.Messages {
		// Move only the first system message to instructions. Keep later
		// system messages in sequence so turn-specific guidance cannot
		// move ahead of the cached prefix or other conversation items.
		if i == 0 && m.Role == api.System {
			instructions, err := responsesText(m.Parts)
			if err != nil {
				return nil, err
			}
			if instructions != "" {
				body["instructions"] = instructions
			}
			continue
		}
		if items := replayResponse(req, m); items != nil {
			input = append(input, items...)
			continue
		}
		var err error
		input, err = appendResponsesMessage(input, m)
		if err != nil {
			return nil, err
		}
	}
	body["input"] = input

	tools, err := model.CanonicalTools(req.Tools)
	if err != nil {
		return nil, err
	}
	if len(tools) > 0 {
		// Stateless reasoning models may need this explicit opt-in on older
		// API revisions. No server-side conversation or previous_response_id.
		body["include"] = []string{"reasoning.encrypted_content"}
		defs := make([]map[string]any, 0, len(tools))
		for _, t := range tools {
			// Keep the registered schema intact. Strict-mode normalization
			// would make optional arguments required on Responses.
			defs = append(defs, map[string]any{
				"type": "function", "name": t.Name, "description": t.Description, "parameters": t.Parameters, "strict": false,
			})
		}
		body["tools"] = defs
	}
	if choice := req.ToolChoice; choice != nil {
		wire, err := responsesToolChoice(*choice, tools)
		if err != nil {
			return nil, err
		}
		body["tool_choice"] = wire
	}
	return body, nil
}

func responsesText(parts []model.Part) (string, error) {
	var text strings.Builder
	for i, part := range parts {
		if part.ImageURL != "" {
			return "", errors.New("expected text-only model message")
		}
		if i != 0 {
			text.WriteByte('\n')
		}
		text.WriteString(part.Text)
	}
	return text.String(), nil
}

func appendResponsesMessage(input []map[string]any, m model.Message) ([]map[string]any, error) {
	if m.Role == api.Tool {
		if m.ToolCallID == "" {
			return nil, errors.New("missing tool call ID for output")
		}
		text, err := responsesText(m.Parts)
		if err != nil {
			return nil, err
		}
		return append(input, map[string]any{"type": "function_call_output", "call_id": m.ToolCallID, "output": text}), nil
	}
	if m.Role != api.User && m.Role != api.Assistant && m.Role != api.System {
		return nil, errors.New("unsupported model message role")
	}
	if len(m.Parts) != 0 {
		content := make([]map[string]string, 0, len(m.Parts))
		for _, part := range m.Parts {
			if part.ImageURL != "" {
				if part.Text != "" {
					return nil, errors.New("a part must hold one modality")
				}
				content = append(content, map[string]string{"type": "input_image", "image_url": part.ImageURL, "detail": "auto"})
			} else {
				content = append(content, map[string]string{"type": "input_text", "text": part.Text})
			}
		}
		input = append(input, map[string]any{"type": "message", "role": m.Role, "content": content})
	}
	for _, call := range m.ToolCalls {
		if m.Role != api.Assistant || call.ID == "" || call.Name == "" {
			return nil, errors.New("invalid historical function call")
		}
		input = append(input, map[string]any{
			"type": "function_call", "call_id": call.ID, "name": call.Name, "arguments": call.Arguments,
		})
	}
	return input, nil
}

func responsesToolChoice(choice model.ToolChoice, tools []model.ToolDefinition) (any, error) {
	switch choice.Mode {
	case "auto", "none", "required":
		if choice.Name != "" {
			return nil, errors.New("function name requires function mode")
		}
		return choice.Mode, nil
	case "function":
		for _, tool := range tools {
			if tool.Name == choice.Name {
				return map[string]string{"type": "function", "name": choice.Name}, nil
			}
		}
		return nil, errors.New("selected function is missing from tools")
	default:
		return nil, errors.New("unsupported tool choice")
	}
}

type responsesUsage struct {
	Input   int64 `json:"input_tokens"`
	Output  int64 `json:"output_tokens"`
	Total   int64 `json:"total_tokens"`
	Details struct {
		Cached *int64 `json:"cached_tokens"`
	} `json:"input_tokens_details"`
}

type responsesError struct {
	Code string `json:"code"`
}

func (e *responsesError) fault() error {
	if e != nil {
		switch e.Code {
		case "server_error", "internal_server_error", "vector_store_timeout":
			return fault.UpstreamHTTP(http.StatusServiceUnavailable, 0, nil)
		case "rate_limit_exceeded", "insufficient_quota":
			return fault.UpstreamHTTP(http.StatusTooManyRequests, 0, nil)
		}
	}
	return fault.New(fault.InternalInvariant, errors.New("upstream Responses error"))
}

type responsesOutput struct {
	Encrypted string            `json:"encrypted_content"`
	Summary   []responseSummary `json:"summary"`
	Type      string            `json:"type"`
	ID        string            `json:"id"`
	Role      api.Role          `json:"role"`
	CallID    string            `json:"call_id"`
	Name      string            `json:"name"`
	Arguments string            `json:"arguments"`
	Status    string            `json:"status"`
	Content   []struct {
		Type    string `json:"type"`
		Text    string `json:"text"`
		Refusal string `json:"refusal"`
	} `json:"content"`
}

func (o responsesOutput) toolCall() model.ToolCall {
	return model.ToolCall{ID: o.CallID, Name: o.Name, Arguments: o.Arguments}
}

type responsesReply struct {
	Model      responseModel     `json:"model"`
	Status     string            `json:"status"`
	Output     []responsesOutput `json:"output"`
	Usage      *responsesUsage   `json:"usage"`
	Error      *responsesError   `json:"error"`
	Incomplete struct {
		Reason string `json:"reason"`
	} `json:"incomplete_details"`
}

func (r responsesReply) usage(pricing *model.TokenPricing) (*model.Usage, error) {
	if r.Usage == nil {
		return nil, nil
	}
	u := model.Usage{InputTokens: r.Usage.Input, OutputTokens: r.Usage.Output, TotalTokens: r.Usage.Total}
	if n := r.Usage.Details.Cached; n != nil {
		u.CachedPromptTokens, u.ReportedZeroCacheHits = *n, *n == 0
	}
	if err := u.ValidateAfter(model.Usage{}); err != nil {
		return nil, fault.New(fault.InternalInvariant, err)
	}
	u = u.WithPricing(pricing)
	return &u, nil
}

func (r responsesReply) finish() (string, error) {
	if r.Error != nil || r.Status == "failed" {
		return "", r.Error.fault()
	}
	switch r.Status {
	case "completed":
		return "stop", nil
	case "incomplete":
		switch r.Incomplete.Reason {
		case "max_output_tokens":
			return "length", nil
		case "content_filter":
			return "content_filter", nil
		}
	}
	return "", fault.New(fault.InternalInvariant, errors.New("invalid Responses terminal status"))
}

func (r responsesReply) output(finish string) (string, []model.ToolCall, error) {
	var text strings.Builder
	var calls []model.ToolCall
	var callBytes int
	var ids map[string]bool
	for _, item := range r.Output {
		switch item.Type {
		case "message":
			if item.Role != api.Assistant {
				return "", nil, errors.New("invalid Responses output message role")
			}
			for _, part := range item.Content {
				switch part.Type {
				case "output_text":
					text.WriteString(part.Text)
				case "refusal":
					text.WriteString(part.Refusal)
				}
			}
		case "function_call":
			if finish != "stop" {
				continue
			}
			callBytes += len(item.CallID) + len(item.Name) + len(item.Arguments)
			if item.CallID == "" || item.Name == "" || ids[item.CallID] || len(calls) == 128 ||
				callBytes > 4<<20 || (item.Status != "" && item.Status != "completed") {
				return "", nil, errors.New("incomplete or duplicate Responses function call")
			}
			if ids == nil {
				ids = make(map[string]bool)
			}
			ids[item.CallID] = true
			calls = append(calls, item.toolCall())
		}
	}
	return text.String(), calls, nil
}

func (p *ResponsesClient) Complete(ctx context.Context, req model.ChatRequest) (result model.ChatResult, err error) {
	ctx, observation := model.ObserveChat(ctx, req, "openai", p.client.endpoint.Model)
	defer func() { observation.End(err) }()
	client, err := p.turn(ctx, &req)
	if err != nil {
		return result, err
	}
	body, err := p.body(req, false)
	if err != nil {
		return result, err
	}
	var reply responsesReply
	if err = client.request(ctx, "openai-responses", "/responses", body, func(_ context.Context, b io.Reader) error {
		return decodeReply(b, &reply)
	}); err != nil {
		return result, err
	}
	usage, err := reply.usage(p.client.endpoint.Pricing)
	if err != nil {
		return result, err
	}
	if usage != nil {
		result.Usage = *usage
	}
	finish, err := reply.finish()
	if err != nil {
		observation.Observe(string(reply.Model), "", usage, 0)
		return result, err
	}
	text, calls, err := reply.output(finish)
	if err != nil {
		observation.Observe(string(reply.Model), "", usage, 0)
		return result, fault.New(fault.InternalInvariant, err)
	}
	size := len(text)
	if len(calls) != 0 {
		finish = "tool_calls"
		for _, call := range calls {
			size += len(call.Name) + len(call.Arguments)
		}
	}
	observation.Observe(string(reply.Model), finish, usage, size)
	observation.CaptureText(text)
	result.FinishReason = finish
	result.Message = model.Message{Role: api.Assistant, Parts: []model.Part{{Text: text}}, ToolCalls: calls}
	result.Message.Continuation = reply.continuation(req, text, calls, p.client.endpoint.ExposeReasoningSummary)
	return result, nil
}
