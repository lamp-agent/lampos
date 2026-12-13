package gemini

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/sse"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

type outputPart struct {
	Text         string        `json:"text"`
	Thought      bool          `json:"thought"`
	Signature    string        `json:"thoughtSignature"`
	FunctionCall *functionCall `json:"functionCall"`
}

type generateReply struct {
	Candidates []struct {
		Index   int `json:"index"`
		Content struct {
			Role  string       `json:"role"`
			Parts []outputPart `json:"parts"`
		} `json:"content"`
		Finish string `json:"finishReason"`
	} `json:"candidates"`
	PromptFeedback struct {
		BlockReason string `json:"blockReason"`
	} `json:"promptFeedback"`
	ModelVersion string     `json:"modelVersion"`
	Usage        *wireUsage `json:"usageMetadata"`
	Error        *wireError `json:"error"`
}

type wireUsage struct {
	Prompt   *int64 `json:"promptTokenCount"`
	ToolUse  *int64 `json:"toolUsePromptTokenCount"`
	Output   *int64 `json:"candidatesTokenCount"`
	Thoughts *int64 `json:"thoughtsTokenCount"`
	Cached   *int64 `json:"cachedContentTokenCount"`
	Total    *int64 `json:"totalTokenCount"`
}

func (u *wireUsage) tokenUsage(previous wireUsage) (wireUsage, model.Usage, error) {
	latest := *u
	for _, pair := range [][2]**int64{{&latest.Prompt, &previous.Prompt}, {&latest.ToolUse, &previous.ToolUse}, {&latest.Output, &previous.Output}, {&latest.Thoughts, &previous.Thoughts}, {&latest.Cached, &previous.Cached}} {
		if *pair[0] == nil {
			*pair[0] = *pair[1]
		}
	}
	value := func(p *int64) int64 {
		if p == nil {
			return 0
		}
		return *p
	}
	prompt, toolUse, output, thoughts := value(latest.Prompt), value(latest.ToolUse), value(latest.Output), value(latest.Thoughts)
	if prompt < 0 || toolUse < 0 || output < 0 || thoughts < 0 || prompt > math.MaxInt64-toolUse || output > math.MaxInt64-thoughts {
		return wireUsage{}, model.Usage{}, errors.New("invalid Gemini token usage")
	}
	usage := model.Usage{InputTokens: prompt + toolUse, OutputTokens: output + thoughts, CachedPromptTokens: value(latest.Cached), ReportedZeroCacheHits: latest.Cached != nil && *latest.Cached == 0}
	if usage.InputTokens > math.MaxInt64-usage.OutputTokens || usage.CachedPromptTokens > prompt {
		return wireUsage{}, model.Usage{}, errors.New("inconsistent Gemini token usage")
	}
	usage.TotalTokens = usage.InputTokens + usage.OutputTokens
	if latest.Total != nil && *latest.Total != usage.TotalTokens {
		return wireUsage{}, model.Usage{}, errors.New("inconsistent Gemini total token usage")
	}
	return latest, usage, nil
}

type generation struct {
	// Synthetic IDs are independent of framing and response metadata. The
	// request body contains prior calls, distinguishing steps within a turn.
	seed         [sha256.Size]byte
	calls        []model.ToolCall
	callBytes    int
	summaryBytes int
	finish       string
	wireUsage    wireUsage
	usage        model.Usage
	receipt      partRecorder
}

func (g *generation) consume(r generateReply, pricing *model.TokenPricing) (model.ChatDelta, error) {
	var d model.ChatDelta
	if r.Usage != nil {
		latest, usage, err := r.Usage.tokenUsage(g.wireUsage)
		if err != nil || usage.ValidateAfter(g.usage) != nil {
			return d, fault.New(fault.InternalInvariant, errors.New("invalid Gemini usage receipt"))
		}
		priced := usage.WithPricing(pricing)
		g.wireUsage, g.usage = latest, priced
		d.Usage = &priced
	}
	if r.Error != nil {
		return d, r.Error.fault()
	}
	if len(r.Candidates) == 0 {
		if r.PromptFeedback.BlockReason != "" && r.PromptFeedback.BlockReason != "BLOCK_REASON_UNSPECIFIED" {
			g.finish = "content_filter"
		}
		return d, nil
	}
	if len(r.Candidates) != 1 || r.Candidates[0].Index != 0 || g.finish != "" {
		return d, fault.New(fault.InternalInvariant, errors.New("unexpected Gemini candidate"))
	}
	c := r.Candidates[0]
	if c.Content.Role != "" && c.Content.Role != "model" {
		return d, fault.New(fault.InternalInvariant, errors.New("unexpected Gemini candidate role"))
	}
	var visible, summary strings.Builder
	for _, p := range c.Content.Parts {
		g.receipt.record(p)
		switch {
		case p.Thought:
			const maxSummaryBytes = 4 << 10
			remaining := maxSummaryBytes - g.summaryBytes
			if remaining <= 0 {
				continue
			}
			text := p.Text
			if len(text) > remaining {
				for !utf8.RuneStart(text[remaining]) {
					remaining--
				}
				text = text[:remaining]
				g.summaryBytes = maxSummaryBytes
			} else {
				g.summaryBytes += len(text)
			}
			summary.WriteString(text)
		case p.FunctionCall != nil:
			call, err := g.addCall(*p.FunctionCall)
			if err != nil {
				return d, fault.New(fault.InternalInvariant, err)
			}
			d.Tools = append(d.Tools, model.ToolDelta{Index: len(g.calls) - 1, ToolCall: call})
		default:
			visible.WriteString(p.Text)
		}
	}
	d.Text, d.PublicSummary = visible.String(), summary.String()
	switch c.Finish {
	case "", "FINISH_REASON_UNSPECIFIED":
	case "STOP":
		g.finish = "stop"
		if len(g.calls) > 0 {
			g.finish = "tool_calls"
		}
	case "MAX_TOKENS":
		g.finish = "length"
	case "SAFETY", "RECITATION", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII", "IMAGE_SAFETY", "IMAGE_PROHIBITED_CONTENT", "IMAGE_RECITATION":
		g.finish = "content_filter"
	default:
		return d, fault.New(fault.InternalInvariant, errors.New("unsupported Gemini finish reason"))
	}
	return d, nil
}

func (g *generation) addCall(input functionCall) (model.ToolCall, error) {
	args, err := objectArguments(input.Args)
	if err != nil {
		return model.ToolCall{}, err
	}
	call := model.ToolCall{ID: input.ID, Name: input.Name, Arguments: string(args)}
	if call.ID == "" {
		call.ID = fmt.Sprintf("%s%x_%d", syntheticCallPrefix, g.seed[:16], len(g.calls))
	} else if strings.HasPrefix(call.ID, syntheticCallPrefix) {
		return model.ToolCall{}, errors.New("Gemini call ID uses a reserved prefix")
	}
	g.callBytes += len(call.ID) + len(call.Name) + len(call.Arguments)
	if call.Name == "" || len(g.calls) >= 128 || g.callBytes > 4<<20 {
		return model.ToolCall{}, errors.New("invalid Gemini tool call")
	}
	for _, previous := range g.calls {
		if previous.ID == call.ID {
			return model.ToolCall{}, errors.New("duplicate Gemini tool call ID")
		}
	}
	g.calls = append(g.calls, call)
	return call, nil
}

func (p Client) Complete(ctx context.Context, req model.ChatRequest) (out model.ChatResult, err error) {
	ctx, observation := model.ObserveChat(ctx, req, "gemini", p.endpoint.Model)
	defer func() { observation.End(err) }()
	p.key, err = p.endpoint.BindTurn(ctx, &req, p.key)
	if err != nil {
		return out, err
	}
	id, data, err := p.chatRequest(req)
	if err != nil {
		return out, err
	}
	var r generateReply
	err = p.request(ctx, id, "generateContent", false, data, func(_ context.Context, b io.Reader) error { return decodeReply(b, &r) })
	if err != nil {
		return out, err
	}
	g := generation{seed: sha256.Sum256(data), receipt: partRecorder{summaries: p.endpoint.ExposeReasoningSummary}}
	d, err := g.consume(r, p.endpoint.Pricing)
	out.Usage = g.usage
	if err != nil {
		observation.Observe(r.ModelVersion, "", d.Usage, 0)
		return out, err
	}
	if g.finish == "" {
		return out, fault.New(fault.InternalInvariant, errors.New("Gemini reply has no terminal candidate"))
	}
	out.Message.Role = api.Assistant
	if d.Text != "" {
		out.Message.Parts = []model.Part{{Text: d.Text}}
	}
	if g.finish == "tool_calls" {
		out.Message.ToolCalls = g.calls
		out.Message.Continuation = g.receipt.capture(req, g.calls)
	}
	out.FinishReason = g.finish
	d.FinishReason = g.finish
	observation.Delta(r.ModelVersion, d)
	return out, nil
}

func (p *Client) Stream(ctx context.Context, req model.ChatRequest, emit func(model.ChatDelta) error) (err error) {
	if emit == nil {
		return errors.New("missing stream consumer")
	}
	ctx, observation := model.ObserveChat(ctx, req, "gemini", p.endpoint.Model)
	defer func() { observation.End(err) }()
	return p.endpoint.FirstTokenStream(ctx, emit, func(c context.Context, callback func(model.ChatDelta) error) error {
		return p.stream(c, req, callback, observation)
	})
}

func (p Client) stream(ctx context.Context, req model.ChatRequest, emit func(model.ChatDelta) error, observation *model.ChatObservation) error {
	var err error
	p.key, err = p.endpoint.BindTurn(ctx, &req, p.key)
	if err != nil {
		return err
	}
	id, data, err := p.chatRequest(req)
	if err != nil {
		return err
	}
	return p.request(ctx, id, "streamGenerateContent", true, data, func(ctx context.Context, b io.Reader) error {
		g := generation{seed: sha256.Sum256(data), receipt: partRecorder{summaries: p.endpoint.ExposeReasoningSummary}}
		err := readSSE(b, func(data []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var r generateReply
			if err := json.Unmarshal(data, &r); err != nil {
				return fault.New(fault.InternalInvariant, errors.New("invalid Gemini stream event"))
			}
			d, err := g.consume(r, p.endpoint.Pricing)
			if err != nil {
				if d.Usage != nil {
					receipt := model.ChatDelta{Usage: d.Usage}
					observation.Delta(r.ModelVersion, receipt)
					if consumerErr := emit(receipt); consumerErr != nil {
						return consumerErr
					}
				}
				return err
			}
			if !p.endpoint.ExposeReasoningSummary {
				d.PublicSummary = ""
			}
			observation.Delta(r.ModelVersion, d)
			if d.Text != "" || d.PublicSummary != "" || len(d.Tools) != 0 || d.Usage != nil {
				return emit(d)
			}
			return nil
		})
		if err != nil {
			return err
		}
		if g.finish == "" {
			return fault.Transport(io.ErrUnexpectedEOF)
		}
		d := model.ChatDelta{FinishReason: g.finish}
		if g.finish == "tool_calls" {
			d.ToolCalls = g.calls
			d.Continuation = g.receipt.capture(req, g.calls)
		}
		observation.Delta("", d)
		return emit(d)
	})
}

func readSSE(r io.Reader, consume func([]byte) error) error {
	const maxEventBytes = 4 << 20
	scanner := sse.NewLineScanner(r, maxEventBytes)
	var event bytes.Buffer
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			if event.Len() == 0 {
				continue
			}
			payload := bytes.TrimSpace(event.Bytes())
			if bytes.Equal(payload, []byte("[DONE]")) {
				return nil
			}
			if err := consume(payload); err != nil {
				return err
			}
			event.Reset()
			continue
		}
		if data, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			data = bytes.TrimPrefix(data, []byte(" "))
			if event.Len()+len(data)+1 > maxEventBytes {
				return fault.New(fault.InternalInvariant, errors.New("Gemini stream event exceeds size limit"))
			}
			event.Write(data)
			event.WriteByte('\n')
		}
	}
	if err := scanner.Err(); err != nil {
		return fault.Transport(api.TransportError{Cause: err})
	}
	if event.Len() > 0 {
		return fault.Transport(io.ErrUnexpectedEOF)
	}
	return nil
}
