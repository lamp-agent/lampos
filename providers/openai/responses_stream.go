package openai

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

type responsesEvent struct {
	Type        string          `json:"type"`
	OutputIndex int             `json:"output_index"`
	ItemID      string          `json:"item_id"`
	Delta       string          `json:"delta"`
	Arguments   string          `json:"arguments"`
	Item        responsesOutput `json:"item"`
	Response    *responsesReply `json:"response"`
	Code        string          `json:"code"`
}

type responsesToolStream struct {
	index int
	tool  responsesOutput
	args  strings.Builder
	done  bool
}

type responsesStream struct {
	req              model.ChatRequest
	summaries        bool
	completed        map[int]responsesOutput
	completedBytes   int
	incompleteLayout bool
	calls            map[int]*responsesToolStream
	order            []int
	argumentBytes    int
	summaryRemaining int
	sawText          bool
}

var errResponsesTerminal = errors.New("Responses terminal event received")

func (p *ResponsesClient) Stream(ctx context.Context, req model.ChatRequest, emit func(model.ChatDelta) error) (err error) {
	if emit == nil {
		return errors.New("missing stream consumer")
	}
	ctx, observation := model.ObserveChat(ctx, req, "openai", p.client.endpoint.Model)
	defer func() { observation.End(err) }()
	client, err := p.turn(ctx, &req)
	if err != nil {
		return err
	}
	body, err := p.body(req, true)
	if err != nil {
		return err
	}
	return p.client.endpoint.FirstTokenStream(ctx, emit, func(ctx context.Context, callback func(model.ChatDelta) error) error {
		return client.request(ctx, "openai-responses", "/responses", body, func(ctx context.Context, b io.Reader) error {
			state := responsesStream{calls: make(map[int]*responsesToolStream), req: req}
			if p.client.endpoint.ExposeReasoningSummary {
				state.summaries = true
				state.summaryRemaining = maxPublicSummaryBytes
			}
			err := readSSE(b, func(data []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				var event responsesEvent
				if err := json.Unmarshal(data, &event); err != nil {
					return fault.New(fault.InternalInvariant, err)
				}
				if event.Type == "response.output_item.done" && event.Item.Type != "function_call" {
					state.rememberCompleted(event, len(data))
				}
				d, terminal, err := state.event(event, p.client.endpoint.Pricing)
				if d.Text != "" || d.PublicSummary != "" || len(d.Tools) != 0 || d.Usage != nil || d.FinishReason != "" {
					var response string
					if event.Response != nil {
						response = string(event.Response.Model)
					}
					observation.Delta(response, d)
					if emitErr := callback(d); emitErr != nil {
						return emitErr
					}
				}
				if err != nil {
					return err
				}
				if terminal {
					return errResponsesTerminal
				}
				return nil
			})
			if err == errResponsesTerminal {
				return nil
			}
			if err == nil {
				return io.ErrUnexpectedEOF
			}
			return err
		})
	})
}

func (s *responsesStream) event(e responsesEvent, pricing *model.TokenPricing) (d model.ChatDelta, terminal bool, err error) {
	switch e.Type {
	case "response.output_text.delta", "response.refusal.delta":
		d.Text = e.Delta
		s.sawText = s.sawText || d.Text != ""
	case "response.reasoning_summary_text.delta":
		d.PublicSummary = appendPublicSummary(e.Delta, &s.summaryRemaining)
	case "response.output_item.added":
		if e.Item.Type == "function_call" {
			d, err = s.addTool(e)
		}
	case "response.function_call_arguments.delta", "response.function_call_arguments.done":
		d, err = s.toolArguments(e)
	case "response.completed", "response.incomplete", "response.failed":
		d, err = s.finish(e, pricing)
		terminal = true
	case "error":
		err = (&responsesError{Code: e.Code}).fault()
	}
	return d, terminal, err
}

func (s *responsesStream) addTool(e responsesEvent) (model.ChatDelta, error) {
	item := e.Item
	if e.OutputIndex < 0 || len(s.calls) >= 128 || s.calls[e.OutputIndex] != nil ||
		item.CallID == "" || item.Name == "" {
		return model.ChatDelta{}, errors.New("invalid Responses function call start")
	}
	call := &responsesToolStream{index: len(s.order), tool: item}
	s.calls[e.OutputIndex] = call
	s.order = append(s.order, e.OutputIndex)
	s.argumentBytes += len(item.CallID) + len(item.Name)
	return s.appendArguments(call, item.Arguments, true)
}

func (s *responsesStream) toolArguments(e responsesEvent) (model.ChatDelta, error) {
	call := s.calls[e.OutputIndex]
	if call == nil || call.done || (call.tool.ID != "" && e.ItemID != "" && e.ItemID != call.tool.ID) {
		return model.ChatDelta{}, errors.New("unknown Responses function call item")
	}
	if e.Type == "response.function_call_arguments.done" {
		call.done = true
		if call.args.Len() == 0 {
			return s.appendArguments(call, e.Arguments, false)
		}
		if call.args.String() != e.Arguments {
			return model.ChatDelta{}, errors.New("Responses function call arguments changed at completion")
		}
		return model.ChatDelta{}, nil
	}
	return s.appendArguments(call, e.Delta, false)
}

func (s *responsesStream) appendArguments(call *responsesToolStream, args string, first bool) (model.ChatDelta, error) {
	s.argumentBytes += len(args)
	if s.argumentBytes > 4<<20 {
		return model.ChatDelta{}, errors.New("Responses function calls exceed size limit")
	}
	call.args.WriteString(args)
	part := model.ToolDelta{Index: call.index, ToolCall: model.ToolCall{Arguments: args}}
	if first {
		part.ID, part.Name = call.tool.CallID, call.tool.Name
	}
	return model.ChatDelta{Tools: []model.ToolDelta{part}}, nil
}

func (s *responsesStream) finish(e responsesEvent, pricing *model.TokenPricing) (model.ChatDelta, error) {
	if e.Response == nil {
		return model.ChatDelta{}, errors.New("missing Responses terminal receipt")
	}
	r := *e.Response
	status := e.Type[len("response."):]
	if r.Status == "" {
		r.Status = status
	}
	usage, err := r.usage(pricing)
	d := model.ChatDelta{Usage: usage}
	if err != nil {
		return d, err
	}
	if r.Status != status {
		return d, errors.New("inconsistent Responses terminal status")
	}
	finish, err := r.finish()
	if err != nil {
		return d, err
	}
	// A terminal envelope can omit output on a proxy that already sent
	// each item. The native API supplies the authoritative output array.
	if r.Output == nil && finish == "stop" {
		for _, index := range s.order {
			call := s.calls[index]
			if !call.done {
				return d, errors.New("missing completed Responses function call")
			}
			item := call.tool
			item.Status = "completed"
			item.Arguments = call.args.String()
			r.Output = append(r.Output, item)
		}
		if merged := s.mergeCompleted(r.Output); merged != nil {
			r.Output = merged
		}
	} else if finish == "stop" {
		for index, call := range s.calls {
			if index >= len(r.Output) || !call.matches(r.Output[index]) {
				return d, errors.New("inconsistent Responses function call receipt")
			}
		}
	}
	text, calls, err := r.output(finish)
	if err != nil {
		return d, err
	}
	d.FinishReason = finish
	if !s.sawText {
		d.Text = text
	}
	if len(calls) != 0 {
		d.ToolCalls = calls
		d.FinishReason = "tool_calls"
		d.Continuation = r.continuation(s.req, text, calls, s.summaries)
	}
	return d, nil
}

func (c *responsesToolStream) matches(item responsesOutput) bool {
	return item.Type == "function_call" && item.CallID == c.tool.CallID && item.Name == c.tool.Name &&
		(c.tool.ID == "" || item.ID == "" || c.tool.ID == item.ID) &&
		(c.args.Len() == 0 || item.Arguments == c.args.String())
}
