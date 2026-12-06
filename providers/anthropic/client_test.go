package anthropic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

func mockClient(t *testing.T, handler http.HandlerFunc, configure func(*model.Endpoint)) *Client {
	t.Helper()
	s := httptest.NewServer(handler)
	t.Cleanup(s.Close)
	e := model.Endpoint{Protocol: "anthropic-messages", BaseURL: s.URL + "/proxy/v1/", Model: "claude-fixture",
		Timeout: 5 * time.Second, MaxConcurrency: 2, APIKeyEnv: "ANTHROPIC_TEST_KEY"}
	if configure != nil {
		configure(&e)
	}
	p, err := New(e, s.Client(), func(string) string { return "fixture-key" })
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func simpleRequest() model.ChatRequest {
	return model.ChatRequest{Messages: []model.Message{{Role: api.User, Parts: []model.Part{{Text: "Weather?"}}}}}
}

func TestCompleteMessagesMappingAndCanonicalCacheBreakpoints(t *testing.T) {
	requests := make(chan []byte, 2)
	p := mockClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/proxy/v1/messages" ||
			r.Header.Get("anthropic-version") != apiVersion || r.Header.Get("x-api-key") != "fixture-key" ||
			r.Header.Get("Authorization") != "" {
			t.Errorf("unexpected Messages request method, path or headers")
		}
		content, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		requests <- content
		fmt.Fprint(w, `{"type":"message","model":"claude-fixture","role":"assistant","stop_reason":"tool_use","content":[
			{"type":"thinking","thinking":"private","signature":"private-signature"},
			{"type":"text","text":"Checking."},{"type":"tool_use","id":"toolu_3","name":"alpha","input":{"count":3}}],
			"usage":{"input_tokens":12,"cache_creation_input_tokens":400,"cache_read_input_tokens":1000,"output_tokens":31}}`)
	}, func(e *model.Endpoint) { e.CacheControl = true; e.ThinkingBudgetTokens = 2048 })

	messages := []model.Message{
		{Role: api.System, CacheBreakpoint: true, Parts: []model.Part{{Text: "Stable 1."}, {Text: "Stable 2."}}},
		{Role: api.System, CacheBreakpoint: true, Parts: []model.Part{{Text: "Rolling summary."}}},
		{Role: api.User, CacheBreakpoint: true, Parts: []model.Part{{Text: "Weather?"}, {ImageURL: "data:image/png;base64,YQ=="}, {ImageURL: "https://media.example/image.webp"}}},
		{Role: api.Assistant, ToolCalls: []model.ToolCall{{ID: "toolu_1", Name: "alpha", Arguments: `{"count":1}`}, {ID: "toolu_2", Name: "zeta", Arguments: "{}"}}},
		{Role: api.Tool, ToolCallID: "toolu_1", Parts: []model.Part{{Text: "one"}}},
		{Role: api.Tool, ToolCallID: "toolu_2", Parts: []model.Part{{Text: "two"}}},
	}
	alpha := model.ToolDefinition{Name: "alpha", Parameters: json.RawMessage(`{"properties":{"count":{"type":"integer"}},"required":["count"],"type":"object","additionalProperties":false}`)}
	zeta := model.ToolDefinition{Name: "zeta", Parameters: json.RawMessage(`{"type":"object","additionalProperties":{"type":"string"}}`)}
	q := model.ChatRequest{Messages: messages, Tools: []model.ToolDefinition{zeta, alpha}, ToolChoice: &model.ToolChoice{Mode: "function", Name: "alpha"}}
	got, err := p.Complete(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	if got.FinishReason != "tool_calls" || len(got.Message.Parts) != 1 || got.Message.Parts[0].Text != "Checking." ||
		len(got.Message.ToolCalls) != 1 || got.Message.ToolCalls[0] != (model.ToolCall{ID: "toolu_3", Name: "alpha", Arguments: `{"count":3}`}) {
		t.Fatalf("unexpected response %+v", got)
	}
	if got.Usage != (model.Usage{InputTokens: 1412, OutputTokens: 31, TotalTokens: 1443, CachedPromptTokens: 1000}) {
		t.Fatalf("incorrect usage %+v", got.Usage)
	}
	first := <-requests
	q.Tools[0], q.Tools[1] = q.Tools[1], q.Tools[0]
	q.Tools[0].Parameters = json.RawMessage(`{"required":["count"],"additionalProperties":false,"type":"object","properties":{"count":{"type":"integer"}}}`)
	if _, err = p.Complete(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	if second := <-requests; string(first) != string(second) {
		t.Fatalf("noncanonical native request\n%s\n%s", first, second)
	}
	var wire requestBody
	if err := json.Unmarshal(first, &wire); err != nil {
		t.Fatal(err)
	}
	if wire.Thinking != nil || wire.ToolChoice == nil || *wire.ToolChoice != (toolChoice{Type: "tool", Name: "alpha"}) {
		t.Fatalf("invalid forced tool configuration %+v", wire)
	}
	if len(wire.System) != 3 || wire.System[0].CacheControl != nil || wire.System[1].CacheControl == nil ||
		wire.System[2].CacheControl == nil || wire.System[1].CacheControl.Type != "ephemeral" {
		t.Fatalf("system breakpoints %+v", wire.System)
	}
	if len(wire.Tools) != 2 || !wire.Tools[0].Strict || wire.Tools[0].CacheControl != nil || wire.Tools[1].Strict ||
		wire.Tools[1].CacheControl == nil || wire.Tools[1].CacheControl.Type != "ephemeral" {
		t.Fatalf("tool breakpoints %+v", wire.Tools)
	}
	if len(wire.Messages) != 3 || wire.Messages[2].Role != api.User || len(wire.Messages[2].Content) != 2 ||
		wire.Messages[2].Content[0].ToolUseID != "toolu_1" || wire.Messages[2].Content[1].ToolUseID != "toolu_2" ||
		wire.Messages[2].Content[1].Content[0].Text != "two" {
		t.Fatalf("incorrect parallel tool result mapping %+v", wire.Messages)
	}
	parts := wire.Messages[0].Content
	if len(parts) != 3 || parts[1].Source == nil || *parts[1].Source != (imageSource{Type: "base64", MediaType: "image/png", Data: "YQ=="}) ||
		parts[2].Source == nil || *parts[2].Source != (imageSource{Type: "url", URL: "https://media.example/image.webp"}) || parts[2].CacheControl == nil {
		t.Fatalf("incorrect image or breakpoint mapping %+v", parts)
	}
}

func event(w io.Writer, kind, payload string) {
	fmt.Fprintf(w, "event: %s\r\ndata: %s\r\n\r\n", kind, payload)
}

func TestStreamMessagesThinkingToolsAndCumulativeUsage(t *testing.T) {
	for _, expose := range []bool{false, true} {
		t.Run(fmt.Sprintf("expose=%t", expose), func(t *testing.T) {
			p := mockClient(t, func(w http.ResponseWriter, r *http.Request) {
				var body requestBody
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				display := "omitted"
				if expose {
					display = "summarized"
				}
				if !body.Stream || body.MaxTokens != 3000 || body.Thinking == nil ||
					*body.Thinking != (thinking{Type: "enabled", BudgetTokens: 2048, Display: display}) {
					t.Errorf("incorrect stream request %+v", body)
				}
				w.Header().Set("Content-Type", "text/event-stream")
				event(w, "ping", `{"type":"ping"}`)
				event(w, "message_start", `{"type":"message_start","message":{"model":"claude-fixture","content":[],"usage":{"input_tokens":100,"cache_creation_input_tokens":50,"cache_read_input_tokens":600,"output_tokens":1}}}`)
				event(w, "content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}`)
				event(w, "content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"Check "}}`)
				event(w, "content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"the weather."}}`)
				event(w, "content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"secret-signature"}}`)
				event(w, "content_block_stop", `{"type":"content_block_stop","index":0}`)
				event(w, "content_block_start", `{"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}`)
				event(w, "content_block_delta", `{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Checking."}}`)
				event(w, "content_block_stop", `{"type":"content_block_stop","index":1}`)
				event(w, "content_block_start", `{"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"toolu_1","name":"weather","input":{}}}`)
				event(w, "content_block_delta", `{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"city\":"}}`)
				event(w, "content_block_delta", `{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"\"Paris\"}"}}`)
				event(w, "content_block_stop", `{"type":"content_block_stop","index":2}`)
				event(w, "content_block_start", `{"type":"content_block_start","index":3,"content_block":{"type":"tool_use","id":"toolu_2","name":"clock","input":{}}}`)
				event(w, "content_block_stop", `{"type":"content_block_stop","index":3}`)
				event(w, "message_delta", `{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":30}}`)
				event(w, "message_stop", `{"type":"message_stop"}`)
			}, func(e *model.Endpoint) { e.ThinkingBudgetTokens = 2048; e.ExposeReasoningSummary = expose })

			q := simpleRequest()
			q.MaxCompletionTokens = 3000
			var summary, text, finish string
			var usage model.Usage
			receipts := 0
			var calls []model.ToolCall
			args := make(map[int]string)
			err := p.Stream(t.Context(), q, func(d model.ChatDelta) error {
				summary += d.PublicSummary
				text += d.Text
				if d.FinishReason != "" {
					finish, calls = d.FinishReason, d.ToolCalls
				}
				for _, fragment := range d.Tools {
					args[fragment.Index] += fragment.Arguments
				}
				if d.Usage != nil {
					if err := d.Usage.ValidateAfter(usage); err != nil {
						return err
					}
					receipts++
					usage = *d.Usage
				}
				return nil
			})
			wantSummary := ""
			if expose {
				wantSummary = "Check the weather."
			}
			if err != nil || summary != wantSummary || text != "Checking." || finish != "tool_calls" {
				t.Fatalf("summary=%q text=%q finish=%q err=%v", summary, text, finish, err)
			}
			if len(calls) != 2 || calls[0] != (model.ToolCall{ID: "toolu_1", Name: "weather", Arguments: `{"city":"Paris"}`}) ||
				calls[1] != (model.ToolCall{ID: "toolu_2", Name: "clock", Arguments: "{}"}) || args[0] != calls[0].Arguments || args[1] != calls[1].Arguments {
				t.Fatalf("calls=%+v args=%+v", calls, args)
			}
			if receipts != 2 || usage != (model.Usage{InputTokens: 750, OutputTokens: 30, TotalTokens: 780, CachedPromptTokens: 600}) {
				t.Fatalf("usage=%+v receipts=%d", usage, receipts)
			}
		})
	}
}

func TestRetryHeadersAndSSEErrors(t *testing.T) {
	cases := []struct {
		name          string
		status        int
		streamError   string
		retryAfter    string
		resetSeconds  int
		category      fault.Category
		expectSeconds int64
	}{
		{"429 standard retry header", 429, "", "6", 30, fault.CapacityExhausted, 6},
		{"429 rate reset", 429, "", "", 30, fault.CapacityExhausted, 30},
		{"stream rate limit", 200, "rate_limit_error", "7", 0, fault.CapacityExhausted, 7},
		{"stream overload", 200, "overloaded_error", "8", 0, fault.TransientUpstream, 8},
		{"stream auth rejection", 200, "authentication_error", "", 0, fault.InternalInvariant, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := mockClient(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Retry-After", tc.retryAfter)
				if tc.resetSeconds > 0 {
					w.Header().Set("anthropic-ratelimit-input-tokens-reset", time.Now().Add(time.Duration(tc.resetSeconds)*time.Second).Truncate(time.Second).Format(time.RFC3339Nano))
					w.Header().Set("anthropic-ratelimit-requests-reset", "invalid")
				}
				w.WriteHeader(tc.status)
				if tc.streamError != "" {
					event(w, "error", fmt.Sprintf(`{"type":"error","error":{"type":%q,"message":"private diagnostic"}}`, tc.streamError))
				}
			}, nil)
			err := p.Stream(t.Context(), simpleRequest(), func(model.ChatDelta) error {
				t.Error("failed request emitted a response")
				return nil
			})
			got := fault.Classify(err)
			if got == nil || got.Category() != tc.category || got.Envelope("").RetryAfterSeconds != tc.expectSeconds ||
				strings.Contains(err.Error(), "private diagnostic") {
				t.Fatalf("err=%v envelope=%+v", err, got)
			}
		})
	}
}

func TestUnexpectedEOFDoesNotReleaseToolCalls(t *testing.T) {
	p := mockClient(t, func(w http.ResponseWriter, _ *http.Request) {
		event(w, "message_start", `{"type":"message_start","message":{"usage":{"input_tokens":4}}}`)
		event(w, "content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"clock","input":{}}}`)
		event(w, "content_block_stop", `{"type":"content_block_stop","index":0}`)
		event(w, "message_delta", `{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":5}}`)
	}, nil)
	err := p.Stream(t.Context(), simpleRequest(), func(d model.ChatDelta) error {
		if len(d.ToolCalls) != 0 || d.FinishReason != "" {
			t.Errorf("truncated stream exposed completion: %+v", d)
		}
		return nil
	})
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("err=%v", err)
	}
}

func TestStreamCancellation(t *testing.T) {
	p := mockClient(t, func(w http.ResponseWriter, _ *http.Request) {
		event(w, "message_start", `{"type":"message_start","message":{"content":[]}}`)
		event(w, "content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`)
		event(w, "content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hi."}}`)
	}, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := p.Stream(ctx, simpleRequest(), func(model.ChatDelta) error {
		cancel()
		return ctx.Err()
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v", err)
	}
}

func TestManualThinkingPolicyAcrossProjectedTurns(t *testing.T) {
	p := Client{endpoint: model.Endpoint{Model: "fixture", CacheControl: true, ThinkingBudgetTokens: 2048}}
	q := simpleRequest()
	q.Messages = append(q.Messages,
		model.Message{Role: api.Assistant, ToolCalls: []model.ToolCall{{ID: "a", Name: "clock", Arguments: "{}"}}},
		model.Message{Role: api.Tool, ToolCallID: "a", Parts: []model.Part{{Text: "result"}}},
	)
	body, err := p.body(q, false)
	if err != nil || body.Thinking != nil {
		t.Fatalf("projected tool continuation thinking=%+v err=%v", body.Thinking, err)
	}
	q.Messages = append(q.Messages, model.Message{Role: api.User, Parts: []model.Part{{Text: "Plan reminder."}}})
	body, err = p.body(q, false)
	if err != nil || body.Thinking != nil {
		t.Fatalf("appended user text in tool continuation thinking=%+v err=%v", body.Thinking, err)
	}
	q.Messages = append(q.Messages,
		model.Message{Role: api.Assistant, Parts: []model.Part{{Text: "Previous answer."}}},
		model.Message{Role: api.User, Parts: []model.Part{{Text: "Another question."}}},
	)
	body, err = p.body(q, false)
	if err != nil || body.Thinking == nil || body.Thinking.Display != "omitted" {
		t.Fatalf("next turn thinking=%+v err=%v", body.Thinking, err)
	}
	q.MaxCompletionTokens = 1024
	body, err = p.body(q, false)
	if err != nil || body.Thinking != nil || body.MaxTokens != q.MaxCompletionTokens {
		t.Fatalf("bounded output max=%d thinking=%+v err=%v", body.MaxTokens, body.Thinking, err)
	}
	q.MaxCompletionTokens = 1800
	body, err = p.body(q, false)
	if err != nil || body.Thinking == nil || body.Thinking.BudgetTokens != 1799 {
		t.Fatalf("bounded thinking=%+v err=%v", body.Thinking, err)
	}
}

func TestSummaryCapPreservesUTF8(t *testing.T) {
	s := streamState{publicBytesLeft: maxPublicBytes}
	got := s.summary(strings.Repeat("x", maxPublicBytes-1) + "雪")
	if len(got) != maxPublicBytes-1 || !utf8.ValidString(got) || s.summary("later") != "" {
		t.Fatalf("incorrect summary boundary len=%d", len(got))
	}
}

func TestToolChoiceModesAndProviderCacheLimit(t *testing.T) {
	p := Client{endpoint: model.Endpoint{Model: "fixture", CacheControl: true}}
	q := simpleRequest()
	q.Tools = []model.ToolDefinition{{Name: "clock", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false}`)}}
	for mode, want := range map[string]string{"auto": "auto", "none": "none", "required": "any", "function": "tool"} {
		q.ToolChoice = &model.ToolChoice{Mode: mode, Name: "clock"}
		got, err := p.body(q, false)
		if err != nil || got.ToolChoice == nil || got.ToolChoice.Type != want {
			t.Fatalf("mode %q: got %+v err=%v", mode, got.ToolChoice, err)
		}
	}
	for i := range 4 {
		q.Messages = append(q.Messages, model.Message{Role: api.System, CacheBreakpoint: true, Parts: []model.Part{{Text: fmt.Sprintf("cache %d", i)}}})
	}
	if _, err := p.body(q, false); err == nil {
		t.Fatal("accepted five cache breakpoints")
	}
}
