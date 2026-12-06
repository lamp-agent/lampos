package openai

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

func responsesTestClient(t *testing.T, path string, expose bool, handle http.HandlerFunc) *ResponsesClient {
	t.Helper()
	srv := httptest.NewServer(handle)
	t.Cleanup(srv.Close)
	c, err := NewResponses(model.Endpoint{
		Protocol: "openai-responses", BaseURL: srv.URL + path, Model: "fixture", Timeout: 2 * time.Second,
		MaxConcurrency: 1, APIKeyEnv: "TEST_KEY", ExposeReasoningSummary: expose,
	}, srv.Client(), func(string) string { return "fixture-key" })
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestResponsesCompleteMapsStructuredInputAndUsage(t *testing.T) {
	requests := make(chan map[string]any, 2)
	p := responsesTestClient(t, "/proxy", false, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/proxy/v1/responses" || r.Header.Get("Authorization") != "Bearer fixture-key" {
			t.Errorf("unexpected Responses request %s %s: %v", r.Method, r.URL.Path, r.Header)
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		requests <- body
		fmt.Fprint(w, `{
		  "status":"completed",
		  "output":[
		    {"type":"reasoning","content":[{"type":"reasoning_text","text":"private"}]},
		    {"type":"message","role":"assistant","content":[{"type":"output_text","text":"Checking."}]},
		    {"type":"function_call","id":"fc_next","call_id":"call_next","name":"lookup","arguments":"{\"x\":1}","status":"completed"}
		  ],
		  "usage":{"input_tokens":21,"output_tokens":7,"total_tokens":28,"input_tokens_details":{"cached_tokens":13}}
		}`)
	})
	q := model.ChatRequest{
		Model: "explicit", MaxCompletionTokens: 512,
		Messages: []model.Message{
			{Role: api.System, CacheBreakpoint: true, Parts: []model.Part{{Text: "Initial."}}},
			{Role: api.User, Parts: []model.Part{{Text: "Picture."}, {ImageURL: "data:image/png;base64,AA=="}}},
			{Role: api.Assistant, ToolCalls: []model.ToolCall{{ID: "call_first", Name: "lookup", Arguments: "{}"}}},
			{Role: api.Tool, ToolCallID: "call_first", Parts: []model.Part{{Text: "result"}}},
			{Role: api.System, Parts: []model.Part{{Text: "Current plan."}}},
		},
		Tools: []model.ToolDefinition{
			{Name: "second", Parameters: json.RawMessage(`{"type":"object","properties":{}}`)},
			{Name: "lookup", Parameters: json.RawMessage(`{"properties":{"x":{"type":"number"}},"type":"object"}`)},
		},
		ToolChoice: &model.ToolChoice{Mode: "function", Name: "lookup"},
	}
	out, err := p.Complete(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	if out.FinishReason != "tool_calls" || out.Message.Parts[0].Text != "Checking." ||
		!reflect.DeepEqual(out.Message.ToolCalls, []model.ToolCall{{ID: "call_next", Name: "lookup", Arguments: `{"x":1}`}}) ||
		out.Usage.InputTokens != 21 || out.Usage.OutputTokens != 7 || out.Usage.TotalTokens != 28 || out.Usage.CachedPromptTokens != 13 {
		t.Fatalf("unexpected completion %+v", out)
	}
	body := <-requests
	if body["model"] != "explicit" || body["instructions"] != "Initial." ||
		body["max_output_tokens"] != float64(512) || body["store"] != false || body["stream"] != false || body["reasoning"] != nil {
		t.Fatalf("unexpected request body %v", body)
	}
	assertResponsesJSON(t, body["input"], `[
		{"type":"message","role":"user","content":[{"type":"input_text","text":"Picture."},{"type":"input_image","image_url":"data:image/png;base64,AA==","detail":"auto"}]},
		{"type":"function_call","call_id":"call_first","name":"lookup","arguments":"{}"},
		{"type":"function_call_output","call_id":"call_first","output":"result"},
		{"type":"message","role":"system","content":[{"type":"input_text","text":"Current plan."}]}
	]`)
	assertResponsesJSON(t, body["tool_choice"], `{"type":"function","name":"lookup"}`)
	assertResponsesJSON(t, body["tools"], `[
		{"type":"function","name":"lookup","description":"","parameters":{"properties":{"x":{"type":"number"}},"type":"object"},"strict":false},
		{"type":"function","name":"second","description":"","parameters":{"type":"object","properties":{}},"strict":false}
	]`)

	// Change the dynamic suffix and reorder the declared tools. The cached
	// initial instructions and canonical tools must have identical wire form.
	q.Tools[0], q.Tools[1] = q.Tools[1], q.Tools[0]
	q.Messages[len(q.Messages)-1].Parts[0].Text = "Updated plan."
	q.ToolChoice = &model.ToolChoice{Mode: "none"}
	if _, err := p.Complete(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	next := <-requests
	if !reflect.DeepEqual(body["tools"], next["tools"]) || !reflect.DeepEqual(body["instructions"], next["instructions"]) || next["tool_choice"] != "none" {
		t.Fatalf("unstable prefix or tool choice %v", next)
	}
}

func assertResponsesJSON(t *testing.T, got any, want string) {
	t.Helper()
	var expected any
	if err := json.Unmarshal([]byte(want), &expected); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("got %#v, want %s", got, want)
	}
}

func TestResponsesStreamToolCallsAndPublicSummary(t *testing.T) {
	for _, expose := range []bool{true, false} {
		t.Run(fmt.Sprint(expose), func(t *testing.T) {
			p := responsesTestClient(t, "/v1/", expose, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/responses" {
					t.Errorf("unexpected stream path %q", r.URL.Path)
				}
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				if body["stream"] != true || (body["reasoning"] != nil) != expose {
					t.Errorf("unexpected stream payload: %v", body)
				}
				if expose && !reflect.DeepEqual(body["reasoning"], map[string]any{"summary": "auto"}) {
					t.Errorf("unexpected reasoning config: %v", body["reasoning"])
				}
				w.Header().Set("Content-Type", "text/event-stream")
				sendResponsesEvents(w,
					`{"type":"response.created","response":{"status":"in_progress"}}`,
					`{"type":"response.reasoning_text.delta","delta":"private reasoning"}`,
					`{"type":"response.reasoning_summary_text.delta","delta":"Checking "}`,
					`{"type":"response.reasoning_summary_text.delta","delta":"options."}`,
					`{"type":"response.output_text.delta","delta":"Here"}`,
					`{"type":"response.output_text.delta","delta":"."}`,
					`{"type":"response.output_item.added","output_index":2,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":""}}`,
					`{"type":"response.function_call_arguments.delta","item_id":"fc_1","output_index":2,"delta":"{\"x\":"}`,
					`{"type":"response.function_call_arguments.delta","item_id":"fc_1","output_index":2,"delta":"1}"}`,
					`{"type":"response.function_call_arguments.done","item_id":"fc_1","output_index":2,"arguments":"{\"x\":1}"}`,
					`{"type":"response.completed","response":{"status":"completed","output":[
						{"type":"reasoning","content":[{"type":"reasoning_text","text":"private"}]},
						{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Here."}]},
						{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{\"x\":1}","status":"completed"}],
						"usage":{"input_tokens":23,"output_tokens":7,"total_tokens":30,"input_tokens_details":{"cached_tokens":9}}}}`,
				)
			})
			var text, summary, finish string
			var calls []model.ToolCall
			var streamedCall model.ToolCall
			var receipts []model.Usage
			err := p.Stream(t.Context(), responsesTestQuestion(), func(d model.ChatDelta) error {
				text += d.Text
				summary += d.PublicSummary
				if d.FinishReason != "" {
					finish = d.FinishReason
					calls = d.ToolCalls
				}
				if d.Usage != nil {
					receipts = append(receipts, *d.Usage)
				}
				for _, tool := range d.Tools {
					if tool.Index != 0 {
						t.Errorf("expected a dense tool index; got %d", tool.Index)
					}
					streamedCall.ID += tool.ID
					streamedCall.Name += tool.Name
					streamedCall.Arguments += tool.Arguments
				}
				return nil
			})
			expected := model.ToolCall{ID: "call_1", Name: "lookup", Arguments: `{"x":1}`}
			wantSummary := ""
			if expose {
				wantSummary = "Checking options."
			}
			if err != nil || text != "Here." || summary != wantSummary || finish != "tool_calls" ||
				!reflect.DeepEqual(calls, []model.ToolCall{expected}) || streamedCall != expected {
				t.Fatalf("text=%q summary=%q finish=%q tools=%+v fragments=%+v err=%v", text, summary, finish, calls, streamedCall, err)
			}
			if len(receipts) != 1 || receipts[0].InputTokens != 23 || receipts[0].OutputTokens != 7 ||
				receipts[0].TotalTokens != 30 || receipts[0].CachedPromptTokens != 9 {
				t.Fatalf("unexpected usage %+v", receipts)
			}
		})
	}
}

func responsesTestQuestion() model.ChatRequest {
	return model.ChatRequest{Messages: []model.Message{{Role: api.User, Parts: []model.Part{{Text: "test"}}}}}
}

func sendResponsesEvents(w io.Writer, frames ...string) {
	for _, frame := range frames {
		for _, line := range strings.Split(frame, "\n") {
			fmt.Fprintln(w, "data: "+line)
		}
		fmt.Fprintln(w)
	}
}

func TestResponsesStreamPreservesUsageOnFailureAndTruncation(t *testing.T) {
	for _, tc := range []struct {
		name, final string
		category    fault.Category
		usage       bool
		wantEOF     bool
	}{
		{"failed", `{"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"private detail"},"usage":{"input_tokens":2,"output_tokens":1,"total_tokens":3}}}`, fault.TransientUpstream, true, false},
		{"limited", `{"type":"error","code":"rate_limit_exceeded","message":"private detail"}`, fault.CapacityExhausted, false, false},
		{"truncated", "[DONE]", "", false, true},
		{"missing_snapshot", `{"type":"response.completed"}`, fault.InternalInvariant, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := responsesTestClient(t, "", false, func(w http.ResponseWriter, r *http.Request) {
				sendResponsesEvents(w, `{"type":"response.output_text.delta","delta":"Visible."}`, tc.final)
			})
			var text string
			var usage *model.Usage
			err := p.Stream(t.Context(), responsesTestQuestion(), func(d model.ChatDelta) error {
				text += d.Text
				if d.Usage != nil {
					usage = d.Usage
				}
				if d.FinishReason != "" || len(d.ToolCalls) != 0 {
					t.Errorf("unexpected completion: %+v", d)
				}
				return nil
			})
			if err == nil || strings.Contains(err.Error(), "private detail") || text != "Visible." ||
				(usage != nil) != tc.usage || (usage != nil && usage.TotalTokens != 3) {
				t.Fatalf("text=%q usage=%+v err=%v", text, usage, err)
			}
			if tc.wantEOF {
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("expected truncation, got %v", err)
				}
			} else if fault.Classify(err).Category() != tc.category {
				t.Fatalf("category=%s want %s", fault.Classify(err).Category(), tc.category)
			}
		})
	}
}

func TestResponsesStreamIncompleteDoesNotReleaseCalls(t *testing.T) {
	p := responsesTestClient(t, "", false, func(w http.ResponseWriter, r *http.Request) {
		sendResponsesEvents(w,
			`{"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":""}}`,
			`{"type":"response.function_call_arguments.delta","item_id":"fc_1","output_index":0,"delta":"{"}`,
			`{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},
				"output":[{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{","status":"incomplete"}],
				"usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5,"input_tokens_details":{"cached_tokens":0}}}}`,
		)
	})
	var terminal model.ChatDelta
	err := p.Stream(t.Context(), responsesTestQuestion(), func(d model.ChatDelta) error {
		if d.FinishReason != "" {
			terminal = d
		}
		return nil
	})
	if err != nil || terminal.FinishReason != "length" || len(terminal.ToolCalls) != 0 ||
		terminal.Usage == nil || !terminal.Usage.ReportedZeroCacheHits {
		t.Fatalf("terminal %+v, err=%v", terminal, err)
	}
}
