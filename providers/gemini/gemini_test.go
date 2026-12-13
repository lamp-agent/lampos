package gemini

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

func fixtureClient(t *testing.T, handler http.HandlerFunc, configure func(*model.Endpoint)) *Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	e := model.Endpoint{Protocol: "gemini", BaseURL: server.URL, Model: "gemini-3.1-pro-preview", APIKeyEnv: "TEST_GEMINI_KEY", Timeout: 2 * time.Second, MaxConcurrency: 1}
	if configure != nil {
		configure(&e)
	}
	c, err := New(e, server.Client(), func(string) string { return "fixture" })
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestGeminiMultimodalSystemAndCanonicalFunctions(t *testing.T) {
	c := fixtureClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RequestURI() != "/proxy/v1beta/models/gemini-3.1-pro-preview:generateContent" || r.Method != http.MethodPost || r.Header.Get("x-goog-api-key") != "fixture" || r.Header.Get("Authorization") != "" {
			t.Errorf("wrong Gemini request endpoint or authorization: %s %s", r.Method, r.URL.RequestURI())
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		want := `{"contents":[{"role":"user","parts":[{"text":"Compare these"},{"inlineData":{"mimeType":"image/png","data":"YXNk"}},{"fileData":{"mimeType":"image/jpeg","fileUri":"https://assets.invalid/compare.jpeg?signature=fixture"}}]}],"systemInstruction":{"parts":[{"text":"Static instructions"},{"text":"Additional instructions"}]},"tools":[{"functionDeclarations":[{"name":"alpha","parametersJsonSchema":{"additionalProperties":false,"type":"object"}},{"name":"zeta","description":"Second tool","parametersJsonSchema":{"type":"object"}}]}],"toolConfig":{"functionCallingConfig":{"mode":"ANY","allowedFunctionNames":["zeta"]}},"generationConfig":{"maxOutputTokens":256,"thinkingConfig":{"includeThoughts":true}}}`
		if string(body) != want {
			t.Errorf("generateContent body\n got %s\nwant %s", body, want)
		}
		fmt.Fprint(w, `{"candidates":[{"content":{"role":"model","parts":[{"text":"Summary","thought":true},{"text":"Answer","thoughtSignature":"opaque"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":30,"candidatesTokenCount":5,"cachedContentTokenCount":18,"thoughtsTokenCount":4,"toolUsePromptTokenCount":3,"totalTokenCount":42}}`)
	}, func(e *model.Endpoint) {
		e.Protocol = "google-gemini"
		e.BaseURL += "/proxy/v1beta/"
		e.ExposeReasoningSummary = true
	})
	out, err := c.Complete(t.Context(), model.ChatRequest{
		Model: "models/gemini-3.1-pro-preview",
		Messages: []model.Message{
			{Role: api.System, Parts: []model.Part{{Text: "Static instructions"}}, CacheBreakpoint: true},
			{Role: api.System, Parts: []model.Part{{Text: "Additional instructions"}}},
			{Role: api.User, Parts: []model.Part{{Text: "Compare these"}, {ImageURL: "data:image/png;base64,YXNk"}, {ImageURL: "https://assets.invalid/compare.jpeg?signature=fixture"}}},
		},
		Tools: []model.ToolDefinition{
			{Name: "zeta", Description: "Second tool", Parameters: json.RawMessage(`{"type":"object"}`)},
			{Name: "alpha", Parameters: json.RawMessage(`{ "type": "object", "additionalProperties": false }`), UntrustedOutput: true},
		},
		ToolChoice: &model.ToolChoice{Mode: "function", Name: "zeta"}, MaxCompletionTokens: 256,
	})
	want := model.Usage{InputTokens: 33, OutputTokens: 9, TotalTokens: 42, CachedPromptTokens: 18}
	if err != nil || out.FinishReason != "stop" || out.Usage != want || !reflect.DeepEqual(out.Message.Parts, []model.Part{{Text: "Answer"}}) {
		t.Fatalf("complete=%+v err=%v", out, err)
	}
}

func TestGeminiStreamAndFunctionRoundTrip(t *testing.T) {
	const callWithoutID = `{"functionCall":{"name":"lookup","args":{"x":1}},"thoughtSignature":"opaque-private"}`
	const callWithID = `{"functionCall":{"id":"provider-call","name":"lookup","args":{"x":2}}}`
	var requests atomic.Int32
	c := fixtureClient(t, func(w http.ResponseWriter, r *http.Request) {
		n := requests.Add(1)
		if n == 3 {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
				return
			}
			want := `{"contents":[{"role":"user","parts":[{"text":"Check"}]},{"role":"model","parts":[{"text":"One moment."},` + callWithoutID + "," + callWithID + `]},{"role":"user","parts":[{"functionResponse":{"name":"lookup","response":{"status":"OK"}}},{"functionResponse":{"id":"provider-call","name":"lookup","response":{"output":"failed"}}}]}]}`
			if string(body) != want {
				t.Errorf("follow-up body\n got %s\nwant %s", body, want)
			}
		}
		if n != 2 {
			if r.URL.RequestURI() != "/v1beta/models/gemini-3.1-pro-preview:generateContent" {
				t.Errorf("wrong unary URL %s", r.URL.RequestURI())
			}
			fmt.Fprintf(w, `{"candidates":[{"content":{"role":"model","parts":[{"text":"One moment."},%s,%s]},"finishReason":"STOP"}]}`, callWithoutID, callWithID)
			return
		}
		if r.URL.RequestURI() != "/v1beta/models/gemini-3.1-pro-preview:streamGenerateContent?alt=sse" || r.Header.Get("Accept") != "text/event-stream" {
			t.Errorf("wrong streaming request %s", r.URL.RequestURI())
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, ": keepalive\r\n\r\n")
		fmt.Fprint(w, "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"Checking.\",\"thought\":true},\r\ndata: {\"text\":\"One moment.\",\"reasoning_content\":\"hidden\"}]}}],\"usageMetadata\":{\"promptTokenCount\":24,\"cachedContentTokenCount\":9}}\r\n\r\n")
		fmt.Fprintf(w, "data: {\"candidates\":[{\"content\":{\"parts\":[%s]}}]}\n\n", callWithoutID)
		fmt.Fprintf(w, "data: {\"candidates\":[{\"content\":{\"parts\":[%s]},\"finishReason\":\"STOP\"}]}\n\n", callWithID)
		fmt.Fprint(w, "data: {\"usageMetadata\":{\"candidatesTokenCount\":5,\"thoughtsTokenCount\":2,\"totalTokenCount\":31}}\n\n")
	}, nil)
	q := model.ChatRequest{Messages: []model.Message{{Role: api.User, Parts: []model.Part{{Text: "Check"}}}}}
	complete, err := c.Complete(t.Context(), q)
	if err != nil || len(complete.Message.ToolCalls) != 2 || complete.FinishReason != "tool_calls" {
		t.Fatalf("complete=%+v err=%v", complete, err)
	}
	var text, thought, finish string
	var streamed []model.ToolCall
	var state *model.Continuation
	var tools []model.ToolDelta
	var receipts []*model.Usage
	err = c.Stream(t.Context(), q, func(d model.ChatDelta) error {
		text += d.Text
		thought += d.PublicSummary
		tools = append(tools, d.Tools...)
		if d.Usage != nil {
			receipts = append(receipts, d.Usage)
		}
		if d.FinishReason != "" {
			finish = d.FinishReason
			streamed = d.ToolCalls
			state = d.Continuation
		}
		return nil
	})
	if err != nil || text != "One moment." || thought != "" || finish != "tool_calls" || !reflect.DeepEqual(streamed, complete.Message.ToolCalls) || len(tools) != 2 || tools[0].Index != 0 || tools[1].Index != 1 {
		t.Fatalf("stream text=%q thought=%q finish=%q calls=%+v tools=%+v err=%v", text, thought, finish, streamed, tools, err)
	}
	if len(receipts) != 2 || receipts[0].OutputTokens != 0 || receipts[1].InputTokens != 24 || receipts[1].OutputTokens != 7 || receipts[1].CachedPromptTokens != 9 || receipts[1].TotalTokens != 31 {
		t.Fatalf("invalid receipts: %+v", receipts)
	}
	if !strings.HasPrefix(streamed[0].ID, syntheticCallPrefix) || streamed[1].ID != "provider-call" {
		t.Fatalf("wrong call IDs %+v", streamed)
	}
	if state == nil || complete.Message.Continuation == nil {
		t.Fatal("Gemini did not retain its signed tool batch")
	}
	complete.Message.Continuation = state
	q.Messages = append(q.Messages, complete.Message,
		model.Message{Role: api.Tool, ToolCallID: streamed[0].ID, Parts: []model.Part{{Text: `{"status":"OK"}`}}},
		model.Message{Role: api.Tool, ToolCallID: streamed[1].ID, Parts: []model.Part{{Text: "failed"}}},
	)
	next, err := c.Complete(t.Context(), q)
	if err != nil || len(next.Message.ToolCalls) != 2 || next.Message.ToolCalls[0].ID == streamed[0].ID {
		t.Fatalf("follow-up reused synthetic ID: %+v err=%v", next, err)
	}
}

func TestGeminiEmbeddingsSingleBatchAndDimensions(t *testing.T) {
	var count atomic.Int32
	c := fixtureClient(t, func(w http.ResponseWriter, r *http.Request) {
		vector := make([]float32, 1536)
		vector[0] = 1
		var reqs []embedRequest
		switch r.URL.RequestURI() {
		case "/prefix/v1beta/models/gemini-embedding-001:embedContent":
			var req embedRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
			}
			reqs = []embedRequest{req}
			if count.Add(1) > 2 {
				vector = vector[:2]
			}
			json.NewEncoder(w).Encode(map[string]any{"embedding": embedding{Values: vector}, "usageMetadata": map[string]int{"promptTokenCount": 5}})
		case "/prefix/v1beta/models/gemini-embedding-001:batchEmbedContents":
			var body struct{ Requests []embedRequest }
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			reqs = body.Requests
			second := make([]float32, 1536)
			second[0] = 2
			count.Add(1)
			json.NewEncoder(w).Encode(map[string]any{"embeddings": []embedding{{Values: vector}, {Values: second}}})
		default:
			t.Errorf("unexpected request %s", r.URL.RequestURI())
		}
		for i, req := range reqs {
			if req.Model != "models/gemini-embedding-001" || req.Dimensions != 1536 || len(req.Content.Parts) != 1 || req.Content.Parts[0].Text == nil || *req.Content.Parts[0].Text != []string{"one", "two"}[i] {
				t.Errorf("unexpected embedding request %+v", req)
			}
		}
	}, func(e *model.Endpoint) {
		e.Protocol, e.Model, e.EmbeddingDimensions = "gemini-embeddings", "models/gemini-embedding-001", 1536
		e.BaseURL += "/prefix"
	})
	vec, usage, err := c.Embed(t.Context(), []string{"one"})
	if err != nil || len(vec) != 1 || len(vec[0]) != 1536 || usage.InputTokens != 5 || usage.TotalTokens != 5 {
		t.Fatalf("single embedding length=%d usage=%+v err=%v", len(vec), usage, err)
	}
	vec, usage, err = c.Embed(t.Context(), []string{"one", "two"})
	if err != nil || len(vec) != 2 || len(vec[1]) != 1536 || vec[0][0] != 1 || vec[1][0] != 2 || usage != (model.Usage{}) {
		t.Fatalf("batch embedding length=%d usage=%+v err=%v", len(vec), usage, err)
	}
	if _, usage, err = c.Embed(t.Context(), []string{"one"}); err == nil || fault.Classify(err).Category() != fault.InternalInvariant || usage.InputTokens != 5 {
		t.Fatalf("mismatched dimensions usage=%+v err=%v", usage, err)
	}
}

func TestGeminiStreamFaultClassification(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		body     string
		category fault.Category
		retrySec int64
	}{
		{"http rate limit", http.StatusTooManyRequests, `{"error":{"message":"sensitive"}}`, fault.CapacityExhausted, 7},
		{"sse rate limit", http.StatusOK, "data: {\"error\":{\"status\":\"RESOURCE_EXHAUSTED\",\"message\":\"sensitive\",\"details\":[{\"@type\":\"type.googleapis.com/google.rpc.RetryInfo\",\"retryDelay\":\"4.1s\"}]}}\n\n", fault.CapacityExhausted, 5},
		{"sse unavailable", http.StatusOK, "data: {\"error\":{\"code\":503,\"message\":\"sensitive\"}}\n\n", fault.TransientUpstream, 0},
		{"truncated", http.StatusOK, "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Visible\"}]}}]}\n\n", fault.TransientUpstream, 0},
		{"malformed", http.StatusOK, "data: {sensitive}\n\n", fault.InternalInvariant, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := fixtureClient(t, func(w http.ResponseWriter, r *http.Request) {
				if tc.status == http.StatusTooManyRequests {
					w.Header().Set("Retry-After", "7")
				}
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}, nil)
			err := c.Stream(t.Context(), model.ChatRequest{Messages: []model.Message{{Role: api.User, Parts: []model.Part{{Text: "Test"}}}}}, func(model.ChatDelta) error { return nil })
			if err == nil || strings.Contains(err.Error(), "sensitive") {
				t.Fatalf("unsafe or missing fault %v", err)
			}
			f := fault.Classify(err)
			if f.Category() != tc.category || f.Envelope("").RetryAfterSeconds != tc.retrySec {
				t.Fatalf("unexpected fault %+v", f.Envelope(""))
			}
		})
	}
}

func TestGeminiSummaryBoundAndVertexPrefix(t *testing.T) {
	c := fixtureClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RequestURI() != "/v1/projects/project/locations/global/publishers/google/models/gemini-3.1-pro-preview:streamGenerateContent?alt=sse" {
			t.Errorf("wrong Vertex URL %s", r.URL.RequestURI())
		}
		var longSummary strings.Builder
		for i := 0; i < 3000; i++ {
			longSummary.WriteRune('一' + rune(i))
		}
		fmt.Fprintf(w, "data: {\"candidates\":[{\"content\":{\"parts\":[{\"thought\":true,\"text\":%q,\"thoughtSignature\":\"sensitive\"}]}}]}\n\n", longSummary.String())
		fmt.Fprint(w, "data: {\"candidates\":[{\"finishReason\":\"STOP\",\"content\":{\"parts\":[{\"text\":\"Visible\"}]}}],\"usageMetadata\":{\"cachedContentTokenCount\":0}}\n\n")
	}, func(e *model.Endpoint) {
		e.BaseURL += "/v1/projects/project/locations/global/publishers/google"
		e.ExposeReasoningSummary = true
	})
	stop := errors.New("stop after usage")
	var summary string
	var text string
	err := c.Stream(t.Context(), model.ChatRequest{Messages: []model.Message{{Role: api.User, Parts: []model.Part{{Text: "Test"}}}}}, func(d model.ChatDelta) error {
		summary += d.PublicSummary
		text += d.Text
		if d.Usage != nil && d.Usage.ReportedZeroCacheHits {
			return stop
		}
		return nil
	})
	if !errors.Is(err, stop) || text != "Visible" || !utf8.ValidString(summary) || len(summary) != 4095 || strings.Contains(summary, "sensitive") {
		t.Fatalf("unexpected stream summary byte count=%d text=%q err=%v", len(summary), text, err)
	}
}
