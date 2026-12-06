package openai_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/openai"
)

func TestOllamaKeylessAndToolResults(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "" {
			t.Error("unexpected Ollama path or authorization header")
		}
		var body struct {
			Stream    bool `json:"stream"`
			MaxTokens int  `json:"max_tokens"`
			Messages  []struct {
				CallID    string                `json:"tool_call_id"`
				ToolCalls []struct{ ID string } `json:"tool_calls"`
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.MaxTokens != 16 {
			t.Errorf("bad Ollama request: %+v, %v", body, err)
		}
		if !body.Stream {
			if len(body.Messages) != 3 || len(body.Messages[1].ToolCalls) != 1 || body.Messages[1].ToolCalls[0].ID != "call_compat_1_0" || body.Messages[2].CallID != "call_compat_1_0" {
				t.Errorf("tool result lost inferred call ID: %+v", body.Messages)
			}
			fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"Done"},"finish_reason":"stop"}]}`)
			return
		}
		frames := []string{
			`{"choices":[{"delta":{"tool_calls":[{"function":{"name":"lookup","arguments":"{\"item\":"}}]}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"1}"}}]}}]}`,
			"[DONE]",
		}
		for _, frame := range frames {
			fmt.Fprintf(w, "data: %s\n\n", frame)
		}
	}))
	defer srv.Close()
	e := endpoint(srv.URL)
	e.Protocol, e.BaseURL = "ollama", srv.URL
	p, err := openai.New(e, srv.Client(), func(string) string {
		t.Error("keyless endpoint queried the credential lookup")
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	q := textRequest()
	q.MaxCompletionTokens = 16
	var calls []providers.ToolCall
	err = p.Stream(t.Context(), q, func(d providers.ChatDelta) error {
		if d.FinishReason == "tool_calls" {
			calls = d.ToolCalls
		}
		return nil
	})
	want := providers.ToolCall{ID: "call_compat_1_0", Name: "lookup", Arguments: `{"item":1}`}
	if err != nil || len(calls) != 1 || calls[0] != want {
		t.Fatalf("calls=%+v err=%v", calls, err)
	}
	q.Messages = append(q.Messages, providers.Message{Role: api.Assistant, ToolCalls: calls}, providers.Message{Role: api.Tool, ToolCallID: calls[0].ID, Parts: []providers.Part{{Text: `{"ok":true}`}}})
	if _, err := p.Complete(t.Context(), q); err != nil {
		t.Fatal(err)
	}
}

func TestCompatibleStreamUsageAndMissingFinish(t *testing.T) {
	p := bufferedChat(t,
		toolFrame(0, "a", "clock", "{}"),
		toolFrame(1, "b", "lookup", `{"item":`),
		`{"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"1}"}}]}}]}`,
		`{"choices":[{"delta":{},"finish_reason":null}],"usage":{"prompt_tokens":8,"completion_tokens":3,"total_tokens":11,"prompt_cache_hit_tokens":5}}`,
		"[DONE]",
	)
	var usage providers.Usage
	var calls []providers.ToolCall
	err := p.Stream(t.Context(), textRequest(), func(d providers.ChatDelta) error {
		if d.Usage != nil {
			usage = *d.Usage
		}
		if d.FinishReason == "tool_calls" {
			calls = d.ToolCalls
		}
		return nil
	})
	if err != nil || len(calls) != 2 || calls[0].ID != "a" || calls[1].ID != "b" || calls[1].Arguments != `{"item":1}` || usage.InputTokens != 8 || usage.OutputTokens != 3 || usage.TotalTokens != 11 || usage.CachedPromptTokens != 5 {
		t.Fatalf("calls=%+v usage=%+v err=%v", calls, usage, err)
	}
}

func TestCompatibleUsageAfterFinishedChoice(t *testing.T) {
	for _, finish := range []string{"stop", ""} {
		p := bufferedChat(t,
			fmt.Sprintf(`{"choices":[{"delta":{"content":"answer"},"finish_reason":%q}]}`, finish),
			`{"choices":[{"delta":{},"finish_reason":null}],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}}`,
			"[DONE]",
		)
		var terminal, receipts int
		err := p.Stream(t.Context(), textRequest(), func(d providers.ChatDelta) error {
			if d.FinishReason == "stop" {
				terminal++
			}
			if d.Usage != nil {
				receipts++
			}
			return nil
		})
		if err != nil || receipts != 1 || terminal != 1 {
			t.Fatalf("finish=%q terminal=%d receipts=%d err=%v", finish, terminal, receipts, err)
		}
	}
}

func TestCompatibleStreamRejectsIncompleteAndAmbiguousCalls(t *testing.T) {
	for name, frames := range map[string][]string{
		"incomplete": {toolFrame(0, "a", "clock", "{"), `{"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}`},
		"ambiguous": {
			toolFrame(0, "a", "clock", "{"), toolFrame(1, "b", "lookup", "{"),
			`{"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"}"}}]}}]}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := bufferedChat(t, append(frames, "[DONE]")...)
			if err := p.Stream(t.Context(), textRequest(), func(d providers.ChatDelta) error {
				if len(d.ToolCalls) > 0 || d.FinishReason != "" {
					t.Fatal("malformed stream committed a tool call")
				}
				return nil
			}); err == nil {
				t.Fatal("malformed stream succeeded")
			}
		})
	}
}

func TestCompatiblePublicSummaryOptInAndBound(t *testing.T) {
	const details = `{"choices":[{"delta":{"reasoning":"private","reasoning_content":"private","reasoning_details":[{"type":"reasoning.text","text":"private"},{"type":"reasoning.encrypted","data":"private"},{"type":"reasoning.summary","summary":"Public. "}]}}]}`
	var long strings.Builder
	for i := 0; i < 4000; i++ {
		long.WriteRune(rune(0x4300 + i))
	}
	encoded, err := json.Marshal(long.String())
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, "data: %s\n\n", details)
		fmt.Fprintf(w, `data: {"choices":[{"delta":{"reasoning_summary":%s}}]}`+"\n\n", encoded)
		fmt.Fprint(w, `data: {"choices":[{"delta":{"reasoning_summary":"overflow","content":"answer"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	}))
	defer srv.Close()
	for _, expose := range []bool{false, true} {
		e := endpoint(srv.URL)
		e.ExposeReasoningSummary = expose
		p, err := openai.New(e, srv.Client(), nil)
		if err != nil {
			t.Fatal(err)
		}
		var summary, text strings.Builder
		err = p.Stream(t.Context(), textRequest(), func(d providers.ChatDelta) error {
			summary.WriteString(d.PublicSummary)
			text.WriteString(d.Text)
			return nil
		})
		public := summary.String()
		if err != nil || text.String() != "answer" || len(public) > 8192 || len(public) < 8190 || !utf8.ValidString(public) || strings.Contains(public, "private") || strings.Contains(public, "overflow") || strings.HasPrefix(public, "Public. ") != expose {
			t.Fatalf("expose=%v summary bytes=%d answer=%q err=%v", expose, len(public), text.String(), err)
		}
	}
}

func TestCompatibleRetryHeaders(t *testing.T) {
	for _, tc := range []struct {
		name, retryAfter, requestReset, tokenReset, remaining string
		status, seconds                                       int
	}{
		{"standard", "2", "4s", "6s", "", http.StatusTooManyRequests, 2},
		{"reset-fallback", "invalid", "3500ms", "6s", "2", http.StatusTooManyRequests, 4},
		{"transient", "", "900ms", "6s", "", http.StatusServiceUnavailable, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Retry-After", tc.retryAfter)
				w.Header().Set("X-RateLimit-Reset-Requests", tc.requestReset)
				w.Header().Set("X-RateLimit-Reset-Tokens", tc.tokenReset)
				w.Header().Set("X-RateLimit-Remaining-Tokens", tc.remaining)
				w.WriteHeader(tc.status)
				fmt.Fprint(w, `{"error":{"code":"upstream_error","message":"private"}}`)
			}))
			defer srv.Close()
			p, err := openai.New(endpoint(srv.URL), srv.Client(), nil)
			if err != nil {
				t.Fatal(err)
			}
			_, err = p.Complete(t.Context(), textRequest())
			var httpError *openai.HTTPError
			f := fault.Classify(err)
			if !errors.As(err, &httpError) || f.Envelope("").RetryAfterSeconds != int64(tc.seconds) || fault.CanRetry(err) != (tc.status == http.StatusServiceUnavailable) || strings.Contains(err.Error(), "private") {
				t.Fatalf("fault=%+v error=%v", f.Envelope(""), err)
			}
		})
	}
}

func TestOpenAIEmbeddingDimensionsAndOrderedVectors(t *testing.T) {
	for _, responseDimensions := range []int{1536, 3072} {
		t.Run(fmt.Sprint(responseDimensions), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body struct {
					Dimensions int      `json:"dimensions"`
					Input      []string `json:"input"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Dimensions != 1536 || len(body.Input) != 2 || r.URL.Path != "/v1/embeddings" || r.Header.Get("Authorization") != "" {
					t.Errorf("bad embeddings request: %+v, %v", body, err)
				}
				embeddings := make([]map[string]any, 2)
				for i := range embeddings {
					vector := make([]float32, responseDimensions)
					vector[0] = float32(1 - i)
					embeddings[i] = map[string]any{"index": 1 - i, "embedding": vector}
				}
				if err := json.NewEncoder(w).Encode(map[string]any{"data": embeddings, "usage": map[string]int{"prompt_tokens": 6, "total_tokens": 6}}); err != nil {
					t.Error(err)
				}
			}))
			defer srv.Close()
			e := endpoint(srv.URL)
			e.Protocol, e.EmbeddingDimensions, e.Timeout = "openai-embeddings", 1536, 5*time.Second
			p, err := openai.New(e, srv.Client(), nil)
			if err != nil {
				t.Fatal(err)
			}
			vectors, usage, err := p.Embed(t.Context(), []string{"first", "second"})
			if responseDimensions != 1536 {
				if err == nil {
					t.Fatal("accepted vectors that cannot fit the configured index")
				}
				return
			}
			if err != nil || usage.TotalTokens != 6 || len(vectors) != 2 || len(vectors[0]) != 1536 || vectors[0][0] != 0 || vectors[1][0] != 1 {
				t.Fatalf("vectors count=%d usage=%+v err=%v", len(vectors), usage, err)
			}
		})
	}
}
