package openai_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/openai"
)

func endpoint(base string) providers.Endpoint {
	return providers.Endpoint{Protocol: "openai-chat", BaseURL: base + "/v1", Model: "default-model", Timeout: time.Second, MaxConcurrency: 1}
}

func textRequest() providers.ChatRequest {
	return providers.ChatRequest{Messages: []providers.Message{{Role: api.User, Parts: []providers.Part{{Text: "hello"}}}}}
}

func TestChatRequestAndTools(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q struct {
			Model    string
			Messages []struct {
				Role    string
				Content json.RawMessage
				ID      string `json:"tool_call_id"`
				Calls   []struct {
					ID string
				} `json:"tool_calls"`
			}
			Tools []struct {
				Type     string
				Function struct {
					Name       string
					Parameters map[string]any
				}
			}
			Choice struct {
				Type     string
				Function struct {
					Name string
				}
			} `json:"tool_choice"`
		}
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
			t.Error(err)
			return
		}
		if r.Method != "POST" || r.URL.Path != "/v1/chat/completions" || q.Model != "override" || len(q.Messages) != 4 || len(q.Tools) != 1 {
			t.Error("bad request shape")
			return
		}
		var parts []struct {
			Type, Text string
			Image      struct {
				URL string
			} `json:"image_url"`
		}
		if err := json.Unmarshal(q.Messages[1].Content, &parts); err != nil {
			t.Error(err)
			return
		}
		if q.Messages[0].Role != "system" || q.Messages[1].Role != "user" || len(parts) != 2 || parts[0].Text != "describe" || parts[1].Type != "image_url" || parts[1].Image.URL != "https://example.test/image" ||
			q.Messages[2].Role != "assistant" || len(q.Messages[2].Calls) != 1 || q.Messages[2].Calls[0].ID != "c1" || q.Messages[3].Role != "tool" || q.Messages[3].ID != "c1" || q.Choice.Type != "function" || q.Choice.Function.Name != "lookup" || q.Tools[0].Function.Parameters["type"] != "object" {
			t.Error("wire roles, parts, tool choice or schema")
		}
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}`)
	}))
	defer srv.Close()
	p, err := openai.New(endpoint(srv.URL), srv.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req := providers.ChatRequest{Model: "override", ToolChoice: &providers.ToolChoice{Mode: "function", Name: "lookup"},
		Tools: []providers.ToolDefinition{{Name: "lookup", Parameters: json.RawMessage(`{"type":"object"}`)}},
		Messages: []providers.Message{
			{Role: api.System, Parts: []providers.Part{{Text: "help"}}},
			{Role: api.User, Parts: []providers.Part{{Text: "describe"}, {ImageURL: "https://example.test/image"}}},
			{Role: api.Assistant, ToolCalls: []providers.ToolCall{{ID: "c1", Name: "lookup", Arguments: "{}"}}},
			{Role: api.Tool, ToolCallID: "c1", Parts: []providers.Part{{Text: "{}"}}},
		},
	}
	r, err := p.Complete(context.Background(), req)
	if err != nil || r.Usage.TotalTokens != 4 || len(r.Message.Parts) != 1 || r.Message.Parts[0].Text != "ok" {
		t.Fatal(r, err)
	}
}

func TestStreamingReassemblesOutOfOrderCallFragments(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for _, frame := range []string{
			`{"choices":[{"delta":{"content":"Routing "}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":1,"id":"b","function":{"name":"loo","arguments":"{\"id\":"}}]}}]}`,
			`{"choices":[{"delta":{"content":"now","tool_calls":[{"index":0,"id":"a","function":{"name":"clock","arguments":"{}"}},{"index":1,"function":{"name":"kup","arguments":"1}"}}]}}]}`,
			`{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}`,
			`{"choices":[],"usage":{"prompt_tokens":8,"completion_tokens":3,"total_tokens":11}}`,
			"[DONE]",
		} {
			fmt.Fprintf(w, "data: %s\n\n", frame)
		}
	}))
	defer srv.Close()
	p, err := openai.New(endpoint(srv.URL), srv.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var calls []providers.ToolCall
	var tokens int64
	var text strings.Builder
	err = p.Stream(context.Background(), textRequest(), func(d providers.ChatDelta) error {
		text.WriteString(d.Text)
		if d.ToolCalls != nil {
			calls = d.ToolCalls
		}
		if d.Usage != nil {
			tokens = d.Usage.TotalTokens
		}
		return nil
	})
	if err != nil || text.String() != "Routing now" || tokens != 11 || len(calls) != 2 {
		t.Fatal(err, text.String(), tokens, calls)
	}
	if calls[0].ID != "a" || calls[0].Name != "clock" || calls[1].ID != "b" || calls[1].Name != "lookup" || calls[1].Arguments != `{"id":1}` {
		t.Fatal(calls)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type trackedBody struct {
	io.Reader
	closed *atomic.Bool
}

func (b trackedBody) Close() error {
	b.closed.Store(true)
	return nil
}

func TestHTTPErrorClassificationAndResponseClose(t *testing.T) {
	for _, status := range []int{400, 401, 429, 502} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Retry-After", "2")
				w.WriteHeader(status)
				fmt.Fprint(w, `{"error":{"code":"upstream_error","message":"sensitive text"}}`)
			}))
			defer srv.Close()
			client := srv.Client()
			base := client.Transport
			var closed atomic.Bool
			client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				res, err := base.RoundTrip(r)
				if err == nil {
					res.Body = &bodyObserver{ReadCloser: res.Body, closed: &closed}
				}
				return res, err
			})
			p, err := openai.New(endpoint(srv.URL), client, nil)
			if err != nil {
				t.Fatal(err)
			}
			_, err = p.Complete(context.Background(), textRequest())
			var statusErr *providers.ProviderHTTPError
			if !errors.As(err, &statusErr) || statusErr.StatusCode != status || statusErr.Code != "upstream_error" || statusErr.Retryable() != (status == 408 || status >= 500) || statusErr.RetryAfter != 2*time.Second || strings.Contains(err.Error(), "sensitive") || !closed.Load() {
				t.Fatal(err, closed.Load())
			}
		})
	}
}

type bodyObserver struct {
	io.ReadCloser
	closed *atomic.Bool
}

func (b *bodyObserver) Close() error {
	b.closed.Store(true)
	return b.ReadCloser.Close()
}

func TestTimeoutAndStreamCancellation(t *testing.T) {
	const wait = time.Second * 3
	for _, timeout := range []bool{true, false} {
		t.Run(fmt.Sprintf("timeout=%t", timeout), func(t *testing.T) {
			exited := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n")
				w.(http.Flusher).Flush()
				<-r.Context().Done()
				close(exited)
			}))
			defer srv.Close()
			e := endpoint(srv.URL)
			if timeout {
				e.Timeout = 300 * time.Millisecond
			}
			p, err := openai.New(e, srv.Client(), nil)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			err = p.Stream(ctx, textRequest(), func(providers.ChatDelta) error {
				if !timeout {
					cancel()
				}
				return nil
			})
			want := error(context.Canceled)
			if timeout {
				want = context.DeadlineExceeded
			}
			if !errors.Is(err, want) {
				t.Fatalf("got %v, want %v", err, want)
			}
			select {
			case <-exited:
			case <-time.After(wait):
				t.Fatal("provider still streaming")
			}
		})
	}
}

func TestStreamConsumerErrorClosesBody(t *testing.T) {
	var closed atomic.Bool
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: trackedBody{strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"), &closed}}, nil
	})}
	p, err := openai.New(endpoint("http://localhost"), client, nil)
	if err != nil {
		t.Fatal(err)
	}
	stop := errors.New("consumer stopped")
	err = p.Stream(context.Background(), textRequest(), func(providers.ChatDelta) error {
		return stop
	})
	if !errors.Is(err, stop) || !closed.Load() {
		t.Fatal(err, closed.Load())
	}
}
