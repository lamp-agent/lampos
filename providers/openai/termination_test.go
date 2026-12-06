package openai_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/openai"
)

func bufferedChat(t *testing.T, frames ...string) *openai.Client {
	t.Helper()
	var wire strings.Builder
	for _, frame := range frames {
		wire.WriteString("data: " + frame + "\n\n")
	}
	return wireChat(t, wire.String())
}

func wireChat(t *testing.T, wire string) *openai.Client {
	t.Helper()
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(wire))}, nil
	})}
	p, err := openai.New(endpoint("http://fixture.invalid"), client, nil)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestStreamLineEndingsAndBOM(t *testing.T) {
	for name, newline := range map[string]string{"LF": "\n", "CRLF": "\r\n", "CR": "\r"} {
		t.Run(name, func(t *testing.T) {
			wire := "\uFEFF" + strings.Join([]string{
				`data: {"choices":[{"delta":{"content":"answer"},`,
				`data: "finish_reason":"stop"}]}`, "",
				`data: {"choices":[],"usage":{"total_tokens":8}}`, "",
				"data: [DONE]", "", "",
			}, newline)
			var deltas []providers.ChatDelta
			err := wireChat(t, wire).Stream(context.Background(), textRequest(), func(d providers.ChatDelta) error {
				deltas = append(deltas, d)
				return nil
			})
			if err != nil || len(deltas) != 2 || deltas[0].Text != "answer" || deltas[0].FinishReason != "stop" ||
				deltas[1].Usage == nil || deltas[1].Usage.TotalTokens != 8 {
				t.Fatalf("deltas %+v, err %v", deltas, err)
			}
			truncated := wireChat(t, strings.TrimSuffix(wire, newline))
			if err := truncated.Stream(context.Background(), textRequest(), func(providers.ChatDelta) error { return nil }); !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("unterminated [DONE]: %v", err)
			}
		})
	}
}

func TestStreamRejectsUnrepresentableFinish(t *testing.T) {
	for name, frame := range map[string]string{
		"unknown":      `{"choices":[{"delta":{"content":"partial"},"finish_reason":"invalid"}]}`,
		"legacy":       `{"choices":[{"delta":{"function_call":{"name":"legacy"}},"finish_reason":"function_call"}]}`,
		"partial tool": `{"choices":[{"delta":{"content":"working","tool_calls":[{"index":0,"id":"x"}]},"finish_reason":"stop"}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			p := bufferedChat(t, frame, "[DONE]")
			if err := p.Stream(context.Background(), textRequest(), func(providers.ChatDelta) error { return nil }); err == nil {
				t.Fatal("invalid finish reported a complete model response")
			}
		})
	}
}

func TestDoneWithoutFinishedTextChoice(t *testing.T) {
	p := bufferedChat(t, `{"choices":[{"index":0,"delta":{"content":"partial"}}]}`, "[DONE]")
	var text strings.Builder
	err := p.Stream(context.Background(), textRequest(), func(d providers.ChatDelta) error {
		text.WriteString(d.Text)
		return nil
	})
	if text.String() != "partial" || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("text %q, err %v", text.String(), err)
	}
}

func TestCancellationStopsAlreadyBufferedEvents(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p := bufferedChat(t,
		`{"choices":[{"delta":{"content":"first"}}]}`,
		`{"choices":[{"delta":{"content":"second"},"finish_reason":"stop"}]}`,
		`{"choices":[],"usage":{"total_tokens":7}}`,
		"[DONE]",
	)
	var delivered int
	err := p.Stream(ctx, textRequest(), func(providers.ChatDelta) error {
		delivered++
		cancel()
		return nil
	})
	if delivered != 1 || !errors.Is(err, context.Canceled) {
		t.Fatalf("delivered %d frames, err %v", delivered, err)
	}
}
