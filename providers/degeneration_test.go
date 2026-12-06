package providers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/boundary"
)

func TestDegenerateProviderStreamCancelsAndPreservesReceipt(t *testing.T) {
	disconnected := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"accepted\"}}]}\n\n")
		fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":%q}}],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":4}}\n\n", strings.Repeat("x", 3000))
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(disconnected)
	}))
	defer srv.Close()
	c := config()
	for role := range c.Routes {
		if role != DotChat {
			c.Routes[role] = []string{"b"}
		}
	}
	c.Endpoints["a"] = Endpoint{Protocol: "openai-chat", BaseURL: srv.URL + "/v1", Model: "fixture", Timeout: time.Second, MaxConcurrency: 1}
	first, err := NewOpenAIHTTP(c.Endpoints["a"], srv.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	reg, err := NewRegistry(c)
	if err != nil {
		t.Fatal(err)
	}
	var backups atomic.Int32
	second := scriptedStream{stream: func(context.Context, func(ChatDelta) error) error { backups.Add(1); return nil }}
	routed, err := reg.ChatFor(DotChat, map[string]ChatProvider{"a": first, "b": second})
	if err != nil {
		t.Fatal(err)
	}
	var text strings.Builder
	var receipts int
	err = routed.Stream(t.Context(), ChatRequest{Messages: []Message{{Role: api.User, Parts: []Part{{Text: "question"}}}}}, func(d ChatDelta) error {
		text.WriteString(d.Text)
		if d.Usage != nil {
			if d.Usage.InputTokens != 7 || d.Usage.OutputTokens != 4 {
				t.Fatal("altered receipt")
			}
			receipts++
		}
		return nil
	})
	if !errors.Is(err, boundary.ErrDegenerateOutput) || text.String() != "accepted" || receipts != 1 || backups.Load() != 0 {
		t.Fatalf("err=%v accepted=%d receipts=%d backups=%d", err, text.Len(), receipts, backups.Load())
	}
	select {
	case <-disconnected:
	case <-time.After(time.Second):
		t.Fatal("upstream continued generating")
	}
}

func TestDegenerationCancelsPluginIgnoringCallbackErrors(t *testing.T) {
	endpoint := Endpoint{Timeout: time.Second}
	count := 0
	err := endpoint.FirstTokenStream(t.Context(), func(ChatDelta) error { count++; return nil }, func(ctx context.Context, emit func(ChatDelta) error) error {
		_ = emit(ChatDelta{Tools: []ToolDelta{{Index: 1, ToolCall: ToolCall{Arguments: strings.Repeat(" ", 1100)}}}})
		if ctx.Err() == nil {
			t.Fatal("uncancelled plugin")
		}
		_ = emit(ChatDelta{Text: "late"})
		return nil
	})
	if !errors.Is(err, boundary.ErrDegenerateOutput) || count != 0 {
		t.Fatal(count, err)
	}
}
