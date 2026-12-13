package providers

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

func TestNativeContinuationFailsOverWithPublicHistoryOnly(t *testing.T) {
	var primary, backup atomic.Int32
	original := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if primary.Add(1) == 1 {
			fmt.Fprint(w, `{"status":"completed","output":[{"type":"reasoning","id":"rs_1","encrypted_content":"private-reasoning","summary":[]},{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{}","status":"completed"}]}`)
			return
		}
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), "private-reasoning") {
			t.Error("native continuation missing")
		}
		http.Error(w, "unavailable", 503)
	}))
	defer original.Close()
	alternate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backup.Add(1)
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), "private-reasoning") || strings.Contains(string(body), "rs_1") || !strings.Contains(string(body), "committed-result") || !strings.Contains(string(body), "call_1") {
			t.Error("incompatible continuation sent or receipt missing")
		}
		fmt.Fprint(w, `{"type":"message","role":"assistant","stop_reason":"end_turn","content":[{"type":"text","text":"done"}]}`)
	}))
	defer alternate.Close()
	cfg := config()
	cfg.Endpoints["a"] = Endpoint{Protocol: "openai-responses", BaseURL: original.URL, Model: "fixture", Timeout: time.Second, MaxConcurrency: 2}
	cfg.Endpoints["other"] = Endpoint{Protocol: "anthropic", BaseURL: alternate.URL, Model: "fixture", Timeout: time.Second, MaxConcurrency: 2}
	cfg.Routes[DotChat] = []string{"a", "other"}
	cfg.Routes[DotRealtime] = []string{"b"}
	cfg.Routes[MemoryEmbedding] = []string{"b"}
	runtime := plugin.NewRegistry()
	registered, err := RegisterModels(runtime, cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = runtime.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer runtime.Close(context.Background())
	var seen []int
	provider, err := registered.Registry.ObserveChatSelection(DotChat, registered.Chat, func(s ChatSelection) {
		seen = append(seen, s.ReplayedBatches)
	})
	if err != nil {
		t.Fatal(err)
	}
	q := ChatRequest{Messages: []Message{{Role: api.User, Parts: []Part{{Text: "ask"}}}}}
	first, err := provider.Complete(t.Context(), q)
	if err != nil || first.Message.Continuation == nil {
		t.Fatalf("missing native continuation: %v", err)
	}
	q.Messages = append(q.Messages, first.Message, Message{Role: api.Tool, ToolCallID: "call_1", Parts: []Part{{Text: "committed-result"}}})
	pluginClient := guardedChat{endpoint: Endpoint{Protocol: "plugin-chat"}}
	tracked := model.TrackReplay(q, true)
	model.RecordReplay(tracked)
	stripped, err := pluginClient.prepareChat(tracked)
	if err != nil || stripped.Messages[1].Continuation != nil || q.Messages[1].Continuation == nil {
		t.Fatal("plugin input not isolated")
	}
	model.RecordReplay(stripped)
	if model.ReplayedBatches(stripped) != 0 || model.ReplayedBatches(tracked) != 1 {
		t.Fatal("plugin shared the native replay counter")
	}
	final, err := provider.Complete(t.Context(), q)
	if err != nil || len(final.Message.Parts) != 1 || final.Message.Parts[0].Text != "done" || primary.Load() != 2 || backup.Load() != 1 {
		t.Fatalf("failover result error %v, primary=%d backup=%d", err, primary.Load(), backup.Load())
	}
	if !slices.Equal(seen, []int{0, 0}) {
		t.Fatalf("failed attempt attributed to alternate endpoint: %v", seen)
	}
}

type canceledReplayClient struct {
	Loopback
	cancel context.CancelFunc
}

func (c canceledReplayClient) Complete(_ context.Context, q ChatRequest) (ChatResult, error) {
	model.RecordReplay(q)
	c.cancel()
	return ChatResult{FinishReason: "stop"}, nil
}

func (c canceledReplayClient) Stream(_ context.Context, q ChatRequest, emit func(ChatDelta) error) error {
	model.RecordReplay(q)
	err := emit(ChatDelta{FinishReason: "stop"})
	c.cancel()
	return err
}

func TestCanceledDispatchCannotPublishReplays(t *testing.T) {
	reg, err := NewRegistry(config())
	if err != nil {
		t.Fatal(err)
	}
	for _, stream := range []bool{true, false} {
		ctx, cancel := context.WithCancel(t.Context())
		chat, err := reg.ObserveChatSelection(DotChat, map[string]ChatProvider{"a": canceledReplayClient{cancel: cancel}}, func(ChatSelection) {
			t.Error("canceled attempt published a successful selection")
		})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		if stream {
			err = chat.Stream(ctx, ChatRequest{}, func(ChatDelta) error { return nil })
		} else {
			_, err = chat.Complete(ctx, ChatRequest{})
		}
		cancel()
		if err != context.Canceled {
			t.Fatalf("cancellation lost: %v", err)
		}
	}
}

func TestReplayedBatchesObservedOnlyAfterSuccessfulDispatch(t *testing.T) {
	var n atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request := n.Add(1)
		raw, _ := io.ReadAll(r.Body)
		if got, want := strings.Count(string(raw), `"encrypted_content"`), min(int(request)-1, 2); got != want {
			t.Errorf("request %d sent %d private items, want %d", request, got, want)
		}
		if request <= 2 {
			fmt.Fprintf(w, `{"status":"completed","output":[{"type":"reasoning","encrypted_content":"state-%[1]d"},{"type":"function_call","call_id":"call-%[1]d","name":"lookup","arguments":"{}"}]}`, request)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: "+`{"type":"response.output_text.delta","delta":"answer"}`+"\n\n")
		if request != 3 { // The first stream breaks after visible output.
			fmt.Fprint(w, "data: "+`{"type":"response.completed","response":{"status":"completed","output":[]}}`+"\n\n")
		}
	}))
	defer server.Close()
	cfg := config()
	cfg.Endpoints["a"] = Endpoint{Protocol: "openai-responses", BaseURL: server.URL, Model: "fixture", Timeout: 2 * time.Second, MaxConcurrency: 1}
	cfg.Routes[DotChat], cfg.Routes[DotRealtime], cfg.Routes[MemoryEmbedding] = []string{"a"}, []string{"b"}, []string{"b"}
	runtime := plugin.NewRegistry()
	registered, err := RegisterModels(runtime, cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = runtime.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer runtime.Close(context.Background())
	var seen []int
	provider, err := registered.Registry.ObserveChatSelection(DotChat, registered.Chat, func(s ChatSelection) {
		seen = append(seen, s.ReplayedBatches)
	})
	if err != nil {
		t.Fatal(err)
	}
	q := ChatRequest{Messages: []Message{{Role: api.User, Parts: []Part{{Text: "ask"}}}}}
	for range 2 {
		reply, err := provider.Complete(t.Context(), q)
		if err != nil || reply.Message.Continuation == nil || len(reply.Message.ToolCalls) != 1 {
			t.Fatalf("invalid tool proposal: %v", err)
		}
		q.Messages = append(q.Messages, reply.Message, Message{Role: api.Tool, ToolCallID: reply.Message.ToolCalls[0].ID, Parts: []Part{{Text: "result"}}})
	}
	consume := func(ChatDelta) error { return nil }
	if err := provider.Stream(t.Context(), q, consume); err == nil {
		t.Fatal("truncated stream accepted")
	}
	if err := provider.Stream(t.Context(), q, func(ChatDelta) error { return context.Canceled }); err == nil {
		t.Fatal("consumer cancellation ignored")
	}
	if err := provider.Stream(t.Context(), q, consume); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(seen, []int{0, 1, 2}) || n.Load() != 5 {
		t.Fatalf("observed %v over %d attempts", seen, n.Load())
	}
}
