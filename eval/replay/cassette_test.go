package replay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/providers"
)

func TestHTTPRecordingReplaysEveryDeltaWithoutLiveAccess(t *testing.T) {
	const key = "private-credential-for-http-fixture"
	const prompt = "sensitive request fixture"
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer "+key {
			t.Error("wrong provider destination or credentials")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, row := range []string{
			`{"choices":[{"index":0,"delta":{"content":"answer "}}]}`,
			`{"choices":[{"index":0,"delta":{"content":"ready"},"finish_reason":"stop"}]}`,
			`{"choices":[],"usage":{"prompt_tokens":8,"completion_tokens":3,"total_tokens":11,"prompt_tokens_details":{"cached_tokens":4}}}`,
			"[DONE]",
		} {
			fmt.Fprintf(w, "data: %s\n\n", row)
		}
	}))
	defer srv.Close()
	live, err := providers.NewOpenAIHTTP(providers.Endpoint{Protocol: "openai-chat", BaseURL: srv.URL + "/v1", Model: "test", APIKeyEnv: "K", Timeout: time.Second, MaxConcurrency: 1}, srv.Client(), func(string) string { return key })
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	q := providers.ChatRequest{Messages: []providers.Message{{Role: api.User, Parts: []providers.Part{{Text: prompt}}}}}
	run := func(mode, runID string) []providers.ChatDelta {
		c, err := Open(mode, dir)
		if err != nil {
			t.Fatal(err)
		}
		ctx := WithTrial(WithCassette(t.Context(), c), eval.EpisodeRequest{RunID: runID, CaseID: "q", Trial: 1})
		var got []providers.ChatDelta
		err = Wrap(c, providers.DotChat, "test", live).Stream(ctx, q, func(e providers.ChatDelta) error { got = append(got, e); return nil })
		if err != nil {
			t.Fatal(err)
		}
		if err = c.Finish(); err != nil {
			t.Fatal(err)
		}
		return got
	}
	want := run("record", "one")
	srv.Close()
	data, err := os.ReadFile(filepath.Join(dir, "cassette.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, private := range []string{prompt, key, srv.URL} {
		if strings.Contains(string(data), private) {
			t.Fatal("cassette persisted request details")
		}
	}
	got := run("replay", "two")
	if len(got) < 3 || !reflect.DeepEqual(got, want) || requests.Load() != 1 {
		t.Fatalf("record/replay events differ, upstream calls=%d", requests.Load())
	}
	if _, err := Open("record", dir); err == nil {
		t.Fatal("existing cassette was writable")
	}
}

type model struct{ output []providers.ChatDelta }

func (m model) Stream(ctx context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	for _, e := range m.output {
		if err := emit(e); err != nil {
			return err
		}
	}
	return ctx.Err()
}
func (m model) Complete(context.Context, providers.ChatRequest) (providers.ChatResult, error) {
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: "ok"}}}, FinishReason: "stop"}, nil
}

func TestStableArtifactRebindingAndHashOrdering(t *testing.T) {
	a, b := "abee1234-ab12-8000-aabc-abcd12345678", "eeee1234-ab12-8000-aabc-abcd12345679"
	q := func(id string, schema json.RawMessage) providers.ChatRequest {
		return providers.ChatRequest{
			Messages: []providers.Message{{Role: api.Tool, Parts: []providers.Part{{Text: "artifact://" + id}}}},
			Tools:    []providers.ToolDefinition{{Name: "read_artifact", Parameters: schema}},
		}
	}
	recordRequest := q(a, json.RawMessage(`{"type":"object","properties":{}}`))
	replayRequest := q(b, json.RawMessage(`{ "properties":{}, "type":"object" }`))
	data := "read artifact://" + a
	first := providers.ChatDelta{Text: data[:26]}
	second := providers.ChatDelta{Text: data[26:], FinishReason: "stop"}
	dir := t.TempDir()
	record, _ := Open("record", dir)
	p := Wrap(record, providers.Worker, "model", model{[]providers.ChatDelta{first, second}})
	if err := p.Stream(t.Context(), recordRequest, func(providers.ChatDelta) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Complete(t.Context(), recordRequest); err != nil {
		t.Fatal(err)
	}
	if err := record.Finish(); err != nil {
		t.Fatal(err)
	}
	r, _ := Open("replay", dir)
	p = Wrap(r, providers.Worker, "model", nil)
	var joined strings.Builder
	if err := p.Stream(t.Context(), replayRequest, func(e providers.ChatDelta) error { joined.WriteString(e.Text); return nil }); err != nil {
		t.Fatal(err)
	}
	if joined.String() != "read artifact://"+b {
		t.Fatal("replay exposed previous trial handle", joined.String())
	}
	if _, err := p.Complete(t.Context(), replayRequest); err != nil {
		t.Fatal(err)
	}
	if err := r.Finish(); err != nil {
		t.Fatal(err)
	}
	r, _ = Open("replay", dir)
	if _, err := Wrap(r, providers.Worker, "model", nil).Complete(t.Context(), replayRequest); err == nil {
		t.Fatal("out-of-order request accepted")
	}
	r, _ = Open("replay", dir)
	if err := r.Finish(); err == nil {
		t.Fatal("unused calls unnoticed")
	}
	r, _ = Open("replay", dir)
	replayRequest.Messages[0].CacheBreakpoint = true
	if err := Wrap(r, providers.Worker, "model", nil).Stream(t.Context(), replayRequest, func(providers.ChatDelta) error { return nil }); err == nil {
		t.Fatal("changed cache breakpoint accepted")
	}
}

func TestIFCReplayNormalizesOnlyBoundExternalDelimiters(t *testing.T) {
	ctx := WithCassette(t.Context(), &Cassette{})
	a, b := strings.Repeat("a", 32), strings.Repeat("b", 32)
	key := func(binding, nonce, source, body string, trust api.TrustLevel) string {
		text := fmt.Sprintf("<lamp_untrusted_data_%s source=\"%s\">\n%s\n</lamp_untrusted_data_%s>", nonce, source, body, nonce)
		req := providers.ChatRequest{Messages: []providers.Message{{
			Role: api.Tool, UntrustedSource: source, TrustLevel: trust, Parts: []providers.Part{{Text: text}},
		}}}
		hash, _, err := requestKey(BindIFCBoundary(ctx, binding), req)
		if err != nil || req.Messages[0].Parts[0].Text != text {
			t.Fatalf("request modified or rejected: %v", err)
		}
		return hash
	}
	old := key(a, a, "read_artifact", "manifest", api.UntrustedExternal)
	if old != key(b, b, "read_artifact", "manifest", api.UntrustedExternal) {
		t.Fatal("new run nonce changed the replay digest")
	}
	for _, other := range []string{
		key(a, b, "read_artifact", "manifest", api.UntrustedExternal),
		key(b, b, "read_artifact", "changed", api.UntrustedExternal),
		key(b, b, "web_fetch", "manifest", api.UntrustedExternal),
		key(b, b, "read_artifact", "manifest", api.TrustedOwner),
	} {
		if old == other {
			t.Fatal("unbound, modified or differently authorized message reused a replay digest")
		}
	}
}

func TestResourceBindingRequiresAnAuthorizedFixtureHandle(t *testing.T) {
	a, b := "00000001-aaaa-4111-8123-abcdefabcdef", "00000001-bbbb-4111-8123-abcdefabcdef"
	q := func(id string) providers.ChatRequest {
		return providers.ChatRequest{Messages: []providers.Message{{Role: api.User, Parts: []providers.Part{{Text: "Use artifact://" + id}}}}}
	}
	ctx := WithCassette(t.Context(), &Cassette{})
	key := func(ctx context.Context, id string) string {
		v, _, err := requestKey(ctx, q(id))
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	if key(ctx, a) == key(ctx, b) {
		t.Fatal("unbound user identifiers lost identity")
	}
	old := BindResource(ctx, a, "session:authorized")
	current := BindResource(ctx, b, "session:authorized")
	if key(old, a) != key(current, b) || key(old, a) == key(BindResource(ctx, b, "session:other"), b) {
		t.Fatal("resource roles or bindings collapsed")
	}
}

func TestRefusesSecretsAcrossStreamChunksAndToolArguments(t *testing.T) {
	t.Setenv("LAMP_TEST_API_KEY", "an-opaque-cassette-canary")
	for name, seq := range map[string][]providers.ChatDelta{
		"text":    {{Text: "first@email"}, {Text: ".example"}},
		"summary": {{PublicSummary: "an-opaque-"}, {PublicSummary: "cassette-canary"}},
		"tool":    {{Tools: []providers.ToolDelta{{Index: 0, ToolCall: providers.ToolCall{Arguments: `{"pass`}}}}, {Tools: []providers.ToolDelta{{Index: 0, ToolCall: providers.ToolCall{Arguments: `word":"not-for-disk"}`}}}}},
		"signed":  {{Text: "https://example.org/private?sign"}, {Text: "ature=private"}},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			c, _ := Open("record", dir)
			err := Wrap(c, providers.Judge, "test", model{seq}).Stream(t.Context(), providers.ChatRequest{}, func(providers.ChatDelta) error { return nil })
			if !errors.Is(err, unsafeContent) || c.Finish() == nil {
				t.Fatalf("sensitive recording survived: %v", err)
			}
			files, _ := os.ReadDir(dir)
			if len(files) != 0 {
				t.Fatal("partial recording published")
			}
		})
	}
}
