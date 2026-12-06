package openai_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/openai"
)

func toolFrame(index int, id, name, args string) string {
	return fmt.Sprintf(`{"choices":[{"delta":{"tool_calls":[{"index":%d,"id":%q,"function":{"name":%q,"arguments":%q}}]}}]}`, index, id, name, args)
}

func TestReadyToolsFinalFragmentIncludesOnlyNewCalls(t *testing.T) {
	for _, tc := range []struct {
		name   string
		frames []string
		want   []int
	}{
		{"single-frame", []string{`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a","function":{"name":"lookup","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`}, []int{0}},
		{"last-argument", []string{
			toolFrame(0, "a", "lookup", `{"x":`),
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]},"finish_reason":"tool_calls"}]}`,
		}, []int{0}},
		{"mixed", []string{
			toolFrame(0, "a", "lookup", "{}"),
			`{"choices":[{"delta":{"tool_calls":[{"index":1,"id":"b","function":{"name":"clock","arguments":"{}"}},{"index":0,"function":{"arguments":" "}}]},"finish_reason":"tool_calls"}]}`,
		}, []int{1}},
		{"ordered-repeated-index", []string{
			`{"choices":[{"delta":{"tool_calls":[{"index":1,"id":"b","function":{"name":"clock","arguments":"{}"}},{"index":0,"id":"a","function":{"name":"lookup","arguments":"{"}},{"index":0,"function":{"arguments":"}"}}]},"finish_reason":"tool_calls"}]}`,
		}, []int{0, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := bufferedChat(t, append(tc.frames, "[DONE]")...)
			terminal := false
			err := p.Stream(t.Context(), textRequest(), func(d providers.ChatDelta) error {
				if d.FinishReason != "tool_calls" {
					return nil
				}
				terminal = true
				if len(d.ReadyTools) != len(tc.want) {
					t.Fatalf("terminal hints: %+v", d.ReadyTools)
				}
				for i, index := range tc.want {
					if d.ReadyTools[i].Index != index || d.ReadyTools[i].ToolCall != d.ToolCalls[index] {
						t.Fatalf("unexpected terminal hint %+v for index %d", d.ReadyTools[i], index)
					}
				}
				return nil
			})
			if err != nil || !terminal {
				t.Fatalf("terminal=%v err=%v", terminal, err)
			}
		})
	}
}

func TestReadyToolsInvalidFinishFramesDoNotSignal(t *testing.T) {
	for _, tc := range []struct {
		name, finish, extra string
		rejected            bool
	}{
		{"duplicate-id", "tool_calls", `,{"index":1,"id":"a","function":{"name":"clock","arguments":"{}"}}`, true},
		{"index-gap", "tool_calls", `,{"index":2,"id":"b","function":{"name":"clock","arguments":"{}"}}`, true},
		{"invalid-sibling", "tool_calls", `,{"index":1,"id":"b","function":{"name":"clock","arguments":"{bad}"}}`, false},
		{"text-stop", "stop", "", true},
		{"truncated", "length", "", false},
		{"filtered", "content_filter", "", false},
		{"unsupported", "unknown", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame := fmt.Sprintf(`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a","function":{"name":"lookup","arguments":"{}"}}%s]},"finish_reason":%q}]}`, tc.extra, tc.finish)
			p := bufferedChat(t, frame, "[DONE]")
			err := p.Stream(t.Context(), textRequest(), func(d providers.ChatDelta) error {
				if len(d.ReadyTools) != 0 {
					t.Fatalf("unexpected terminal hints: %+v", d.ReadyTools)
				}
				return nil
			})
			if (err != nil) != tc.rejected {
				t.Fatalf("finish semantics changed: %v", err)
			}
		})
	}
}

func TestReadyToolsArriveWhileStreamIsOpenAndDoNotCommitOnDisconnect(t *testing.T) {
	received := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, "data: %s\n\n", toolFrame(0, "a", "lookup", "{}"))
		w.(http.Flusher).Flush()
		// Do not close the response until the client observes readiness.
		select {
		case <-received:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	p, err := openai.New(endpoint(srv.URL), srv.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var hints int
	err = p.Stream(t.Context(), textRequest(), func(d providers.ChatDelta) error {
		if len(d.ToolCalls) != 0 || d.FinishReason != "" {
			t.Fatal("disconnected stream committed a call")
		}
		if len(d.ReadyTools) != 0 {
			hints += len(d.ReadyTools)
			if hints == 1 {
				close(received)
			}
		}
		return nil
	})
	if hints != 1 || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("hints=%d err=%v", hints, err)
	}
}

func TestReadyToolsSignalOnceBeforeSiblingAndTrailingText(t *testing.T) {
	// A quote split across two fragments must not expose the braces in the string.
	const a = `  {"items":[{"query":"a\`
	const b = `"}b"}]}`
	p := bufferedChat(t,
		toolFrame(1, "b", "loo", a),
		toolFrame(1, "", "kup", b),
		toolFrame(1, "", "", " "),
		toolFrame(0, "", "", "{}"),
		toolFrame(0, "a", "clock", ""),
		`{"choices":[{"delta":{"content":"trailing"}}]}`,
		`{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}`,
		"[DONE]",
	)
	frames := 0
	err := p.Stream(t.Context(), textRequest(), func(d providers.ChatDelta) error {
		frames++
		if frames != 7 && len(d.ToolCalls) != 0 {
			t.Fatal("prefetch hint became a committed tool call")
		}
		switch frames {
		case 2, 5:
			if len(d.ReadyTools) != 1 {
				t.Fatalf("frame %d: missing or repeated hint", frames)
			}
			want := providers.ToolDelta{Index: 1, ToolCall: providers.ToolCall{ID: "b", Name: "lookup", Arguments: a + b}}
			if frames == 5 {
				want = providers.ToolDelta{Index: 0, ToolCall: providers.ToolCall{ID: "a", Name: "clock", Arguments: "{}"}}
			}
			if d.ReadyTools[0] != want {
				t.Fatalf("frame %d hint: %+v", frames, d.ReadyTools)
			}
			raw, _ := json.Marshal(d)
			if strings.Contains(string(raw), "ReadyTools") {
				t.Fatal("transient hint persisted")
			}
		default:
			if len(d.ReadyTools) > 0 {
				t.Fatalf("unexpected early hint on frame %d", frames)
			}
		}
		if frames == 7 && (len(d.ToolCalls) != 2 || d.ToolCalls[0].Name != "clock" || d.ToolCalls[1].Arguments != a+b+" ") {
			t.Fatal("formal ordered calls changed")
		}
		return nil
	})
	if err != nil || frames != 7 {
		t.Fatalf("%d frames, %v", frames, err)
	}
}

func TestReadyToolsRejectMalformedNonObjectAndTruncatedInput(t *testing.T) {
	for _, raw := range []string{`{"q":}`, `{"nested":{}`, `{"q":"}"}x`, `{}{}`, `[{}]`, `null`, `"hello"`, `{"q":"unterminated}`} {
		p := bufferedChat(t, toolFrame(0, "a", "lookup", raw), `{"choices":[{"delta":{},"finish_reason":"length"}]}`, "[DONE]")
		if err := p.Stream(t.Context(), textRequest(), func(d providers.ChatDelta) error {
			if len(d.ReadyTools) > 0 || len(d.ToolCalls) > 0 {
				t.Fatalf("nonobject or partial argument string signaled: %q", raw)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	p := bufferedChat(t, `{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a","function":{"name":"lookup","arguments":"{}"}},{"index":0,"function":{"arguments":"x"}}]}}]}`, `{"choices":[{"delta":{},"finish_reason":"length"}]}`, "[DONE]")
	if err := p.Stream(t.Context(), textRequest(), func(d providers.ChatDelta) error {
		if len(d.ReadyTools) > 0 {
			t.Fatal("issued a hint before processing the entire frame")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
