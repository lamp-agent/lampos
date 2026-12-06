package providers

import (
	"bytes"
	"encoding/json"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestCanonicalCachedPrefixOnTheWire(t *testing.T) {
	received := make(chan []byte, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		received <- b
		const usage = `"usage":{"prompt_tokens":42,"completion_tokens":3,"total_tokens":45,"prompt_tokens_details":{"cached_tokens":31}}`
		if bytes.Contains(b, []byte(`"stream":true`)) {
			_, _ = io.WriteString(w, "data: "+`{"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}`+"\n\ndata: "+`{"choices":[],`+usage+"}\n\ndata: [DONE]\n\n")
			return
		}
		_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],`+usage+`}`)
	}))
	defer srv.Close()
	endpoint := Endpoint{Protocol: "openai-chat", BaseURL: srv.URL, Model: "model", Timeout: time.Second, MaxConcurrency: 1, CacheControl: true}
	p, err := NewOpenAIHTTP(endpoint, srv.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req := ChatRequest{Messages: []Message{
		{Role: api.System, CacheBreakpoint: true, Parts: []Part{{Text: "stable instructions"}}},
		{Role: api.System, CacheBreakpoint: true, Parts: []Part{{Text: "committed summary"}}},
		{Role: api.User, CacheBreakpoint: true, Parts: []Part{{Text: "variable question"}}},
	}, MaxCompletionTokens: 128}
	const limit = "9007199254740993123"
	// Vary the wire order at each object depth, including inside array elements.
	rng := rand.New(rand.NewSource(42))
	object := func(fields ...string) string {
		rng.Shuffle(len(fields), func(i, j int) { fields[i], fields[j] = fields[j], fields[i] })
		return "{" + strings.Join(fields, ",") + "}"
	}
	permutations := make(map[string]bool)
	var first []byte
	for i := 0; i < 50; i++ {
		number := object(`"maximum":`+limit, `"type":"integer"`, `"minimum":0`)
		zone := object(`"type":"string"`, `"examples":["x","y"]`, `"minLength":1`)
		properties := object(`"n":`+number, `"zone":`+zone)
		item := object(`"type":"object"`, `"required":["zone"]`)
		raw := object(`"type":"object"`, `"properties":`+properties, `"allOf":[`+item+`]`)
		permutations[raw] = true
		req.Tools = []ToolDefinition{{Name: "zeta", Parameters: json.RawMessage(raw)}, {Name: "alpha", Parameters: json.RawMessage(`{"type":"object"}`)}}
		if i%3 == 0 {
			slices.Reverse(req.Tools)
		}
		original := req.Tools[0]
		result, err := p.Complete(t.Context(), req)
		if err != nil || result.Usage.CachedPromptTokens != 31 || result.Usage.TotalTokens != 45 {
			t.Fatalf("usage=%+v, err=%v", result.Usage, err)
		}
		if req.Tools[0].Name != original.Name || string(req.Tools[0].Parameters) != string(original.Parameters) {
			t.Fatal("compiler changed input")
		}
		body := <-received
		if i == 0 {
			first = body
		} else if !bytes.Equal(first, body) {
			t.Fatalf("request bytes changed at %d: %s", i, body)
		}
	}
	if len(permutations) < 40 {
		t.Fatalf("insufficient schema order variation: %d", len(permutations))
	}
	s := string(first)
	if strings.Count(s, `"cache_control":`) != 3 || !strings.Contains(s, limit) ||
		!strings.Contains(s, `"content":"variable question"`) || !strings.Contains(s, `"max_completion_tokens":128`) ||
		strings.Index(s, `"name":"alpha"`) >= strings.Index(s, `"name":"zeta"`) || !strings.Contains(s, `"examples":["x","y"]`) {
		t.Fatal(s)
	}
	endpoint.CacheControl = false
	p, err = NewOpenAIHTTP(endpoint, srv.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.MaxCompletionTokens = 0
	var got Usage
	err = p.Stream(t.Context(), req, func(d ChatDelta) error {
		if d.Usage != nil {
			got = *d.Usage
		}
		return nil
	})
	if err != nil || got.CachedPromptTokens != 31 {
		t.Fatal(got, err)
	}
	s = string(<-received)
	if strings.Contains(s, "cache_control") || strings.Contains(s, "max_completion_tokens") || !strings.Contains(s, `"content":"stable instructions"`) {
		t.Fatal(s)
	}
}
