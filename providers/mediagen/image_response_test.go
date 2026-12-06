package mediagen

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestImageBase64StreamingAndEnvelopeIntegrity(t *testing.T) {
	// The server withholds the end of the JSON document until the consumer
	// has read a first chunk. Buffering the entire result creates a deadlock.
	fixture, err := (Mock{}).GenerateImage(t.Context(), Request{Prompt: "blue", OperationID: "stream"})
	if err != nil {
		t.Fatal(err)
	}
	data := append(readFixture(t, fixture, "image/png"), bytes.Repeat([]byte{0xfb}, 32<<10)...)
	encoded := base64.StdEncoding.EncodeToString(data)
	proceed := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"created":1,"data":[{"url":null,"b64_json":"`+encoded[:8192])
		w.(http.Flusher).Flush()
		select {
		case <-proceed:
		case <-r.Context().Done():
			return
		}
		io.WriteString(w, encoded[8192:]+`","revised_prompt":null}],"usage":{"total_tokens":2}}`)
	}))
	defer srv.Close()
	p := fixtureProvider(t, srv, "openai-images")
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	a, err := p.GenerateImage(ctx, Request{Prompt: "stream", OperationID: "stream"})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Body.Close()
	first := make([]byte, 256)
	if _, err = io.ReadFull(a.Body, first); err != nil {
		t.Fatal(err)
	}
	close(proceed)
	rest, err := io.ReadAll(a.Body)
	if err != nil || !bytes.Equal(append(first, rest...), data) {
		t.Fatal("did not stream full image", err)
	}

	body := func(s string) *http.Response {
		return &http.Response{Body: io.NopCloser(strings.NewReader(s)), ContentLength: -1}
	}
	for _, suffix := range []string{`"}]`, `","url":"https://other"}]}`, `"},{"url":"https://other"}]}`, `"}]} extra`} {
		src, _, err := imageResponse(body(`{"data":[{"b64_json":"` + encoded + suffix))
		if err == nil {
			_, err = io.Copy(io.Discard, src)
			src.Close()
		}
		if err == nil {
			t.Fatal("invalid trailing JSON accepted")
		}
	}
	for _, raw := range []string{`{"data":[{"b64_json":null,"url":"https://cdn.example/x"}]}`, `{"data":[{"url":"https://cdn.example/x","b64_json":null}]}`, `{"data":[{"b64_json":"","url":"https://cdn.example/x"}]}`} {
		src, u, err := imageResponse(body(raw))
		if err != nil || src != nil || u != "https://cdn.example/x" {
			t.Fatal("nullable URL response", err)
		}
	}
	// A JSON-escaped slash represents the same base64 alphabet character.
	src, _, err := imageResponse(body(`{"data":[{"b64_json":"\/w=="}]}`))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(src)
	src.Close()
	if err != nil || !bytes.Equal(raw, []byte{255}) {
		t.Fatal("escaped JSON base64", err)
	}
	if _, _, err = imageResponse(&http.Response{ContentLength: 1 << 31}); !errors.Is(err, errSize) {
		t.Fatal("unbounded envelope", err)
	}
	for _, wire := range []string{"abcd", "abcde"} {
		bounded := &cappedReader{strings.NewReader(wire), 4}
		b, err := io.ReadAll(bounded)
		if string(b) != "abcd" || (len(wire) > 4) != errors.Is(err, errSize) {
			t.Fatal("streaming byte ceiling", err)
		}
	}
}
