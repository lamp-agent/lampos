package mediagen

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

func fixtureProvider(t *testing.T, srv *httptest.Server, protocol string) *httpProvider {
	t.Helper()
	ep := providers.Endpoint{Protocol: protocol, Model: "fixture", BaseURL: srv.URL + "/v1", APIKeyEnv: "TEST", Timeout: 3 * time.Second, MaxConcurrency: 1, MediaIdempotent: protocol == "async-video"}
	p, err := newHTTP(ep, srv.Client(), func(string) string { return "server-token" })
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func readFixture(t *testing.T, a Asset, mt string) []byte {
	t.Helper()
	if a.Body == nil || a.MIMEType != mt {
		t.Fatalf("asset type %q, want %q", a.MIMEType, mt)
	}
	defer a.Body.Close()
	b, err := io.ReadAll(a.Body)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestOpenAIImageEditAndSpeechWire(t *testing.T) {
	q := Request{Prompt: "blue square", OperationID: "run:1:call-A", AspectRatio: "3:2", Quality: "low"}
	fixture, err := (Mock{}).GenerateImage(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	png := readFixture(t, fixture, "image/png")
	mp3 := append([]byte("ID3\x04\x00\x00\x00\x00\x00\x00"), make([]byte, 600)...)
	var edits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer server-token" || r.Header.Get("Idempotency-Key") != q.OperationID {
			t.Error("missing provider request binding")
		}
		switch r.URL.Path {
		case "/v1/images/generations":
			var fields map[string]string
			if err := json.NewDecoder(r.Body).Decode(&fields); err != nil || fields["quality"] != "low" || fields["size"] != "1536x1024" || fields["model"] != "fixture" || fields["prompt"] != "blue square" || fields["response_format"] != "" {
				t.Error("incorrect GPT-compatible fields", err, fields)
			}
		case "/v1/images/edits":
			if err := r.ParseMultipartForm(2 << 20); err != nil {
				t.Error(err)
				return
			}
			defer r.MultipartForm.RemoveAll()
			parts := r.MultipartForm.File["image[]"]
			if len(parts) != 2 || r.FormValue("prompt") != q.Prompt || r.FormValue("size") != "1536x1024" {
				t.Error("incorrect edit metadata")
				return
			}
			for i, part := range parts {
				if part.Filename != "reference-"+strconv.Itoa(i+1)+".png" || part.Header.Get("Content-Type") != "image/png" {
					t.Error("incorrect file headers")
				}
				f, err := part.Open()
				if err != nil {
					t.Error(err)
					return
				}
				data, err := io.ReadAll(f)
				f.Close()
				if err != nil || !bytes.Equal(data, png) {
					t.Error("edit did not send exact authorized reference")
				}
			}
			edits.Add(1)
		case "/v1/audio/speech":
			var fields map[string]string
			if err := json.NewDecoder(r.Body).Decode(&fields); err != nil || fields["response_format"] != "mp3" || fields["voice"] != "alloy" || fields["input"] != q.Prompt {
				t.Error("incorrect speech fields", err)
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Write(mp3)
			return
		default:
			t.Error("unexpected media path")
			w.WriteHeader(404)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"data": []map[string]string{{"b64_json": base64.StdEncoding.EncodeToString(png)}}})
	}))
	defer srv.Close()
	p := fixtureProvider(t, srv, "openai-images")
	image, err := p.GenerateImage(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	// A slow consumer still holds the one configured endpoint slot.
	if _, err := p.GenerateImage(t.Context(), q); !errors.Is(err, api.ErrQuotaExceeded) {
		t.Fatal("provider concurrency ceiling", err)
	}
	if !bytes.Equal(readFixture(t, image, "image/png"), png) {
		t.Fatal("base64 changed image")
	}
	for range 2 {
		q.References = append(q.References, Reference{Name: "\r\nForged: test", MIMEType: "image/png", Body: bytes.NewReader(png)})
	}
	edited, err := p.EditImage(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(readFixture(t, edited, "image/png"), png) || edits.Load() != 1 {
		t.Fatal("missing edit result")
	}
	q.References, q.AspectRatio, q.Quality = nil, "", ""
	speech := fixtureProvider(t, srv, "openai-speech")
	asset, err := speech.GenerateAudioClip(t.Context(), q)
	if err != nil || !bytes.Equal(readFixture(t, asset, "audio/mpeg"), mp3) {
		t.Fatal("speech result", err)
	}
}

func TestVideoLostSubmitResponseAttachesAndStreams(t *testing.T) {
	var received, created, polls atomic.Int32
	key := "stable-run-epoch-independent-operation"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer server-token" {
			t.Error("unbound model request")
		}
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/videos":
			if r.Header.Get("Idempotency-Key") != key {
				t.Error("missing stable job key")
				return
			}
			var body map[string]any
			err := json.NewDecoder(r.Body).Decode(&body)
			if err != nil || body["model"] != "fixture" || body["seconds"] != "8" || body["size"] != "1280x720" || body["prompt"] != "rain" {
				t.Error("invalid video fields", err)
			}
			if received.Add(1) == 1 {
				created.Add(1)
				c, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				c.Close()
				return
			}
			io.WriteString(w, `{"id":"video_1","status":"queued"}`)
		case "GET /v1/videos/video_1":
			if polls.Add(1) == 1 {
				io.WriteString(w, `{"id":"video_1","status":"in_progress"}`)
				return
			}
			io.WriteString(w, `{"id":"video_1","status":"completed"}`)
		case "GET /v1/videos/video_1/content":
			w.Write(mockVideo)
		default:
			t.Error("unexpected video request")
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	p := fixtureProvider(t, srv, "async-video")
	q := Request{OperationID: key, Modality: "video", Prompt: "rain", AspectRatio: "16:9", DurationSec: 8}
	if _, err := p.SubmitVideoJob(t.Context(), q); err == nil {
		t.Fatal("expected lost response")
	}
	peer := fixtureProvider(t, srv, "async-video")
	id, err := peer.SubmitVideoJob(t.Context(), q)
	if err != nil || id != "video_1" || created.Load() != 1 || received.Load() != 2 {
		t.Fatal("reattach", id, err)
	}
	status, err := peer.GetVideoJobStatus(t.Context(), id)
	if err != nil || status.State != Pending || status.Asset != nil {
		t.Fatal(status, err)
	}
	status, err = p.GetVideoJobStatus(t.Context(), id)
	if err != nil || status.State != Succeeded || status.Asset == nil {
		t.Fatal(status, err)
	}
	if !bytes.Equal(readFixture(t, *status.Asset, "video/mp4"), mockVideo) {
		t.Fatal("incorrect MP4 content")
	}
	if _, err = p.GetVideoJobStatus(t.Context(), "../other"); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("invalid job id", err)
	}
}

func TestMediaDownloadOriginPinsDNSAndStripsCredentials(t *testing.T) {
	img, err := (Mock{}).GenerateImage(t.Context(), Request{Prompt: "x", OperationID: "one"})
	if err != nil {
		t.Fatal(err)
	}
	b := readFixture(t, img, "image/png")
	var cdnCalls atomic.Int32
	cdn := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cdnCalls.Add(1)
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.Referer() != "" {
			t.Error("model or browser credential leaked")
		}
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "https://absent.example/z?secret=do-not-leak", 302)
			return
		}
		w.Write(b)
	}))
	defer cdn.Close()
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"data":[{"url":"https://example.com/x?signature=do-not-leak"}]}`)
	}))
	defer src.Close()
	p := fixtureProvider(t, src, "openai-images")
	p.ep.MediaDownloadOrigins = []string{"https://example.com"}
	tr := p.downloads.Transport.(*http.Transport)
	tr.TLSClientConfig.RootCAs = cdn.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	var answers []netip.Addr
	answers = append(answers, netip.MustParseAddr("8.8.8.8"))
	calls := 0
	dial := publicDial(func(_ context.Context, network, host string) ([]netip.Addr, error) {
		if network != "ip" || host != "example.com." {
			t.Error("unqualified DNS lookup", host)
		}
		return answers, nil
	}, func() ([]net.Addr, error) { return nil, nil }, func(ctx context.Context, network, address string) (net.Conn, error) {
		calls++
		if address != "8.8.8.8:443" {
			t.Error("DNS was not pinned", address)
		}
		return (&net.Dialer{}).DialContext(ctx, network, cdn.Listener.Addr().String())
	})
	tr.DialContext = dial
	a, err := p.GenerateImage(t.Context(), Request{Prompt: "x", OperationID: "two"})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(readFixture(t, a, "image/png"), b) {
		t.Fatal("incorrect URL response")
	}
	if _, err = p.download(t.Context(), "https://example.com/redirect?signature=do-not-leak", "image"); err == nil || strings.Contains(err.Error(), "do-not-leak") {
		t.Fatal("redirect or error disclosed credentials", err)
	}
	for _, raw := range []string{"https://foreign.example/img", "http://example.com/img", "https://user@example.com/x", "https://example.com:8443/x", "https://example.com./x"} {
		if _, err = p.download(t.Context(), raw, "image"); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("accepted unexpected origin", raw, err)
		}
	}
	answers = append(answers, netip.MustParseAddr("169.254.169.254"))
	if conn, err := dial(t.Context(), "tcp", "example.com:443"); err == nil {
		conn.Close()
		t.Fatal("mixed public/private answer permitted")
	}
	if cdnCalls.Load() != 2 || calls != 1 {
		t.Fatalf("unexpected outbound requests %d/%d", cdnCalls.Load(), calls)
	}
}
