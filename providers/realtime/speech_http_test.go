package realtime

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

func speechFixture(t *testing.T, protocol string, handler http.HandlerFunc) *SpeechHTTP {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	p, err := NewSpeechHTTP(model.Endpoint{Protocol: protocol, BaseURL: srv.URL + "/v1", Model: "fixture", APIKeyEnv: "SPEECH_TEST_KEY", Timeout: 3 * time.Second, MaxConcurrency: 1}, srv.Client(), func(name string) string {
		if name != "SPEECH_TEST_KEY" {
			t.Error("incorrect credential alias")
		}
		return "fixture-key"
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestSpeechHTTPTranscribeSendsWAV(t *testing.T) {
	pcm := []byte{0, 0, 1, 0, 0xff, 0x7f, 0, 0x80}
	p := speechFixture(t, "openai-asr", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/audio/transcriptions" || r.Header.Get("Authorization") != "Bearer fixture-key" || r.ContentLength <= int64(len(pcm)) {
			t.Error("incorrect transcription request")
		}
		if err := r.ParseMultipartForm(4096); err != nil {
			t.Error(err)
			return
		}
		defer r.MultipartForm.RemoveAll()
		if r.FormValue("model") != "fixture" || r.FormValue("response_format") != "json" {
			t.Error("incorrect transcription form fields")
		}
		file, head, err := r.FormFile("file")
		if err != nil {
			t.Error(err)
			return
		}
		defer file.Close()
		wav, err := io.ReadAll(file)
		if err != nil || head.Header.Get("Content-Type") != "audio/wav" || len(wav) != 44+len(pcm) {
			t.Error("invalid WAV part")
			return
		}
		if string(wav[:4]) != "RIFF" || string(wav[8:16]) != "WAVEfmt " || string(wav[36:40]) != "data" ||
			binary.LittleEndian.Uint32(wav[4:]) != uint32(len(wav)-8) || binary.LittleEndian.Uint32(wav[16:]) != 16 ||
			binary.LittleEndian.Uint16(wav[20:]) != 1 || binary.LittleEndian.Uint16(wav[22:]) != 1 ||
			binary.LittleEndian.Uint32(wav[24:]) != 16000 || binary.LittleEndian.Uint32(wav[28:]) != 32000 ||
			binary.LittleEndian.Uint16(wav[32:]) != 2 || binary.LittleEndian.Uint16(wav[34:]) != 16 ||
			binary.LittleEndian.Uint32(wav[40:]) != uint32(len(pcm)) || !bytes.Equal(wav[44:], pcm) {
			t.Error("invalid WAV metadata or sample bytes")
		}
		_, _ = io.WriteString(w, `{"text":"你好","language":"zh"}`)
	})
	got, err := p.Transcribe(context.Background(), pcm, 16000)
	if err != nil || got != "你好" {
		t.Fatalf("got %q, %v", got, err)
	}
	for _, in := range []struct {
		pcm []byte
		hz  int
	}{{nil, 24000}, {[]byte{1}, 24000}, {pcm, 7999}, {pcm, 48001}} {
		if _, err := p.Transcribe(context.Background(), in.pcm, in.hz); err == nil {
			t.Fatal("accepted invalid input")
		}
	}
}

func TestSpeechHTTPSynthesisStreamsAlignedPCMBeforeEnd(t *testing.T) {
	allowFinish := make(chan struct{})
	p := speechFixture(t, "openai-tts", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		if r.Method != http.MethodPost || r.URL.Path != "/v1/audio/speech" || json.NewDecoder(r.Body).Decode(&body) != nil ||
			body["model"] != "fixture" || body["voice"] != "coral" || body["input"] != "测试。" || body["response_format"] != "pcm" {
			t.Error("invalid synthesis request")
			return
		}
		w.Header().Set("Content-Type", "audio/pcm;rate=24000;channels=1")
		_, _ = w.Write([]byte{1, 2, 3})
		w.(http.Flusher).Flush()
		select {
		case <-allowFinish:
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write([]byte{4, 5, 6})
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var chunks [][]byte
	err := p.Synthesize(ctx, "测试。", "coral", func(b []byte) error {
		if len(b) == 0 || len(b)%2 != 0 {
			return errors.New("incomplete sample delivered")
		}
		if len(chunks) == 0 {
			close(allowFinish)
		}
		chunks = append(chunks, b)
		return nil
	})
	if err != nil || len(chunks) < 2 || !bytes.Equal(bytes.Join(chunks, nil), []byte{1, 2, 3, 4, 5, 6}) {
		t.Fatalf("stream chunks %v: %v", chunks, err)
	}
}

func TestSpeechHTTPCancellationReleasesSlotAndTransport(t *testing.T) {
	ended := make(chan struct{})
	p := speechFixture(t, "openai-tts", func(w http.ResponseWriter, r *http.Request) {
		defer close(ended)
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write([]byte{1, 2})
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := p.Synthesize(ctx, "hello", "", func([]byte) error {
		if err := p.Synthesize(ctx, "second", "", func([]byte) error { return nil }); !errors.Is(err, api.ErrQuotaExceeded) {
			t.Errorf("busy speech endpoint: %v", err)
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Fatal("synthesis request still active after cancellation")
	}
	if len(p.slots) != 0 {
		t.Fatal("synthesis concurrency slot retained")
	}
}

func TestSpeechHTTPRejectsIncompleteOrUnexpectedAudio(t *testing.T) {
	for _, tc := range []struct{ mime, data string }{{"audio/pcm", ""}, {"audio/pcm", "a"}, {"application/json", "{}"}, {"audio/wav", "RIFF"}, {"audio/pcm;rate=16000", "ab"}} {
		p := speechFixture(t, "openai-tts", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", tc.mime)
			_, _ = io.WriteString(w, tc.data)
		})
		if err := p.Synthesize(context.Background(), "hello", "", func([]byte) error { t.Error("unexpected PCM"); return nil }); err == nil {
			t.Fatalf("invalid audio accepted: %v", tc)
		}
	}
	p := speechFixture(t, "openai-tts", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "audio/pcm")
		w.Header().Set("Content-Length", strconv.Itoa(maxSpeechOutput+2))
		w.WriteHeader(http.StatusOK)
	})
	if err := p.Synthesize(context.Background(), "hello", "", func([]byte) error { t.Error("over-limit audio delivered"); return nil }); err == nil {
		t.Fatal("accepted oversized speech response")
	}
}

func TestSpeechHTTPRedactsUpstreamErrorsAndBoundsTranscripts(t *testing.T) {
	const sensitive = "private audio diagnostic"
	for _, tc := range []struct {
		status int
		body   string
	}{{429, sensitive}, {200, `{"bad":"` + sensitive + `"}`}, {200, `{"text":"` + strings.Repeat("x", maxTranscriptResponse) + `"}`}} {
		p := speechFixture(t, "openai-asr", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = io.WriteString(w, tc.body)
		})
		_, err := p.Transcribe(context.Background(), []byte{0, 0}, 24000)
		if err == nil || strings.Contains(err.Error(), sensitive) || strings.Contains(err.Error(), "fixture-key") {
			t.Fatal("missing or unredacted provider error")
		}
	}
}
