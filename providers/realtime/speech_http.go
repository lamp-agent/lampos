package realtime

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"github.com/lamp-agent/lampos/providers/openai"
	"go.opentelemetry.io/otel/attribute"
)

const (
	maxSpeechUpload       = 24 << 20
	maxTranscriptResponse = 1 << 20
	maxSpeechOutput       = 24_000 * 2 * 60 * 5
)

// SpeechHTTP uses the model and deployment credential for a single ASR or TTS endpoint.
type SpeechHTTP struct {
	endpoint model.Endpoint
	client   *http.Client
	getenv   func(string) string
	slots    chan struct{}
}

func NewSpeechHTTP(endpoint model.Endpoint, client *http.Client, getenv func(string) string) (*SpeechHTTP, error) {
	if err := endpoint.Validate(); err != nil {
		return nil, err
	}
	if endpoint.Protocol != "openai-asr" && endpoint.Protocol != "openai-tts" {
		return nil, errors.New("expected a speech HTTP endpoint")
	}
	if getenv == nil {
		getenv = os.Getenv
	}
	return &SpeechHTTP{endpoint: endpoint, client: model.EndpointClient(client), getenv: getenv, slots: make(chan struct{}, endpoint.MaxConcurrency)}, nil
}

func (p *SpeechHTTP) post(parent context.Context, path, contentType string, body io.Reader, length int64, consume func(context.Context, *http.Response) error) error {
	if err := model.RequireLiveEndpoint(parent); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, p.endpoint.Timeout)
	defer cancel()
	if err := model.AcquireSlot(ctx, p.slots); err != nil {
		return err
	}
	defer func() { <-p.slots }()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(p.endpoint.BaseURL, "/")+path, body)
	if err != nil {
		return errors.New("invalid speech request")
	}
	req.ContentLength = length
	req.Header.Set("Content-Type", contentType)
	if p.endpoint.APIKeyEnv != "" {
		key := p.getenv(p.endpoint.APIKeyEnv)
		if key == "" {
			return errors.New("speech credential is unavailable")
		}
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return api.TransportError{Cause: err}
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return &openai.HTTPError{StatusCode: resp.StatusCode, RetryAfter: api.ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now())}
	}
	err = consume(ctx, resp)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

func waveHeader(samplesBytes, sampleRate int) [44]byte {
	var h [44]byte
	copy(h[:], "RIFF")
	binary.LittleEndian.PutUint32(h[4:], uint32(36+samplesBytes))
	copy(h[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(h[16:], 16)
	binary.LittleEndian.PutUint16(h[20:], 1)
	binary.LittleEndian.PutUint16(h[22:], 1)
	binary.LittleEndian.PutUint32(h[24:], uint32(sampleRate))
	binary.LittleEndian.PutUint32(h[28:], uint32(sampleRate*2))
	binary.LittleEndian.PutUint16(h[32:], 2)
	binary.LittleEndian.PutUint16(h[34:], 16)
	copy(h[36:], "data")
	binary.LittleEndian.PutUint32(h[40:], uint32(samplesBytes))
	return h
}

// Transcribe wraps a completed mono PCM16 little-endian utterance in a WAV file.
// Silence can produce a valid empty transcript.
func (p *SpeechHTTP) Transcribe(ctx context.Context, pcm []byte, sampleRate int) (transcript string, err error) {
	if p.endpoint.Protocol != "openai-asr" || sampleRate < 8000 || sampleRate > 48000 || len(pcm) == 0 || len(pcm)&1 != 0 || len(pcm) > maxSpeechUpload {
		return "", errors.New("invalid speech transcription input")
	}
	ctx, span := telemetry.Start(ctx, "realtime.transcribe", attribute.Int("lamp.input_bytes", len(pcm)))
	defer func() { telemetry.End(span, err) }()
	var envelope bytes.Buffer
	mp := multipart.NewWriter(&envelope)
	if err := mp.WriteField("model", p.endpoint.Model); err != nil {
		return "", err
	}
	if err := mp.WriteField("response_format", "json"); err != nil {
		return "", err
	}
	part, err := mp.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="file"; filename="utterance.wav"`}, "Content-Type": {"audio/wav"}})
	if err != nil {
		return "", err
	}
	h := waveHeader(len(pcm), sampleRate)
	if _, err = part.Write(h[:]); err != nil {
		return "", err
	}
	// Insert the caller's PCM slice between the headers and the closing MIME
	// boundary without copying or buffering a second full recording.
	offset := envelope.Len()
	if err = mp.Close(); err != nil {
		return "", err
	}
	frame := envelope.Bytes()
	body := io.MultiReader(bytes.NewReader(frame[:offset]), bytes.NewReader(pcm), bytes.NewReader(frame[offset:]))
	err = p.post(ctx, "/audio/transcriptions", mp.FormDataContentType(), body, int64(len(pcm)+len(frame)), func(_ context.Context, resp *http.Response) error {
		data, err := io.ReadAll(io.LimitReader(resp.Body, maxTranscriptResponse+1))
		if err != nil || len(data) > maxTranscriptResponse || !utf8.Valid(data) {
			return errors.New("invalid speech transcription response")
		}
		var result struct {
			Text *string `json:"text"`
		}
		if json.Unmarshal(data, &result) != nil || result.Text == nil {
			return errors.New("invalid speech transcription response")
		}
		transcript = *result.Text
		return nil
	})
	if err != nil {
		return "", err
	}
	return transcript, nil
}

// Synthesize streams one sentence as owned, sample-aligned chunks of 24 kHz
// mono PCM16. Consumers receive the first samples before synthesis completes.
func (p *SpeechHTTP) Synthesize(ctx context.Context, text, voice string, emit func([]byte) error) (err error) {
	if p.endpoint.Protocol != "openai-tts" || emit == nil || len(text) > 4*4096 || strings.TrimSpace(text) == "" || !utf8.ValidString(text) || utf8.RuneCountInString(text) > 4096 {
		return errors.New("invalid speech synthesis input")
	}
	if voice == "" {
		voice = "alloy"
	}
	if len(voice) > 256 || !utf8.ValidString(voice) {
		return errors.New("invalid speech synthesis voice")
	}
	ctx, span := telemetry.StartGenAI(ctx, "generate_media", "openai", p.endpoint.Model)
	defer func() { telemetry.End(span, err) }()
	if span.IsRecording() {
		span.SetAttributes(attribute.String("lamp.media.operation", "speech"), attribute.Int("lamp.input_bytes", len(text)))
	}
	data, err := json.Marshal(map[string]string{"model": p.endpoint.Model, "input": text, "voice": voice, "response_format": "pcm"})
	if err != nil {
		return err
	}
	return p.post(ctx, "/audio/speech", "application/json", bytes.NewReader(data), int64(len(data)), func(ctx context.Context, resp *http.Response) error {
		if resp.ContentLength > maxSpeechOutput {
			return errors.New("speech audio exceeds limit")
		}
		if header := resp.Header.Get("Content-Type"); header != "" {
			kind, params, err := mime.ParseMediaType(header)
			if err != nil || (kind != "audio/pcm" && kind != "audio/x-pcm" && kind != "audio/raw" && kind != "application/octet-stream") ||
				(params["rate"] != "" && params["rate"] != "24000") || (params["channels"] != "" && params["channels"] != "1") {
				return errors.New("expected raw mono PCM16 speech")
			}
		}
		return readSpeechPCM(ctx, resp.Body, emit)
	})
}

func readSpeechPCM(ctx context.Context, src io.Reader, emit func([]byte) error) error {
	// 20 ms at 24 kHz. A network read may split a two-byte sample anywhere.
	var buf [960]byte
	total, carry := 0, 0
	for {
		n, err := src.Read(buf[carry:])
		if ctx.Err() != nil {
			return ctx.Err()
		}
		total += n
		if total > maxSpeechOutput {
			return errors.New("speech audio exceeds limit")
		}
		end := carry + n
		aligned := end &^ 1
		if aligned > 0 {
			if sendErr := emit(bytes.Clone(buf[:aligned])); sendErr != nil {
				return sendErr
			}
		}
		carry = end - aligned
		if carry != 0 {
			buf[0] = buf[aligned]
		}
		if err == io.EOF {
			if carry != 0 || total == 0 {
				return errors.New("incomplete speech audio")
			}
			return nil
		}
		if err != nil {
			return errors.New("speech audio stream interrupted")
		}
	}
}
