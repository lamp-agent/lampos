package mediagen

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

const (
	maxImage     = 16 << 20
	maxReference = 8 << 20
	maxAudio     = 32 << 20
	maxVideo     = 128 << 20
	maxJobJSON   = 64 << 10
)

var errResponse = errors.New("invalid media provider response")
var errSize = errors.New("media asset exceeds byte limit")

type httpProvider struct {
	ep                providers.Endpoint
	client, downloads *http.Client
	getenv            func(string) string
	slots             chan struct{}
}

func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

func newHTTP(ep providers.Endpoint, client *http.Client, getenv func(string) string) (*httpProvider, error) {
	if err := ep.Validate(); err != nil {
		return nil, err
	}
	if ep.MaxConcurrency > 4096 {
		return nil, api.ErrInvalid
	}
	ep.MediaDownloadOrigins = slices.Clone(ep.MediaDownloadOrigins)
	return &httpProvider{ep: ep, client: model.EndpointClient(client), downloads: newDownloadClient(), getenv: getenv, slots: make(chan struct{}, ep.MaxConcurrency)}, nil
}

// Hold a concurrency slot and deadline until the consumer closes the stream,
// including when it stops reading before EOF.
func (p *httpProvider) enter(ctx context.Context, protocol string) (context.Context, func(), error) {
	if err := model.RequireLiveEndpoint(ctx); err != nil {
		return nil, nil, err
	}
	if p.ep.Protocol != protocol {
		return nil, nil, api.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, p.ep.Timeout)
	if err := model.AcquireSlot(ctx, p.slots); err != nil {
		cancel()
		return nil, nil, err
	}
	release := sync.OnceFunc(func() { <-p.slots })
	stop := context.AfterFunc(ctx, release)
	return ctx, func() { stop(); cancel(); release() }, nil
}

func (p *httpProvider) request(ctx context.Context, method, path, key, contentType string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(p.ep.BaseURL, "/")+path, body)
	if err != nil {
		return nil, api.ErrInvalid
	}
	// Only the durable caller may decide to retry a billable request after a
	// lost reply. Do not let net/http replay its body on a reused connection.
	req.GetBody = nil
	if p.ep.APIKeyEnv != "" {
		token := p.getenv(p.ep.APIKeyEnv)
		if strings.TrimSpace(token) == "" {
			return nil, errors.New("media provider credential unavailable")
		}
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	return do(ctx, p.client, req)
}

func do(ctx context.Context, c *http.Client, req *http.Request) (*http.Response, error) {
	if err := model.RequireLiveEndpoint(ctx); err != nil {
		return nil, err
	}
	resp, err := c.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fault.Transport(api.TransportError{Cause: err})
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		resp.Body.Close()
		return nil, fault.UpstreamHTTP(resp.StatusCode, api.ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now()), nil)
	}
	return resp, nil
}

func parseJSON(resp *http.Response, limit int64, v any) error {
	defer resp.Body.Close()
	if resp.ContentLength > limit {
		return errSize
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(data) == 0 {
		return errResponse
	}
	if int64(len(data)) > limit {
		return errSize
	}
	if json.Unmarshal(data, v) != nil {
		return errResponse
	}
	return nil
}

type stream struct {
	io.Reader
	close func() error
}

func (s stream) Close() error { return s.close() }

type cappedReader struct {
	r         io.Reader
	remaining int64
}

func (c *cappedReader) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	if c.remaining == 0 {
		var extra [1]byte
		n, err := c.r.Read(extra[:])
		if n > 0 {
			return 0, errSize
		}
		return 0, err
	}
	if int64(len(b)) > c.remaining {
		b = b[:c.remaining]
	}
	n, err := c.r.Read(b)
	c.remaining -= int64(n)
	return n, err
}

func assetFrom(body io.ReadCloser, length int64, kind string) (Asset, error) {
	limit := int64(maxImage)
	switch kind {
	case "video":
		limit = maxVideo
	case "audio":
		limit = maxAudio
	}
	if length > limit {
		body.Close()
		return Asset{}, errSize
	}
	if kind == "image" {
		header, verified, err := boundary.InspectImageStream(body, boundary.Policy{MaxBytes: limit, MaxPixels: 32 << 20, AllowedMIME: []string{"image/jpeg", "image/png", "image/webp"}})
		if err != nil {
			body.Close()
			if errors.Is(err, boundary.ErrTooLarge) {
				return Asset{}, errSize
			}
			return Asset{}, errResponse
		}
		return Asset{MIMEType: header.MIME(), Body: stream{verified, body.Close}}, nil
	}
	buf := bufio.NewReader(&cappedReader{body, limit})
	header, err := buf.Peek(512)
	if err != nil && !errors.Is(err, io.EOF) {
		body.Close()
		return Asset{}, errResponse
	}
	mimeType := http.DetectContentType(header)
	valid := false
	switch kind {
	case "video":
		valid = mimeType == "video/mp4"
	case "audio":
		if mimeType == "audio/wave" || mimeType == "audio/x-wav" {
			mimeType = "audio/wav"
		}
		if mimeType == "application/octet-stream" && len(header) >= 4 && header[0] == 0xff && header[1]&0xe0 == 0xe0 && header[1]&6 != 0 {
			mimeType = "audio/mpeg"
		}
		valid = mimeType == "audio/mpeg" || mimeType == "audio/wav"
	}
	if !valid {
		body.Close()
		return Asset{}, errResponse
	}
	return Asset{MIMEType: mimeType, Body: stream{buf, body.Close}}, nil
}

func keepSlot(a Asset, finish func()) Asset {
	body := a.Body
	a.Body = stream{body, func() error { defer finish(); return body.Close() }}
	return a
}

func requestSize(q Request, model string) string {
	if q.Size != "" || q.AspectRatio == "" {
		return q.Size
	}
	if q.Modality == "video" {
		if q.AspectRatio == "16:9" {
			return "1280x720"
		}
		if q.AspectRatio == "9:16" {
			return "720x1280"
		}
	}
	if strings.HasPrefix(model, "dall-e-3") {
		switch q.AspectRatio {
		case "16:9", "3:2", "4:3":
			return "1792x1024"
		case "9:16", "2:3", "3:4":
			return "1024x1792"
		}
	}
	return map[string]string{"1:1": "1024x1024", "16:9": "1536x864", "9:16": "864x1536", "3:2": "1536x1024", "2:3": "1024x1536", "4:3": "1024x768", "3:4": "768x1024"}[q.AspectRatio]
}

func (p *httpProvider) GenerateImage(ctx context.Context, q Request) (Asset, error) {
	return p.image(ctx, q, false)
}
func (p *httpProvider) EditImage(ctx context.Context, q Request) (Asset, error) {
	return p.image(ctx, q, true)
}

func (p *httpProvider) image(ctx context.Context, q Request, edit bool) (asset Asset, err error) {
	kind, path := "image", "/images/generations"
	if edit {
		kind, path = "image_edit", "/images/edits"
	}
	if err := validateRequest(q, kind); err != nil {
		return Asset{}, err
	}
	ctx, span := startMedia(ctx, "openai", p.ep.Model, kind, q.Prompt)
	defer func() { telemetry.End(span, err) }()
	ctx, finish, err := p.enter(ctx, "openai-images")
	if err != nil {
		return Asset{}, err
	}
	a, err := p.imageAsset(ctx, q, path, edit)
	if err != nil {
		finish()
		return Asset{}, err
	}
	return keepSlot(a, finish), nil
}

func (p *httpProvider) imageAsset(ctx context.Context, q Request, path string, edit bool) (Asset, error) {
	fields := map[string]string{"model": p.ep.Model, "prompt": q.Prompt}
	if s := requestSize(q, p.ep.Model); s != "" {
		fields["size"] = s
	}
	if q.Quality != "" {
		fields["quality"] = q.Quality
	}
	if strings.HasPrefix(p.ep.Model, "dall-e-") {
		fields["response_format"] = "b64_json"
	}
	var body io.Reader
	contentType := "application/json"
	if edit {
		var err error
		body, contentType, err = editBody(fields, q.References)
		if err != nil {
			return Asset{}, err
		}
	} else {
		data, err := json.Marshal(fields)
		if err != nil {
			return Asset{}, err
		}
		body = bytes.NewReader(data)
	}
	resp, err := p.request(ctx, http.MethodPost, path, q.OperationID, contentType, body)
	if err != nil {
		return Asset{}, err
	}
	data, location, err := imageResponse(resp)
	if err != nil {
		resp.Body.Close()
		return Asset{}, err
	}
	if location != "" {
		resp.Body.Close()
		return p.download(ctx, location, "image")
	}
	return assetFrom(data, -1, "image")
}

func imageReference(ref Reference) (boundary.ImageHeader, io.Reader, error) {
	header, body, err := boundary.InspectImageStream(ref.Body, boundary.Policy{MaxBytes: maxReference, MaxPixels: 32 << 20, AllowedMIME: []string{"image/png", "image/jpeg", "image/webp"}})
	if err != nil || header.MIME() != ref.MIMEType {
		return boundary.ImageHeader{}, nil, api.ErrInvalid
	}
	return header, body, nil
}

// Interleave multipart headers with artifact readers. Caller-provided names
// are never copied into HTTP headers and no upload goroutine is needed.
func editBody(fields map[string]string, refs []Reference) (io.Reader, string, error) {
	var header bytes.Buffer
	w := multipart.NewWriter(&header)
	for _, k := range []string{"model", "prompt", "size", "quality", "response_format"} {
		if s, ok := fields[k]; ok {
			if err := w.WriteField(k, s); err != nil {
				return nil, "", err
			}
		}
	}
	var chunks []io.Reader
	field := "image"
	if len(refs) > 1 {
		field = "image[]"
	}
	for i, ref := range refs {
		verified, body, err := imageReference(ref)
		if err != nil {
			return nil, "", err
		}
		ext := map[string]string{"image/png": ".png", "image/jpeg": ".jpg", "image/webp": ".webp"}[verified.MIME()]
		part := make(textproto.MIMEHeader)
		part.Set("Content-Disposition", mime.FormatMediaType("form-data", map[string]string{"name": field, "filename": "reference-" + strconv.Itoa(i+1) + ext}))
		part.Set("Content-Type", verified.MIME())
		if _, err := w.CreatePart(part); err != nil {
			return nil, "", err
		}
		chunks = append(chunks, bytes.NewReader(bytes.Clone(header.Bytes())), body)
		header.Reset()
	}
	if err := w.Close(); err != nil {
		return nil, "", err
	}
	chunks = append(chunks, &header)
	return io.MultiReader(chunks...), w.FormDataContentType(), nil
}

func (p *httpProvider) GenerateAudioClip(ctx context.Context, q Request) (asset Asset, err error) {
	if err := validateRequest(q, "audio"); err != nil {
		return Asset{}, err
	}
	ctx, span := startMedia(ctx, "openai", p.ep.Model, "audio", q.Prompt)
	defer func() { telemetry.End(span, err) }()
	ctx, finish, err := p.enter(ctx, "openai-speech")
	if err != nil {
		return Asset{}, err
	}
	voice := p.ep.Voice
	if q.Voice != "" {
		voice = q.Voice
	}
	if voice == "" {
		voice = "alloy"
	}
	payload := map[string]any{"model": p.ep.Model, "input": q.Prompt, "voice": voice, "response_format": "mp3"}
	if q.DurationSec > 0 {
		payload["duration_sec"] = q.DurationSec
	}
	if q.Quality != "" {
		payload["quality"] = q.Quality
	}
	data, _ := json.Marshal(payload)
	resp, err := p.request(ctx, http.MethodPost, "/audio/speech", q.OperationID, "application/json", bytes.NewReader(data))
	if err != nil {
		finish()
		return Asset{}, err
	}
	a, err := assetFrom(resp.Body, resp.ContentLength, "audio")
	if err != nil {
		finish()
		return Asset{}, err
	}
	return keepSlot(a, finish), nil
}
