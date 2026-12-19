// Package media turns scoped media generation requests into immutable artifact receipts.
package media

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/mediagen"
)

const Name = "generate_media"

type Router interface {
	Resolve(string) (string, mediagen.MediaGenProvider, error)
	Video(string) (mediagen.MediaGenProvider, error)
}
type Service struct {
	Router Router
	Store  artifacts.AssetStore
	Charge func(context.Context, string, int64) error
}
type arguments struct {
	Modality    string   `json:"modality"`
	Prompt      string   `json:"prompt"`
	References  []string `json:"reference_artifact_ids"`
	AspectRatio string   `json:"aspect_ratio"`
	Size        string   `json:"size"`
	Quality     string   `json:"quality"`
	Voice       string   `json:"voice"`
	DurationSec int      `json:"duration_sec"`
}

var voicePattern = regexp.MustCompile("^[A-Za-z0-9._:-]{1,64}$")

func (s *Service) Definition(includeVideo bool) (providers.ToolDefinition, bool) {
	if s == nil || s.Router == nil || s.Store == nil {
		return providers.ToolDefinition{}, false
	}
	var modes []string
	for _, mode := range []string{"image", "image_edit", "audio", "video"} {
		if mode == "video" && !includeVideo {
			continue
		}
		if _, p, err := s.Router.Resolve(mode); err == nil && p != nil {
			modes = append(modes, mode)
		}
	}
	if len(modes) == 0 {
		return providers.ToolDefinition{}, false
	}
	schema, _ := json.Marshal(map[string]any{"type": "object", "additionalProperties": false, "required": []string{"modality", "prompt"}, "properties": map[string]any{
		"modality": map[string]any{"enum": modes}, "prompt": map[string]any{"type": "string", "minLength": 1, "maxLength": 16000},
		"reference_artifact_ids": map[string]any{"type": "array", "maxItems": 4, "uniqueItems": true, "items": map[string]any{"type": "string"}},
		"aspect_ratio":           map[string]any{"type": "string", "maxLength": 16}, "size": map[string]any{"type": "string", "maxLength": 24},
		"quality": map[string]any{"type": "string", "maxLength": 20},
		"voice":   map[string]any{"type": "string", "minLength": 1, "maxLength": 64},
		"duration_sec": map[string]any{"type": "integer", "minimum": 1, "maximum": 120},
	}})
	return providers.ToolDefinition{Name: Name, Description: "Generate an image or standalone narration, edit images from this session, or submit a video. Use the returned markdown_tag to display the artifact. For video use a direct tool call.", Parameters: schema}, true
}
func parse(call providers.ToolCall) (arguments, error) {
	var a arguments
	if call.Name != Name || len(call.Arguments) > 100<<10 || !utf8.ValidString(call.Arguments) {
		return a, api.ErrInvalid
	}
	d := json.NewDecoder(strings.NewReader(call.Arguments))
	d.DisallowUnknownFields()
	if err := d.Decode(&a); err != nil || d.Decode(&struct{}{}) != io.EOF {
		return a, api.ErrInvalid
	}
	if strings.TrimSpace(a.Prompt) == "" || utf8.RuneCountInString(a.Prompt) > 16000 || len(a.References) > 4 || len(a.Size) > 24 || len(a.Quality) > 20 || len(a.AspectRatio) > 16 || len(a.Voice) > 64 || (a.Voice != "" && !voicePattern.MatchString(a.Voice)) {
		return a, api.ErrInvalid
	}
	seen := make(map[string]bool, len(a.References))
	for _, id := range a.References {
		if _, ok := api.ParseArtifactURI("artifact://" + id); !ok || seen[id] {
			return a, api.ErrInvalid
		}
		seen[id] = true
	}
	switch a.Modality {
	case "image", "image_edit":
		if a.DurationSec != 0 || a.Voice != "" || (a.Modality == "image_edit") != (len(a.References) > 0) {
			return a, api.ErrInvalid
		}
	case "audio":
		if len(a.References) > 0 || a.DurationSec < 0 || a.DurationSec > 120 || a.AspectRatio != "" || a.Size != "" {
			return a, api.ErrInvalid
		}
	case "video":
		if a.DurationSec == 0 {
			a.DurationSec = 4
		}
		if a.DurationSec < 1 || a.DurationSec > 120 || a.Size != "" {
			return a, api.ErrInvalid
		}
	default:
		return a, api.ErrInvalid
	}
	return a, nil
}

func (s *Service) request(ctx context.Context, session harness.Session, a arguments, operation string) (mediagen.Request, func(), error) {
	var closers []io.Closer
	closeRefs := func() {
		for _, c := range closers {
			_ = c.Close()
		}
	}
	q := mediagen.Request{Modality: a.Modality, Prompt: a.Prompt, AspectRatio: a.AspectRatio, Size: a.Size, Quality: a.Quality, Voice: a.Voice, DurationSec: a.DurationSec, OperationID: operation}
	if operation == "" || session.ID == "" || session.Owner.Validate() != nil {
		return q, closeRefs, api.ErrInvalid
	}
	remaining := int64(32 << 20)
	for _, id := range a.References {
		ref, body, err := s.Store.OpenReference(ctx, session.Owner, session.ID, id, min(8<<20, remaining))
		if err != nil {
			if errors.Is(err, artifacts.ErrNotFound) {
				return q, closeRefs, fmt.Errorf("%w: reference image unavailable", api.ErrInvalid)
			}
			return q, closeRefs, fmt.Errorf("reference image unavailable: %w", err)
		}
		closers = append(closers, body)
		source := bufio.NewReader(body)
		ext := map[string]string{"image/png": ".png", "image/jpeg": ".jpg", "image/webp": ".webp"}[ref.MIME]
		if ext == "" || !matches("image", ref.MIME, source) {
			return q, closeRefs, api.ErrInvalid
		}
		q.References = append(q.References, mediagen.Reference{Name: id + ext, MIMEType: ref.MIME, Body: source})
		remaining -= ref.Size
	}
	if err := q.Validate(); err != nil {
		return q, closeRefs, err
	}
	if err := pollFence(ctx); err != nil {
		return q, closeRefs, err
	}
	var units int64 = 1
	if a.Modality == "video" {
		units = int64(q.DurationSec)
	}
	if s.Charge != nil {
		if err := s.Charge(ctx, operation, units); err != nil {
			return q, closeRefs, err
		}
	}
	return q, closeRefs, nil
}
func generation(operation string, request any) artifacts.Generation {
	encoded, _ := json.Marshal(request)
	key := sha256.Sum256([]byte(operation))
	hash := sha256.Sum256(encoded)
	return artifacts.Generation{OperationHash: hex.EncodeToString(key[:]), RequestHash: hex.EncodeToString(hash[:])}
}
func (s *Service) Completed(ctx context.Context, session harness.Session, call providers.ToolCall, key string) (json.RawMessage, bool, error) {
	a, err := parse(call)
	if err != nil {
		return nil, false, err
	}
	g := generation(key, a)
	ref, found, err := s.Store.Generated(ctx, session.Owner, session.ID, g)
	if !found || err != nil {
		return nil, false, err
	}
	raw, err := result(a.Modality, ref)
	return raw, true, err
}

func (s *Service) Generate(ctx context.Context, session harness.Session, call providers.ToolCall, operation string) (json.RawMessage, error) {
	a, err := parse(call)
	if err != nil {
		return nil, err
	}
	if a.Modality == "video" {
		return nil, fmt.Errorf("%w: submit video as a direct generate_media call in a durable run", api.ErrInvalid)
	}
	if r, ok, err := s.Completed(ctx, session, call, operation); ok || err != nil {
		if err != nil {
			return nil, fmt.Errorf("%w: %w", api.ErrToolNotDispatched, err)
		}
		return r, nil
	}
	_, provider, err := s.Router.Resolve(a.Modality)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", api.ErrToolNotDispatched, err)
	}
	q, closeRefs, err := s.request(ctx, session, a, operation)
	defer closeRefs()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", api.ErrToolNotDispatched, err)
	}
	var asset mediagen.Asset
	switch a.Modality {
	case "image":
		asset, err = provider.GenerateImage(ctx, q)
	case "image_edit":
		asset, err = provider.EditImage(ctx, q)
	case "audio":
		asset, err = provider.GenerateAudioClip(ctx, q)
	}
	if err != nil {
		return nil, err
	}
	kind := a.Modality
	if kind == "image_edit" {
		kind = "image"
	}
	return s.save(artifacts.WithGeneration(ctx, generation(operation, a)), session, kind, asset)
}

func (s *Service) VideoRoute(ctx context.Context, session harness.Session, call providers.ToolCall) (string, error) {
	a, err := parse(call)
	if err != nil || a.Modality != "video" || session.Owner.Validate() != nil {
		return "", api.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	name, _, err := s.Router.Resolve("video")
	return name, err
}
func (s *Service) StartVideo(ctx context.Context, session harness.Session, call providers.ToolCall, operation, route string) (string, error) {
	a, err := parse(call)
	if err != nil || a.Modality != "video" {
		return "", api.ErrInvalid
	}
	p, err := s.Router.Video(route)
	if err != nil {
		return "", err
	}
	q, closeRefs, err := s.request(ctx, session, a, operation)
	defer closeRefs()
	if err != nil {
		return "", err
	}
	return p.SubmitVideoJob(ctx, q)
}

type fenceKey struct{}

func WithPollFence(ctx context.Context, f func() error) context.Context {
	return context.WithValue(ctx, fenceKey{}, f)
}
func pollFence(ctx context.Context) error {
	if f, ok := ctx.Value(fenceKey{}).(func() error); ok {
		return f()
	}
	return ctx.Err()
}
func (s *Service) PollVideo(ctx context.Context, session harness.Session, route, jobID, operation string) (string, json.RawMessage, error) {
	if session.Owner.Validate() != nil || session.ID == "" || operation == "" {
		return "", nil, api.ErrInvalid
	}
	if err := pollFence(ctx); err != nil {
		return "", nil, err
	}
	g := generation(operation, []string{"video", route, jobID})
	if ref, ok, err := s.Store.Generated(ctx, session.Owner, session.ID, g); err != nil {
		return "", nil, err
	} else if ok {
		raw, err := result("video", ref)
		return "SUCCEEDED", raw, err
	}
	p, err := s.Router.Video(route)
	if err != nil {
		return "", nil, err
	}
	v, err := p.GetVideoJobStatus(ctx, jobID)
	if err != nil {
		return "", nil, err
	}
	if v.State != "SUCCEEDED" {
		if v.Asset != nil && v.Asset.Body != nil {
			_ = v.Asset.Body.Close()
		}
		switch v.State {
		case "PENDING", "FAILED":
			return v.State, nil, nil
		}
		return "", nil, errors.New("invalid video job state")
	}
	if v.Asset == nil {
		return "", nil, errors.New("missing video result")
	}
	if err := pollFence(ctx); err != nil {
		if v.Asset.Body != nil {
			v.Asset.Body.Close()
		}
		return "", nil, err
	}
	raw, err := s.save(artifacts.WithGeneration(ctx, g), session, "video", *v.Asset)
	if err == nil {
		err = pollFence(ctx)
	}
	return v.State, raw, err
}

func matches(kind, mime string, r *bufio.Reader) bool {
	head, err := r.Peek(512)
	if err != nil && err != io.EOF {
		return false
	}
	if len(head) < 8 {
		return false
	}
	switch kind {
	case "image":
		switch mime {
		case "image/png":
			return bytes.HasPrefix(head, []byte("\x89PNG\r\n\x1a\n"))
		case "image/jpeg":
			return bytes.HasPrefix(head, []byte{0xff, 0xd8, 0xff})
		case "image/webp":
			return len(head) >= 16 && string(head[:4]) == "RIFF" && string(head[8:15]) == "WEBPVP8"
		}
	case "audio":
		switch mime {
		case "audio/mpeg":
			return bytes.HasPrefix(head, []byte("ID3")) || head[0] == 0xff && head[1]&0xe0 == 0xe0 && head[1]&6 != 0
		case "audio/wav":
			return len(head) >= 12 && string(head[:4]) == "RIFF" && string(head[8:12]) == "WAVE"
		case "audio/flac":
			return bytes.HasPrefix(head, []byte("fLaC"))
		case "audio/ogg":
			return bytes.HasPrefix(head, []byte("OggS\x00"))
		}
	case "video":
		return mime == "video/mp4" && len(head) >= 16 && string(head[4:8]) == "ftyp"
	}
	return false
}
func (s *Service) save(ctx context.Context, session harness.Session, kind string, asset mediagen.Asset) (json.RawMessage, error) {
	if asset.Body == nil {
		return nil, errors.New("empty provider media body")
	}
	defer asset.Body.Close()
	r := bufio.NewReader(asset.Body)
	if !matches(kind, asset.MIMEType, r) {
		return nil, errors.New("provider media MIME does not match its content")
	}
	var maximum int64 = 32 << 20
	if kind == "video" {
		maximum = 256 << 20
	}
	fenced := artifacts.WithRegistrationFence(ctx, func() error { return pollFence(ctx) })
	ref, err := s.Store.PutReader(fenced, session.Owner, session.ID, asset.MIMEType, r, maximum)
	if err != nil {
		return nil, err
	}
	return result(kind, ref)
}
func result(kind string, ref artifacts.Reference) (json.RawMessage, error) {
	if kind == "image_edit" {
		kind = "image"
	}
	return json.Marshal(map[string]any{"artifact_id": ref.ID, "uri": ref.URI, "mime_type": ref.MIME, "size_bytes": ref.Size, "markdown_tag": fmt.Sprintf("<lamp-media id=\"%s\" kind=\"%s\" />", ref.ID, kind)})
}
