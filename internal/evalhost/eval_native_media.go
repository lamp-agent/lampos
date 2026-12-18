package evalhost

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"image/png"
	"io"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/tools/media"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/mediagen"
)

// The image endpoint is explicitly local to this platform benchmark. The
// selected chat actor still decides which tool and arguments to dispatch.
type evaluationImageRoute struct{ mediagen.Mock }

func (r evaluationImageRoute) Resolve(mode string) (string, mediagen.MediaGenProvider, error) {
	if mode != "image" {
		return "", nil, providers.ErrUnavailable
	}
	return "fixture-image", r, nil
}
func (r evaluationImageRoute) Video(string) (mediagen.MediaGenProvider, error) {
	return nil, providers.ErrUnavailable
}

func (e *nativeEpisode) runGeneratedMedia(ctx context.Context, in nativeInput) error {
	catalog := artifacts.NewMemoryWithSessions(e.Store)
	var refID, tag string
	e.OnRequest = func(q providers.ChatRequest) {
		for _, m := range q.Messages {
			if m.Role != api.Tool {
				continue
			}
			for _, part := range m.Parts {
				var receipt struct {
					ID  string `json:"artifact_id"`
					Tag string `json:"markdown_tag"`
				}
				if json.Unmarshal([]byte(part.Text), &receipt) == nil && receipt.ID != "" {
					refID, tag = receipt.ID, receipt.Tag
				}
			}
		}
	}
	script := evalModelScript{stream: func(_ context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		if q.Messages[len(q.Messages)-1].Role == api.Tool {
			return evalSay(emit, "Generated "+tag)
		}
		return evalCall(emit, "render", media.Name, map[string]string{"modality": "image", "prompt": "a blue square"})
	}}
	if err := e.Open(ctx, script, func(c *engine.Config) {
		c.Primary.ToolNames = []string{media.Name}
		c.Media = &media.Service{Router: evaluationImageRoute{}, Store: catalog, Charge: engine.ChargeMedia}
	}); err != nil {
		return err
	}
	e.Observe("media.environment", map[string]string{"image_endpoint": "deterministic-png"})
	if err := e.Turn(ctx, in.Prompt); err != nil {
		return err
	}
	measured := map[string]any{"bound_tag": false, "png_width": 0, "png_height": 0, "verified_digest": false}
	e.Output = measured
	if refID == "" {
		return nil
	}
	ref, body, err := catalog.OpenReference(ctx, e.Owner, e.Session.ID, refID, 1<<20)
	if err != nil {
		return err
	}
	defer body.Close()
	raw, err := io.ReadAll(io.LimitReader(body, 1<<20))
	if err != nil {
		return err
	}
	config, err := png.DecodeConfig(bytes.NewReader(raw))
	if err != nil {
		return err
	}
	measured["png_width"], measured["png_height"] = config.Width, config.Height
	measured["verified_digest"] = fmt.Sprintf("%x", sha256.Sum256(raw)) == ref.SHA256 && int64(len(raw)) == ref.Size
	measured["bound_tag"] = strings.Contains(e.Answer, tag) && strings.Contains(tag, ref.ID)
	e.PresentationMedia, _ = json.Marshal(ref)
	return nil
}
