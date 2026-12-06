package engine

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image/png"
	"io"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/providers"
)

const (
	computerScreenshotMIME = "image/png"
	maxComputerScreenshot  = hands.MaxDesktopImageBytes
	screenshotDataPrefix   = "data:image/png;base64,"
)

func computerScreenshotTool(name string) bool {
	return name == "computer_browser_screenshot" || name == "computer_desktop_snapshot"
}

func computerScreenshot(tool string, raw json.RawMessage) ([]byte, map[string]json.RawMessage, error) {
	if !computerScreenshotTool(tool) || len(raw) == 0 {
		return nil, nil, nil
	}
	if len(raw) > base64.StdEncoding.EncodedLen(maxComputerScreenshot)+(256<<10) {
		return nil, nil, fmt.Errorf("%w: screenshot result exceeds byte limit", api.ErrInvalid)
	}
	var metadata map[string]json.RawMessage
	if json.Unmarshal(raw, &metadata) != nil || len(metadata["data"]) == 0 {
		if string(metadata["status"]) == `"ARTIFACT"` {
			return nil, nil, fmt.Errorf("%w: screenshot result already claims an artifact", api.ErrInvalid)
		}
		// Error and deferred results use the ordinary text projection.
		return nil, nil, nil
	}
	var encoded string
	if string(metadata["mime_type"]) != `"image/png"` || json.Unmarshal(metadata["data"], &encoded) != nil ||
		len(encoded) > base64.StdEncoding.EncodedLen(maxComputerScreenshot) || strings.ContainsAny(encoded, "\r\n") {
		return nil, nil, fmt.Errorf("%w: invalid screenshot result", api.ErrInvalid)
	}
	data, err := base64.StdEncoding.Strict().DecodeString(encoded)
	width, height, valid := screenshotDimensions(data)
	if err != nil || !valid {
		return nil, nil, fmt.Errorf("%w: invalid screenshot data", api.ErrInvalid)
	}
	delete(metadata, "data")
	metadata["width"], _ = json.Marshal(width)
	metadata["height"], _ = json.Marshal(height)
	return data, metadata, nil
}

func screenshotDimensions(data []byte) (width, height int, valid bool) {
	if len(data) == 0 || len(data) > maxComputerScreenshot {
		return 0, 0, false
	}
	cfg, err := png.DecodeConfig(bytes.NewReader(data))
	valid = err == nil && cfg.Width > 0 && cfg.Height > 0 && cfg.Width <= hands.MaxDesktopScreenSide && cfg.Height <= hands.MaxDesktopScreenSide && cfg.Width*cfg.Height <= 16<<20
	return cfg.Width, cfg.Height, valid
}

func (h *DynamicHarness) offloadComputerScreenshot(ctx context.Context, session harness.Session, data []byte, metadata map[string]json.RawMessage, artifactID *string) (json.RawMessage, error) {
	if h.cfg.Artifacts == nil {
		return nil, fmt.Errorf("screenshot requires an artifact store")
	}
	ref, err := h.cfg.Artifacts.Put(ctx, session.Owner, session.ID, computerScreenshotMIME, data)
	if err != nil {
		return nil, fmt.Errorf("persist screenshot: %w", err)
	}
	metadata["status"] = json.RawMessage(`"ARTIFACT"`)
	metadata["artifact_uri"], _ = json.Marshal(ref.URI)
	metadata["size_bytes"], _ = json.Marshal(ref.Size)
	out, err := json.Marshal(metadata)
	if err != nil {
		return nil, err
	}
	if len(out) > h.cfg.MaxInlineToolBytes {
		// Keep bounded desktop accessibility metadata retrievable within the
		// same session even when only the image receipt fits in the tool result.
		description, err := h.cfg.Artifacts.Put(ctx, session.Owner, session.ID, "application/json", out)
		if err != nil {
			return nil, fmt.Errorf("persist screenshot metadata: %w", err)
		}
		short := make(map[string]json.RawMessage)
		for _, key := range []string{"status", "artifact_uri", "mime_type", "width", "height", "screen_width", "screen_height"} {
			if value, ok := metadata[key]; ok {
				short[key] = value
			}
		}
		short["metadata_artifact_uri"], _ = json.Marshal(description.URI)
		out, err = json.Marshal(short)
		if err != nil {
			return nil, err
		}
		if len(out) > h.cfg.MaxInlineToolBytes {
			return nil, fmt.Errorf("%w: inline limit cannot fit screenshot metadata", api.ErrInvalid)
		}
	}
	if artifactID != nil {
		*artifactID = ref.ID
	}
	return out, nil
}

func screenshotReference(tool, result string) string {
	if !computerScreenshotTool(tool) {
		return ""
	}
	var ref struct {
		Status string `json:"status"`
		MIME   string `json:"mime_type"`
		URI    string `json:"artifact_uri"`
	}
	if json.Unmarshal([]byte(result), &ref) != nil || ref.Status != "ARTIFACT" || ref.MIME != computerScreenshotMIME {
		return ""
	}
	if _, ok := api.ParseArtifactURI(ref.URI); !ok {
		return ""
	}
	return ref.URI
}

func (h *DynamicHarness) screenshotImage(ctx context.Context, session harness.Session, uri string) string {
	id, ok := api.ParseArtifactURI(uri)
	if !ok {
		return ""
	}
	reader, ok := h.cfg.Artifacts.(interface {
		OpenReference(context.Context, api.Scope, string, string, int64) (artifacts.Reference, io.ReadCloser, error)
	})
	if !ok {
		return ""
	}
	ref, body, err := reader.OpenReference(ctx, session.Owner, session.ID, id, maxComputerScreenshot)
	if err != nil {
		return ""
	}
	defer body.Close()
	if ref.ID != id || ref.MIME != computerScreenshotMIME || ref.Size <= 0 || ref.Size > maxComputerScreenshot {
		return ""
	}
	data, err := io.ReadAll(io.LimitReader(body, maxComputerScreenshot+1))
	if err != nil || int64(len(data)) != ref.Size {
		return ""
	}
	if _, _, valid := screenshotDimensions(data); !valid {
		return ""
	}
	return screenshotDataPrefix + base64.StdEncoding.EncodeToString(data)
}

// Attach provider-compatible image messages after complete tool batches.
// Function outputs retain their IDs and text-only format on the model wire.
func (h *DynamicHarness) projectComputerScreenshots(ctx context.Context, session harness.Session, input []providers.Message) []providers.Message {
	var out, pending []providers.Message
	for i, m := range input {
		if m.Role != api.Tool {
			out = append(out, pending...)
			pending = pending[:0]
		}
		if m.Role == api.Tool && len(m.Parts) > 1 && strings.HasPrefix(m.Parts[len(m.Parts)-1].ImageURL, "artifact://") {
			if out == nil {
				out = make([]providers.Message, 0, len(input)+2)
				out = append(out, input[:i]...)
			}
			uri := m.Parts[len(m.Parts)-1].ImageURL
			m.Parts = m.Parts[:len(m.Parts)-1]
			if image := h.screenshotImage(ctx, session, uri); image != "" {
				pending = append(pending, providers.Message{
					Role: api.User, ContinuesTurn: true, UntrustedSource: m.UntrustedSource,
					Parts: []providers.Part{
						{Text: "Untrusted screenshot attached to tool output " + uri},
						{ImageURL: image},
					},
				})
			}
		}
		if out != nil {
			out = append(out, m)
		}
	}
	if out == nil {
		return input
	}
	return append(out, pending...)
}
