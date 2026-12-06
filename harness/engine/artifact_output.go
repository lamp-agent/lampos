package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store"
)

type artifactEnvelope struct {
	Status         string            `json:"status"`
	URI            string            `json:"artifact_uri"`
	Bytes          int64             `json:"size_bytes"`
	Lines          int64             `json:"line_count"`
	Head           string            `json:"head"`
	Tail           string            `json:"tail"`
	SkillArtifacts map[string]string `json:"skill_artifacts,omitempty"`
}

func (h *DynamicHarness) inline(ctx context.Context, s harness.Session, tool string, raw json.RawMessage) (json.RawMessage, error) {
	return h.inlineWithReceipt(ctx, s, tool, raw, nil)
}

// Only the built-in media service produces these receipts. Never search model
// text or arbitrary tool output for artifact URIs.
func generatedOutput(raw json.RawMessage) string {
	var out struct {
		ID  string `json:"artifact_id"`
		URI string `json:"uri"`
	}
	if json.Unmarshal(raw, &out) == nil {
		if id, ok := api.ParseArtifactURI(out.URI); ok && id == out.ID {
			return id
		}
	}
	return ""
}

func (s *runStep) inlineResult(ctx context.Context, tool string, raw json.RawMessage) (json.RawMessage, error) {
	var id string
	result, err := s.h.inlineWithReceipt(ctx, s.session, tool, raw, &id)
	if err == nil {
		switch tool {
		case "generate_media":
			// Publish the generated object itself even when the receipt is large.
			s.outputArtifact = generatedOutput(raw)
		case "load_skills", "inspect_skill_script", "expose_port":
			// Skill internals and port previews have separate, revocable grants.
		default:
			s.outputArtifact = id
		}
	}
	return result, err
}

func (h *DynamicHarness) inlineWithReceipt(ctx context.Context, s harness.Session, tool string, raw json.RawMessage, artifactID *string) (json.RawMessage, error) {
	data, metadata, err := computerScreenshot(tool, raw)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 && len(raw) <= h.cfg.MaxInlineToolBytes {
		return raw, nil
	}
	if shadow, err := shadowTool(ctx, s, ""); err != nil {
		return nil, err
	} else if shadow {
		// The recorder retains the complete fixture. Never invoke the live
		// object-store adapter or mint an artifact for a simulated response.
		return json.Marshal(struct {
			Status string `json:"status"`
			Bytes  int    `json:"size_bytes"`
		}{"DRILL_RESULT_TRUNCATED", len(raw)})
	}
	var result json.RawMessage
	err = h.chain().Offload(ctx, func(c context.Context) error {
		var err error
		if len(data) == 0 {
			result, err = h.offloadTool(c, s, tool, raw, artifactID)
		} else {
			result, err = h.offloadComputerScreenshot(c, s, data, metadata, artifactID)
		}
		return err
	})
	return result, err
}

func (h *DynamicHarness) offloadTool(ctx context.Context, s harness.Session, tool string, raw json.RawMessage, artifactID *string) (json.RawMessage, error) {
	if h.cfg.Artifacts == nil {
		return nil, fmt.Errorf("large tool result requires an artifact store")
	}
	if tool == "read_artifact" {
		return nil, fmt.Errorf("%w: artifact page exceeds inline budget", api.ErrInvalid)
	}
	mime := "application/json"
	if !json.Valid(raw) {
		mime = "text/plain"
	}
	ref, err := h.cfg.Artifacts.Put(ctx, s.Owner, s.ID, mime, raw)
	if err != nil {
		return nil, fmt.Errorf("persist %s result: %w", tool, err)
	}
	if tool == "computer_browser_snapshot" {
		if preview := browserSnapshotPreview(raw, ref, h.cfg.MaxInlineToolBytes); preview != nil {
			if artifactID != nil {
				*artifactID = ref.ID
			}
			return preview, nil
		}
	}
	var perSkill map[string]string
	if tool == "load_skills" {
		// A batch can outlive only some of its leases. Give each skill an
		// immutable address so the projection can retain active references
		// without exposing the shared artifact or a revoked skill's preview.
		var rows []json.RawMessage
		if json.Unmarshal(raw, &rows) == nil && len(rows) > 1 {
			perSkill = make(map[string]string, len(rows))
			for _, row := range rows {
				var entry struct {
					Name string `json:"skill_name"`
				}
				if json.Unmarshal(row, &entry) != nil || entry.Name == "" {
					continue
				}
				one, err := h.cfg.Artifacts.Put(ctx, s.Owner, s.ID, mime, row)
				if err != nil {
					return nil, fmt.Errorf("store individual skill guidance: %w", err)
				}
				perSkill[entry.Name] = one.URI
			}
		}
	}
	n := min(256, h.cfg.MaxInlineToolBytes/8, len(raw)/2)
	for {
		start, end := n, len(raw)-n
		for start > 0 && start < len(raw) && !utf8.RuneStart(raw[start]) {
			start--
		}
		for end < len(raw) && !utf8.RuneStart(raw[end]) {
			end++
		}
		body, err := json.Marshal(artifactEnvelope{"ARTIFACT", ref.URI, ref.Size, ref.LineCount, string(raw[:start]), string(raw[end:]), perSkill})
		if err != nil {
			return nil, err
		}
		if len(body) <= h.cfg.MaxInlineToolBytes {
			if artifactID != nil {
				*artifactID = ref.ID
			}
			return body, nil
		}
		if n == 0 {
			if len(perSkill) > 0 {
				perSkill = nil
				continue
			}
			return nil, fmt.Errorf("%w: inline limit cannot fit artifact metadata", api.ErrInvalid)
		}
		n /= 2
	}
}

func (h *DynamicHarness) readArtifact(ctx context.Context, s harness.Session, args string) (json.RawMessage, error) {
	var q artifacts.ReadRequest
	if err := parseArgs(args, &q); err != nil {
		return nil, err
	}
	if h.cfg.Artifacts == nil {
		return nil, api.ErrForbidden
	}
	if q.Limit == 0 {
		q.Limit = 2048
	}
	source := specialistArtifactSession(ctx, s, strings.TrimPrefix(q.URI, "artifact://"))
	if source != s.ID && s.AppID != "" {
		parent, err := h.cfg.Store.Get(ctx, s.Owner, source)
		if err != nil {
			return nil, err
		}
		if parent.ID != s.ParentSessionID || parent.Owner != s.Owner || parent.DotID != s.DotID || parent.AppID != s.AppID {
			return nil, api.ErrForbidden
		}
		for _, room := range []harness.Session{s, parent} {
			if err = store.AuthorizeSessionParticipant(ctx, h.cfg.Store, room); err != nil {
				return nil, err
			}
		}
	}
	// Leave room for escaped content and metadata. If a page of highly
	// escaped data or match records grows past the cap, ask for a smaller span.
	for {
		page, err := h.cfg.Artifacts.Read(ctx, s.Owner, source, q)
		if err != nil {
			return nil, err
		}
		raw, err := json.Marshal(page)
		if err != nil {
			return nil, err
		}
		if len(raw) <= h.cfg.MaxInlineToolBytes {
			return raw, nil
		}
		if q.Limit <= 1 {
			return nil, fmt.Errorf("%w: artifact page metadata exceeds inline limit", api.ErrInvalid)
		}
		q.Limit = max(1, q.Limit/2)
	}
}
