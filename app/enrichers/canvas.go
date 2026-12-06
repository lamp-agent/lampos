package enrichers

import (
	"context"
	"errors"
	"net/url"
	"strconv"

	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/app/stream"
)

type CanvasEnricher struct{ gateway gateway }

func (c CanvasEnricher) Enrich(ctx context.Context, t stream.ParsedTag, s SessionContext) (*UICardPayload, error) {
	if !safeID.MatchString(t.ID) || t.Revision < 1 {
		return nil, errors.New("invalid canvas reference")
	}
	path := "canvases/" + url.PathEscape(t.ID) + "?session_id=" + url.QueryEscape(s.SessionID)
	read := func(suffix string) (canvas.Document, error) {
		var doc canvas.Document
		// JSON escaping can expand one byte into a six-byte Unicode escape.
		if err := c.gateway.getLimit(ctx, s, "/v1/agent-api/"+path+suffix, &doc, 6*canvas.MaxContent+32<<10); err != nil {
			return doc, err
		}
		if doc.ID != t.ID || doc.SessionID != s.SessionID || doc.CurrentRevision < 1 || len(doc.Content) > canvas.MaxContent {
			return doc, errors.New("unexpected canvas document")
		}
		switch doc.Kind {
		case "markdown", "code", "html", "mermaid", "svg":
		default:
			return doc, errors.New("unsupported canvas kind")
		}
		return doc, nil
	}
	current, err := read("")
	if err != nil {
		return nil, err
	}
	if current.CurrentRevision < t.Revision {
		return nil, errors.New("unavailable canvas revision")
	}
	suffix := "&revision=" + strconv.Itoa(t.Revision)
	initial := current
	if current.CurrentRevision != t.Revision {
		initial, err = read(suffix)
		if err != nil || initial.CurrentRevision != t.Revision {
			return nil, errors.New("unavailable canvas revision")
		}
	}
	// The journal is replayable. Only the scoped path is durable; actual document
	// bytes are served under the viewer's credentials each time an editor opens.
	return &UICardPayload{"canvas", map[string]any{"canvas_id": initial.ID, "session_id": s.SessionID, "revision": initial.CurrentRevision,
		"current_revision": current.CurrentRevision, "kind": initial.Kind, "language": safeText(initial.Language), "title": safeText(initial.Title),
		"size_bytes": len(initial.Content), "access_path": "/bff/v1/" + path + suffix}}, nil
}
