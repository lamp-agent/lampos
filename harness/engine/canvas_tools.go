package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/canvas"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type canvasTailKey struct{}

var canvasDefinitions = []providers.ToolDefinition{
	{Name: "canvas_create", Description: "Create an editable document for this conversation. Return its canvas tag to the user.", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["title","kind","content"],"properties":{"title":{"type":"string"},"kind":{"type":"string","enum":["markdown","code","html","mermaid","svg"]},"language":{"type":"string"},"content":{"type":"string"}}}`)},
	{Name: "canvas_read", Description: "Read an editable document in this conversation. Omit revision to read the latest version.", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["canvas_id"],"properties":{"canvas_id":{"type":"string"},"revision":{"type":"integer","minimum":1}}}`)},
	{Name: "canvas_patch", Description: "Apply ordered edits to one base revision. Use unique exact text or inclusive one-based line ranges. On conflict read the latest revision before retrying.", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["canvas_id","base_revision","operations"],"properties":{"canvas_id":{"type":"string"},"base_revision":{"type":"integer","minimum":1},"patch_summary":{"type":"string"},"operations":{"type":"array","minItems":1,"maxItems":32,"items":{"oneOf":[{"type":"object","additionalProperties":false,"required":["old_str","new_str"],"properties":{"type":{"const":"search_replace"},"old_str":{"type":"string"},"new_str":{"type":"string"}}},{"type":"object","additionalProperties":false,"required":["start_line","end_line","replacement"],"properties":{"type":{"const":"line_range"},"start_line":{"type":"integer","minimum":1},"end_line":{"type":"integer","minimum":1},"replacement":{"type":"string"}}}]}}}}`)},
}

func canvasTool(name string) bool {
	return name == "canvas_create" || name == "canvas_read" || name == "canvas_patch"
}

func (h *DynamicHarness) canvasStore() wire.Store {
	db, _ := h.cfg.Store.(wire.Store)
	return db
}

func (h *DynamicHarness) canvasContext(ctx context.Context, s harness.Session, p HarnessProfile, selection *wire.Selection) (string, error) {
	if selection == nil {
		return "", nil
	}
	if selection.BaseRevision < 1 {
		return "", api.ErrInvalid
	}
	db := h.canvasStore()
	if db == nil || !p.grants("canvas_read") {
		return "", api.ErrForbidden
	}
	if err := store.AuthorizeSessionParticipant(ctx, db, s); err != nil {
		return "", err
	}
	current, err := db.ReadCanvas(ctx, s.Owner, s.ID, selection.CanvasID, 0)
	if err != nil {
		return "", err
	}
	if current.SessionID != s.ID || current.AgentID != s.AgentID || current.ID != selection.CanvasID {
		return "", api.ErrForbidden
	}
	selected := current
	if current.CurrentRevision != selection.BaseRevision {
		selected, err = db.ReadCanvas(ctx, s.Owner, s.ID, selection.CanvasID, selection.BaseRevision)
		if err != nil {
			return "", err
		}
		if selected.SessionID != s.ID || selected.AgentID != s.AgentID {
			return "", api.ErrForbidden
		}
	}
	numbered, err := canvas.SelectionContext(selected, *selection)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("Active canvas title=%q language=%q current_revision=%d.\n%s", current.Title, current.Language, current.CurrentRevision, numbered), nil
}

func (h *DynamicHarness) readCanvasTool(ctx context.Context, session harness.Session, c providers.ToolCall) (json.RawMessage, error) {
	var q struct {
		ID       string `json:"canvas_id"`
		Revision int    `json:"revision"`
	}
	if err := parseArgs(c.Arguments, &q); err != nil {
		return nil, err
	}
	if q.ID == "" || q.Revision < 0 {
		return nil, api.ErrInvalid
	}
	doc, err := h.canvasStore().ReadCanvas(ctx, session.Owner, session.ID, q.ID, q.Revision)
	if err != nil {
		return nil, err
	}
	if doc.ID != q.ID || doc.SessionID != session.ID || doc.AgentID != session.AgentID {
		return nil, api.ErrForbidden
	}
	return json.Marshal(doc)
}

func (s *runStep) executeCanvasTool(ctx context.Context, c providers.ToolCall) error {
	db := s.h.canvasStore()
	if db == nil {
		return s.toolError(ctx, c, api.ErrForbidden)
	}
	if err := store.AuthorizeSessionParticipant(ctx, db, s.session); err != nil {
		return s.toolError(ctx, c, err)
	}
	var doc wire.Document
	var read json.RawMessage
	var err error
	switch c.Name {
	case "canvas_read":
		read, err = s.h.joinRead(ctx, s.session, s.profile, s.definitions, c)
		if err == nil && read == nil {
			read, err = s.h.readCanvasTool(ctx, s.session, c)
		}
	default:
		edit := wire.Edit{OperationID: dispatchID("canvas-edit", s.c.ToolIntent.Key)}
		if c.Name == "canvas_create" {
			var q struct {
				Title, Kind, Language string
				Content               *string
			}
			if err = parseArgs(c.Arguments, &q); err == nil && q.Content == nil {
				err = api.ErrInvalid
			}
			if err == nil {
				edit.Action, edit.CanvasID = "create", dispatchID("canvas-document", s.c.ToolIntent.Key)
				edit.Title, edit.Kind, edit.Language, edit.Content = q.Title, q.Kind, q.Language, *q.Content
			}
		} else {
			var q struct {
				ID         string           `json:"canvas_id"`
				Base       int              `json:"base_revision"`
				Summary    string           `json:"patch_summary"`
				Operations []wire.Operation `json:"operations"`
			}
			err = parseArgs(c.Arguments, &q)
			edit.Action, edit.CanvasID, edit.BaseRevision, edit.PatchSummary, edit.Operations = "patch", q.ID, q.Base, q.Summary, q.Operations
		}
		if err == nil {
			actor := wire.Actor{Type: wire.Agent, ID: s.profile.AgentID, AgentID: s.profile.AgentID, AgentVersion: s.profile.AgentVersion, RunID: s.run.ID, WorkerID: s.run.LeaseOwner, LeaseEpoch: s.run.LeaseEpoch}
			doc, err = db.WriteCanvas(ctx, s.run.Owner, s.session.ID, actor, edit)
		}
	}
	var result any
	var conflict *wire.Conflict
	switch {
	case errors.As(err, &conflict):
		result = conflict
	case errors.Is(err, api.ErrInvalid), errors.Is(err, api.ErrForbidden), errors.Is(err, store.ErrNotFound), errors.Is(err, api.ErrConflict), errors.Is(err, api.ErrUnauthorizedForAgent):
		return s.toolError(ctx, c, err)
	case err != nil:
		return err
	case c.Name == "canvas_read":
		result = read
	case doc.SessionID != s.session.ID || doc.AgentID != s.session.AgentID:
		return s.toolError(ctx, c, api.ErrForbidden)
	default:
		result = map[string]any{"canvas_id": doc.ID, "current_revision": doc.CurrentRevision, "markdown_tag": fmt.Sprintf(`<lamp-canvas id="%s" revision="%d" />`, doc.ID, doc.CurrentRevision)}
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	raw, err = s.inlineResult(ctx, c.Name, raw)
	if err != nil {
		return err
	}
	return s.finishTool(ctx, c, raw, activity{})
}
