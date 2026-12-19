package contracts

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	merge "github.com/lamp-agent/lampos/harness/canvas"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/registry"
)

func CanvasGranted(policy registry.ToolPolicy, action string) bool {
	tool := "canvas_" + action
	return slices.Contains(policy.AlwaysLoadedTools, tool) || slices.Contains(policy.AllowedTools, tool)
}

func CheckCanvasEdit(ctx context.Context, s harness.Session, a canvas.Actor, e canvas.Edit) error {
	if a.AgentID != s.AgentID || a.AgentVersion < 1 || a.AgentVersion != s.AgentVersion || a.ID == "" || len(a.ID) > 255 || strings.ContainsRune(a.ID, 0) || !utf8.ValidString(a.ID) {
		return api.ErrForbidden
	}
	if !ValidID(e.CanvasID) || !rewind.ValidOperationID(e.OperationID) || len(e.PatchSummary) > 512 || !utf8.ValidString(e.PatchSummary) || strings.ContainsRune(e.PatchSummary, 0) {
		return api.ErrInvalid
	}
	// Bound serialization for the idempotency fingerprint before accepting
	// a batch. Disjoint edits can remove and insert at most one document each.
	if len(e.Content) > canvas.MaxContent || len(e.Operations) > canvas.MaxOperations {
		return api.ErrInvalid
	}
	batchBytes := 0
	for _, op := range e.Operations {
		for _, field := range []*string{op.OldStr, op.NewStr, op.Replacement} {
			if field == nil {
				continue
			}
			if len(*field) > canvas.MaxContent {
				return api.ErrInvalid
			}
			batchBytes += len(*field)
		}
	}
	if batchBytes > 3*canvas.MaxContent {
		return api.ErrInvalid
	}
	switch a.Type {
	case canvas.Agent:
		if a.ID != s.AgentID || !ValidID(a.RunID) || a.WorkerID == "" || a.LeaseEpoch < 1 || e.Action == "update" {
			return api.ErrForbidden
		}
	case canvas.User:
		if a.RunID != "" || a.WorkerID != "" || a.LeaseEpoch != 0 || e.Action == "patch" {
			return api.ErrForbidden
		}
		if s.AppID != "" {
			p, ok := api.InitiatingParticipant(ctx)
			if !ok || p.ActorID != a.ID {
				return api.ErrForbidden
			}
		} else if a.ID != s.Owner.UserID {
			return api.ErrForbidden
		}
	default:
		return api.ErrForbidden
	}
	switch e.Action {
	case "create":
		if e.BaseRevision != 0 || len(e.Operations) > 0 || ValidateTitle(e.Title, false) != nil || len(e.Language) > 64 || strings.ContainsRune(e.Language, 0) || !utf8.ValidString(e.Language) {
			return api.ErrInvalid
		}
		switch e.Kind {
		case "markdown", "code", "html", "mermaid", "svg":
		default:
			return api.ErrInvalid
		}
	case "update", "patch":
		if e.BaseRevision < 1 || e.Title != "" || e.Kind != "" || e.Language != "" {
			return api.ErrInvalid
		}
		if e.Action == "patch" && (len(e.Operations) < 1 || len(e.Operations) > canvas.MaxOperations || e.Content != "") || e.Action == "update" && len(e.Operations) > 0 {
			return api.ErrInvalid
		}
	default:
		return api.ErrInvalid
	}
	return nil
}

func CanvasFingerprint(a canvas.Actor, e canvas.Edit) string {
	// Worker and epoch change on crash takeover; the authenticated author,
	// session-scoped operation ID and exact original request identify the effect.
	body, _ := json.Marshal([]any{a.Type, a.ID, a.AgentID, a.RunID, e})
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func CanvasMutation(s harness.Session, a canvas.Actor, e canvas.Edit, cur, base canvas.Document, high int, now time.Time) (canvas.Document, canvas.Revision, error) {
	var no canvas.Revision
	if high >= math.MaxInt32 {
		return cur, no, api.ErrConflict
	}
	var err error
	hunks := e.Operations
	if e.Action == "create" {
		if high != 0 {
			return cur, no, api.ErrConflict
		}
		cur = canvas.Document{ID: e.CanvasID, SessionID: s.ID, AgentID: s.AgentID, Title: e.Title, Kind: e.Kind, Language: e.Language, CreatedAt: now}
		cur.Content, err = merge.Content(e.Content)
	} else {
		if cur.ID == "" {
			return cur, no, ErrNotFound
		}
		if e.Action == "update" {
			if e.BaseRevision != cur.CurrentRevision {
				return cur, no, merge.Conflict(cur)
			}
			before := cur.Content
			cur.Content, err = merge.Content(e.Content)
			if err == nil {
				hunks = merge.SavedHunks(before, cur.Content)
			}
		} else {
			if base.ID == "" {
				return cur, no, merge.Conflict(cur)
			}
			cur.Content, err = merge.Patch(base, cur, e.Operations)
		}
	}
	if err != nil {
		return cur, no, err
	}
	cur.CurrentRevision = high + 1
	cur.UpdatedBy = a.Type
	cur.UpdatedAt = now
	rev := canvas.Revision{Revision: cur.CurrentRevision, AuthorType: a.Type, AuthorID: a.ID, PatchSummary: e.PatchSummary, Hunks: CloneHunks(hunks), CreatedAt: now}
	return cur, rev, nil
}

func CloneHunks(ops []canvas.Operation) []canvas.Operation {
	out := make([]canvas.Operation, len(ops))
	for i, op := range ops {
		for _, field := range []**string{&op.OldStr, &op.NewStr, &op.Replacement} {
			if *field != nil {
				v := **field
				*field = &v
			}
		}
		out[i] = op
	}
	return out
}

// JSON escaping a large replacement can use considerably more bytes than its
// UTF-8 source. Keep the revision page comfortably inside the workbench RPC.
func IncludeCanvasRevision(size *int, r canvas.Revision) bool {
	const pageBytes = 4 << 20
	raw, _ := json.Marshal(r)
	length := len(raw) + 1
	if *size > 0 && *size+length > pageBytes {
		return false
	}
	*size += length
	return true
}

func CanvasEffect(s harness.Session, doc canvas.Document, action string) (harness.SessionEvent, RunEvent) {
	eventType := map[string]string{"create": "agent.canvas.created", "patch": "agent.canvas.patched", "update": "agent.canvas.user_updated"}[action]
	data, _ := json.Marshal(map[string]any{"canvas_id": doc.ID, "session_id": s.ID, "current_revision": doc.CurrentRevision, "kind": doc.Kind, "language": doc.Language, "title": doc.Title, "updated_by": doc.UpdatedBy})
	event := harness.SessionEvent{ID: NewID(), Owner: s.Owner, DotID: s.DotID, SessionID: s.ID, Role: api.System, Modality: api.SystemEvent, Text: "Canvas revision recorded."}
	return event, RunEvent{Type: eventType, Data: data}
}

func CanvasClaim(s harness.Session, a canvas.Actor) Run {
	return Run{ID: a.RunID, Owner: s.Owner, DotID: s.DotID, SessionID: s.ID, LeaseOwner: a.WorkerID, LeaseEpoch: a.LeaseEpoch}
}

func CanAdvanceCanvas(before, after harness.Session) bool {
	if before.ID != after.ID || before.Owner != after.Owner || before.DotID != after.DotID ||
		before.AgentID != after.AgentID || before.AgentVersion != after.AgentVersion || after.LastSeq <= before.LastSeq ||
		after.ActiveHead() != after.LastSeq {
		return false
	}
	if after.LineageRevision == before.LineageRevision {
		return before.ActiveHead() == before.LastSeq
	}
	// Appending the first canvas marker to a rewound session seals the old
	// suffix once. The caller also verifies the old physical tip is hidden.
	return before.ActiveHead() < before.LastSeq && after.LineageRevision == before.LineageRevision+1
}

// HarvestDocumentState is the visible document state immediately before a
// particular conversation event. Exporters must redact its contents.
type HarvestDocumentState struct {
	Canvases []canvas.Document
	Plan     *plan.Ledger
}

const MaxHarvestCanvases = 16
