package gateway

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/gateway/interop"
	"github.com/lamp-agent/lampos/harness/store"
)

const (
	interopCanvasPrefix     = "lamp://sessions/"
	interopArtifactPrefix   = "lamp://artifacts/"
	interopMaxResourceBytes = 32 << 20
)

// A resource URI is a locator, never an authorization token. Only accept the
// exact spellings we issue. Artifact IDs do not embed a recoverable session ID.
func interopResourceSession(uri string) (string, error) {
	if value, ok := strings.CutPrefix(uri, interopCanvasPrefix); ok {
		sid, id, found := strings.Cut(value, "/canvases/")
		if found && validCallID(sid) && validCallID(id) {
			return sid, nil
		}
	}
	if id, ok := strings.CutPrefix(uri, interopArtifactPrefix); ok {
		if _, ok = api.ParseArtifactURI("artifact://" + id); ok {
			return "", nil
		}
	}
	return "", api.ErrInvalid
}

func (s *service) interopResources(ctx context.Context, c interop.Caller, q interop.Request) (interop.Reply, error) {
	var out interop.Reply
	if !s.roles.Harness || s.repo == nil || s.runs == nil {
		return out, errWorkbenchUnavailable
	}
	if c.Protocol != "mcp" {
		return out, api.ErrForbidden
	}
	sid := q.SessionID
	switch q.Action {
	case interop.Read:
		target, err := interopResourceSession(q.URI)
		if err != nil {
			return out, err
		}
		if target == "" && s.db != nil {
			// Locate even an older artifact by its primary key. Restrict the
			// lookup to the caller's completed bindings before probing a room.
			id := strings.TrimPrefix(q.URI, interopArtifactPrefix)
			err = s.db.QueryRowContext(ctx, `SELECT a.session_id::text FROM artifacts a
				WHERE a.id=$1 AND EXISTS (SELECT 1 FROM interop_tasks t
				WHERE t.session_id=a.session_id AND t.scope_key=$2 AND t.run_id IS NOT NULL)`,
				id, c.Key()).Scan(&target)
			if errors.Is(err, sql.ErrNoRows) {
				return out, fs.ErrNotExist
			}
			if err != nil {
				return out, err
			}
		}
		if target != "" {
			if sid != "" && sid != target {
				return out, fs.ErrNotExist
			}
			sid = target
		}
	case interop.List:
		if q.URI != "" {
			return out, api.ErrInvalid
		}
	default:
		return out, api.ErrInvalid
	}
	var sessions []string
	if sid != "" {
		if !validCallID(sid) {
			return out, api.ErrInvalid
		}
		if err := s.interopSession(ctx, c, sid); err != nil {
			return out, err
		}
		sessions = []string{sid}
	} else {
		var err error
		sessions, err = s.interopSessions(ctx, c, store.MaxPageSize)
		if err != nil {
			return out, err
		}
	}
	for _, id := range sessions {
		if _, err := s.interopRoom(ctx, c, id); err != nil {
			// A previously bound room may have been archived, or an app participant
			// may no longer be a member. Neither should hide unrelated active rooms.
			if sid == "" && interopResourceHidden(err) {
				continue
			}
			return interop.Reply{}, err
		}
		resources, err := s.interopRoomResources(ctx, c, id, "", q.URI, store.MaxPageSize-len(out.Resources))
		if err != nil {
			return interop.Reply{}, err
		}
		out.Resources = append(out.Resources, resources...)
		if len(out.Resources) == store.MaxPageSize || q.Action == interop.Read && len(out.Resources) > 0 {
			break
		}
	}
	if q.Action == interop.Read && len(out.Resources) == 0 {
		return out, fs.ErrNotExist
	}
	return out, nil
}

func interopResourceHidden(err error) bool {
	return errors.Is(err, api.ErrForbidden) || errors.Is(err, api.ErrUnauthorizedForAgent) || errors.Is(err, store.ErrNotFound) || errors.Is(err, fs.ErrNotExist)
}

// Task replies contain only metadata. The task's own durable run, not the
// current session head or an assistant message, identifies the output set.
func (s *service) interopOutputs(ctx context.Context, c interop.Caller, task interop.Task) ([]interop.Resource, error) {
	if !s.roles.Harness || s.repo == nil || s.runs == nil {
		return nil, errWorkbenchUnavailable
	}
	if !validCallID(task.RunID) || !validCallID(task.SessionID) {
		return nil, api.ErrInvalid
	}
	run, err := s.runs.GetRun(ctx, c.Owner, task.RunID)
	if err != nil {
		return nil, err
	}
	if run.SessionID != task.SessionID || run.ID != task.RunID || run.Owner != c.Owner {
		return nil, fs.ErrNotExist
	}
	if _, err = s.interopRunRoom(ctx, c, run); err != nil {
		return nil, err
	}
	if run.Status != store.RunCompleted {
		return nil, nil
	}
	return s.interopRoomResources(ctx, c, task.SessionID, run.ID, "", store.MaxPageSize)
}

// The stream contains non-canonical progress and may outlive a rewind.
// Recheck visibility in the canonical history or canvas store before serving.
func (s *service) interopRoomResources(ctx context.Context, c interop.Caller, sid, runID, uri string, limit int) ([]interop.Resource, error) {
	var out []interop.Resource
	seen := make(map[string]bool)
	actors := make(map[string]bool)
	journal, ok := s.runs.(store.TaskJournal)
	if !ok {
		return nil, errWorkbenchUnavailable
	}
	var after uint64
	for {
		page, err := journal.ListTaskJournal(ctx, c.Owner, store.TaskJournalQuery{
			SessionID: sid, RunID: runID, Resources: true, After: after, Limit: store.MaxPageSize,
		})
		if err != nil {
			return nil, err
		}
		for _, ev := range page {
			if ev.Seq <= after {
				return nil, api.ErrConflict
			}
			after = ev.Seq
			if runID != "" && ev.RunID != runID {
				continue
			}
			var ref struct {
				SessionID  string `json:"session_id"`
				CanvasID   string `json:"canvas_id"`
				Revision   int    `json:"current_revision"`
				ArtifactID string `json:"output_artifact"`
				EventID    string `json:"event_id"`
				Seq        uint64 `json:"output_seq"`
			}
			var locator string
			switch ev.Type {
			case "agent.canvas.created":
				if json.Unmarshal(ev.Data, &ref) != nil || !validCallID(ref.CanvasID) || ref.Revision < 1 {
					continue
				}
				locator = interopCanvasPrefix + sid + "/canvases/" + ref.CanvasID
			case "tool.result":
				if ev.RunID == "" || json.Unmarshal(ev.Data, &ref) != nil || !validCallID(ref.EventID) || ref.Seq == 0 {
					continue
				}
				if _, ok := api.ParseArtifactURI("artifact://" + ref.ArtifactID); !ok {
					continue
				}
				locator = interopArtifactPrefix + ref.ArtifactID
			default:
				continue
			}
			if ref.SessionID != sid || seen[locator] || uri != "" && uri != locator {
				continue
			}
			if c.AppID != "" && runID == "" {
				// Room membership permits collaboration, but another actor's task
				// must not become an output of this caller's MCP connection.
				if ev.RunID == "" {
					continue
				}
				allowed, checked := actors[ev.RunID]
				if !checked {
					run, err := s.runs.GetRun(ctx, c.Owner, ev.RunID)
					if err != nil && !interopResourceHidden(err) {
						return nil, err
					}
					allowed = err == nil && run.SessionID == sid && run.Owner == c.Owner && run.InitiatedBy(api.Participant{ActorID: c.ActorID, ActorType: c.ActorType})
					actors[ev.RunID] = allowed
				}
				if !allowed {
					continue
				}
			}
			resource := interop.Resource{URI: locator, SessionID: sid}
			if ev.Type == "agent.canvas.created" {
				rev := 0 // MCP presents the current co-edited document.
				if runID != "" {
					rev = ref.Revision
				}
				err = s.interopCanvas(ctx, c, &resource, ref.CanvasID, rev, uri != "")
			} else {
				err = s.interopOutputVisible(ctx, c.Owner, sid, ref.EventID, ref.Seq)
				if err == nil {
					err = s.interopArtifact(ctx, c, &resource, ref.ArtifactID, uri != "")
				}
				// A large read can span multiple object-store requests. A
				// rewind may have removed its originating event meanwhile.
				if err == nil && uri != "" {
					err = s.interopOutputVisible(ctx, c.Owner, sid, ref.EventID, ref.Seq)
				}
			}
			if interopResourceHidden(err) {
				continue
			}
			if err != nil {
				return nil, err
			}
			seen[locator] = true
			out = append(out, resource)
			if uri != "" || len(out) >= limit {
				return out, nil
			}
		}
		if len(page) < store.MaxPageSize {
			return out, nil
		}
	}
}

func (s *service) interopOutputVisible(ctx context.Context, owner api.Scope, sid, eventID string, seq uint64) error {
	events, err := s.repo.History(ctx, owner, sid, seq-1, 1)
	if err != nil {
		return err
	}
	if len(events) != 1 || events[0].ID != eventID || events[0].Seq != seq ||
		events[0].Role != api.Tool || events[0].Modality != api.ToolUse || events[0].SourceSessionID != "" {
		return fs.ErrNotExist
	}
	return nil
}

func (s *service) interopCanvas(ctx context.Context, c interop.Caller, r *interop.Resource, id string, revision int, read bool) error {
	db, ok := s.repo.(canvas.Store)
	if !ok {
		return errWorkbenchUnavailable
	}
	doc, err := db.ReadCanvas(ctx, c.Owner, r.SessionID, id, revision)
	if err != nil {
		return err
	}
	if doc.ID != id || doc.AgentID != c.AgentID || doc.SessionID != r.SessionID || revision > 0 && doc.CurrentRevision != revision {
		return api.ErrForbidden
	}
	r.Name = doc.Title
	switch doc.Kind {
	case "markdown":
		r.MIME = "text/markdown"
	case "html":
		r.MIME = "text/html"
	case "svg":
		r.MIME = "image/svg+xml"
	case "mermaid":
		r.MIME = "text/vnd.mermaid"
	case "code":
		r.MIME = map[string]string{"json": "application/json", "javascript": "text/javascript", "css": "text/css", "xml": "application/xml", "html": "text/html"}[strings.ToLower(doc.Language)]
		if r.MIME == "" {
			r.MIME = "text/plain"
		}
	default:
		return api.ErrForbidden
	}
	if read {
		r.Data = []byte(doc.Content)
	}
	return nil
}

func (s *service) interopArtifact(ctx context.Context, c interop.Caller, r *interop.Resource, id string, read bool) error {
	q := resourceQuery{artifactScope: artifactScope{Owner: c.Owner, Session: r.SessionID, ActorID: c.ActorID, ActorType: c.ActorType}, Action: "metadata", ID: id}
	reply, err := s.localAgentResource(ctx, q)
	if err != nil {
		return err
	}
	ref := reply.Reference
	if ref.ID != id || ref.URI != "artifact://"+id || ref.Size < 0 || ref.MIME == "" {
		return api.ErrForbidden
	}
	r.Name, r.MIME = id, ref.MIME
	if !read {
		return nil
	}
	if ref.Size > interopMaxResourceBytes {
		return api.ErrQuotaExceeded
	}
	raw := make([]byte, ref.Size)
	reader := resourceReader{s: s, ctx: ctx, q: q, size: ref.Size}
	if _, err = reader.ReadAt(raw, 0); err != nil {
		return err
	}
	digest := sha256.Sum256(raw)
	if hex.EncodeToString(digest[:]) != ref.SHA256 {
		return api.ErrConflict
	}
	r.Data = raw
	return nil
}
