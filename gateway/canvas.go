package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

type canvasRequest struct {
	ID       string
	Revision int
	Content  *string
}

type canvasReply struct {
	Document  *wire.Document  `json:"document,omitempty"`
	Revisions []wire.Revision `json:"revisions,omitempty"`
	Conflict  *wire.Conflict  `json:"conflict,omitempty"`
}

func (s *service) mountCanvas(m *http.ServeMux) {
	const path = "/canvases/{canvas_id}"
	for route, action := range map[string]string{"GET " + agentAPIPrefix + path: "canvas.read", "PUT " + agentAPIPrefix + path: "canvas.update", "GET " + agentAPIPrefix + path + "/revisions": "canvas.history"} {
		m.HandleFunc(route, s.authenticated(func(w http.ResponseWriter, r *http.Request, o api.Scope) { s.canvasHTTP(w, r, o, action) }))
	}
}

func positiveRevision(value string) (int, error) {
	n, err := strconv.ParseUint(value, 10, 31)
	if err != nil || n == 0 || strconv.FormatUint(n, 10) != value {
		return 0, api.ErrInvalid
	}
	return int(n), nil
}

func (s *service) canvasHTTP(w http.ResponseWriter, r *http.Request, o api.Scope, action string) {
	values := r.URL.Query()
	sid, id := values.Get("session_id"), r.PathValue("canvas_id")
	if !validCallID(sid) || !validCallID(id) || len(values["session_id"]) != 1 {
		workbenchError(w, api.ErrInvalid)
		return
	}
	req := canvasRequest{ID: id}
	q := workbenchRequest{Owner: o, ID: sid, Action: action, Canvas: &req}
	var err error
	switch action {
	case "canvas.read", "canvas.history":
		key := "revision"
		if action == "canvas.history" {
			key = "before"
			q.Limit, err = pageSize(r)
		}
		if vs, ok := values[key]; ok {
			if len(vs) != 1 {
				err = api.ErrInvalid
			} else if err == nil {
				req.Revision, err = positiveRevision(vs[0])
			}
		}
	case "canvas.update":
		var body struct {
			Expected *int    `json:"expected_revision"`
			Content  *string `json:"content"`
		}
		if decodeCallJSON(http.MaxBytesReader(w, r.Body, 1<<20), &body) != nil || body.Content == nil || len(*body.Content) > wire.MaxContent {
			err = api.ErrInvalid
			break
		}
		req.Content = body.Content
		if body.Expected != nil {
			req.Revision = *body.Expected
			if req.Revision < 1 {
				err = api.ErrInvalid
				break
			}
		}
		if tags := r.Header.Values("If-Match"); len(tags) > 0 {
			if len(tags) != 1 || len(tags[0]) < 3 || tags[0][0] != '"' || tags[0][len(tags[0])-1] != '"' {
				err = api.ErrInvalid
				break
			}
			n, e := positiveRevision(tags[0][1 : len(tags[0])-1])
			if e != nil || req.Revision != 0 && req.Revision != n {
				err = api.ErrInvalid
				break
			}
			req.Revision = n
		}
		if req.Revision < 1 {
			err = api.ErrInvalid
			break
		}
		key := r.Header.Get("Idempotency-Key")
		if len(r.Header.Values("Idempotency-Key")) > 1 || !validOperationID(key) {
			err = api.ErrInvalid
			break
		}
		if key == "" {
			key = fmt.Sprintf("%d:%x", req.Revision, sha256.Sum256([]byte(*req.Content)))
		}
		q.OperationID = fmt.Sprintf("%x", sha256.Sum256([]byte("canvas-update/"+sid+"/"+id+"/"+key)))
	}
	if err != nil {
		workbenchError(w, err)
		return
	}
	out, err := s.workbench(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	w.Header().Set("Cache-Control", "private, no-store")
	if out.Canvas == nil {
		workbenchError(w, errWorkbenchUnavailable)
		return
	}
	if out.Canvas.Conflict != nil {
		writeJSON(w, http.StatusConflict, out.Canvas.Conflict)
		return
	}
	if action == "canvas.history" {
		if out.Canvas.Revisions == nil {
			out.Canvas.Revisions = []wire.Revision{}
		}
		page := map[string]any{"revisions": out.Canvas.Revisions}
		if n := len(out.Canvas.Revisions); n > 0 && out.Canvas.Revisions[n-1].Revision > 1 {
			page["next_before"] = out.Canvas.Revisions[n-1].Revision
		}
		writeJSON(w, http.StatusOK, page)
		return
	}
	d := out.Canvas.Document
	if d == nil || d.ID != id || d.SessionID != sid {
		workbenchError(w, api.ErrForbidden)
		return
	}
	w.Header().Set("ETag", fmt.Sprintf(`"%d"`, d.CurrentRevision))
	writeJSON(w, 200, d)
}

func (s *service) canvasAuthority(ctx context.Context, q workbenchRequest) (context.Context, wire.Store, harness.Session, error) {
	db, ok := s.repo.(wire.Store)
	if !ok {
		return ctx, nil, harness.Session{}, errWorkbenchUnavailable
	}
	session, err := s.repo.Get(ctx, q.Owner, q.ID)
	if err != nil {
		return ctx, nil, session, err
	}
	if session.Owner != q.Owner || session.ID != q.ID {
		return ctx, nil, session, api.ErrForbidden
	}
	if session.AppID != "" {
		if q.ActorType != "" && q.ActorType != "HUMAN" && q.ActorType != "AGENT" && q.ActorType != "SYSTEM" {
			return ctx, nil, session, api.ErrForbidden
		}
		ctx = api.WithInitiatingParticipant(ctx, api.Participant{ActorID: q.ActorID, ActorType: q.ActorType})
	}
	if err = s.authorizeAppAgent(ctx, q.Owner, session.AgentID); err != nil {
		return ctx, nil, session, err
	}
	if err = store.AuthorizeSessionParticipant(ctx, db, session); err != nil {
		return ctx, nil, session, err
	}
	return ctx, db, session, nil
}

func (s *service) localCanvas(ctx context.Context, q workbenchRequest) (out workbenchReply, err error) {
	req := q.Canvas
	if req == nil || !validCallID(req.ID) || req.Revision < 0 {
		return out, api.ErrInvalid
	}
	ctx, db, session, err := s.canvasAuthority(ctx, q)
	if err != nil {
		return out, err
	}
	reply := &canvasReply{}
	var doc wire.Document
	switch q.Action {
	case "canvas.read":
		doc, err = db.ReadCanvas(ctx, q.Owner, q.ID, req.ID, req.Revision)
	case "canvas.history":
		reply.Revisions, err = db.CanvasHistory(ctx, q.Owner, q.ID, req.ID, req.Revision, q.Limit)
	case "canvas.update":
		if req.Content == nil || req.Revision < 1 {
			return out, api.ErrInvalid
		}
		actorID := q.Owner.UserID
		if session.AppID != "" {
			actorID = q.ActorID
		}
		doc, err = db.WriteCanvas(ctx, q.Owner, q.ID, wire.Actor{Type: wire.User, ID: actorID, AgentID: session.AgentID, AgentVersion: session.AgentVersion},
			wire.Edit{Action: "update", CanvasID: req.ID, OperationID: q.OperationID, BaseRevision: req.Revision, Content: *req.Content})
	default:
		return out, api.ErrInvalid
	}
	if errors.As(err, &reply.Conflict) {
		out.Canvas = reply
		return out, nil
	}
	if err != nil {
		return out, err
	}
	if q.Action != "canvas.history" {
		reply.Document = &doc
	}
	out.Canvas = reply
	return out, nil
}

// A hidden or unauthorized revision still advances the independent SSE cursor.
// Its identifying metadata never needs to leave the runtime.
func (s *service) filterCanvasEvents(ctx context.Context, q workbenchRequest, events []store.RunEvent) error {
	var db wire.Store
	var allowed bool
	var checked bool
	for i, e := range events {
		if !strings.HasPrefix(e.Type, "agent.canvas.") {
			continue
		}
		if !checked {
			var err error
			ctx, db, _, err = s.canvasAuthority(ctx, q)
			allowed = err == nil
			if err != nil && !errors.Is(err, api.ErrForbidden) && !errors.Is(err, api.ErrUnauthorizedForAgent) && !errors.Is(err, store.ErrNotFound) {
				return err
			}
			checked = true
		}
		var data struct {
			ID       string `json:"canvas_id"`
			Revision int    `json:"current_revision"`
		}
		if allowed && json.Unmarshal(e.Data, &data) == nil && validCallID(data.ID) && data.Revision > 0 {
			source, ok := db.(interface {
				CanvasRevisionVisible(context.Context, api.Scope, string, string, int) (bool, error)
			})
			if !ok {
				return errWorkbenchUnavailable
			}
			visible, err := source.CanvasRevisionVisible(ctx, q.Owner, q.ID, data.ID, data.Revision)
			if err == nil && visible {
				continue
			}
			if err != nil && !errors.Is(err, store.ErrNotFound) && !errors.Is(err, api.ErrForbidden) && !errors.Is(err, api.ErrUnauthorizedForAgent) {
				return err
			}
		}
		events[i] = store.RunEvent{Seq: e.Seq, Type: "agent.stream.cursor"}
	}
	return nil
}
