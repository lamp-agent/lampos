package gateway

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wirecanvas "github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
)

func (s *service) mountWorkbench(mux *http.ServeMux) {
	s.mountAgents(mux)
	s.mountInteractiveAPI(mux)
	s.mountCallHandoffs(mux)
	mux.HandleFunc("GET "+agentAPIPrefix+"/specialists", s.authenticated(s.listSpecialists))
	mux.HandleFunc("GET "+agentAPIPrefix+"/runs/{run_id}/trace-tree", s.authenticated(s.traceTree))
	bind := func(pattern string, h ownedHandler) { mux.HandleFunc(pattern, s.authenticated(h)) }
	bind("GET "+agentAPIPrefix+"/mission-control", s.missionControl)
	bind("GET "+agentAPIPrefix+"/mission-control/stream", s.missionStream)
	bind("POST /v1/media/upload", s.upload)
	bind("POST /v1/subsessions", s.createTask)
	bind("DELETE /v1/sessions/{session_id}", s.task)
	bind("POST /v1/computer/reset", s.resetComputer)
	bind("GET /v1/sessions/{session_id}/stream", s.workbenchStream)
	for pattern, action := range map[string]string{
		"POST /v1/dot/messages":                      "submit.primary",
		"POST /v1/subsessions/{session_id}/messages": "submit.task",
		"GET /v1/subsessions":                        "tasks",
		"GET /v1/sessions/{session_id}/events":       "history",
		"GET /v1/sessions/{session_id}/runs":         "runs",
		"GET /v1/runs/{run_id}":                      "run",
		"POST /v1/runs/{run_id}/cancel":              "cancel",
	} {
		bind(pattern, func(w http.ResponseWriter, r *http.Request, owner api.Scope) {
			s.workbenchAction(w, r, owner, action)
		})
	}
	for pattern, action := range map[string]string{
		"GET /v1/computer": "status", "POST /v1/computer/wake": "start", "POST /v1/computer/pause": "pause",
	} {
		bind(pattern, func(w http.ResponseWriter, r *http.Request, owner api.Scope) {
			if s.hands == nil {
				callProblem(w, http.StatusServiceUnavailable, "computer_unavailable")
				return
			}
			s.desktopAction(w, r, owner, action)
		})
	}
}

func readWorkbenchTurn(w http.ResponseWriter, r *http.Request, q *workbenchRequest) error {
	var body struct {
		CanvasSelection    *wirecanvas.Selection `json:"canvas_selection,omitempty"`
		ExternalSessionKey string                `json:"external_session_key"`
		ExternalMessageID  string                `json:"external_message_id"`
		UpsertSession      bool                  `json:"upsert_session"`
		DeliveryMode       string                `json:"delivery_mode"`
		Topology           string                `json:"topology"`
		Participant        *api.Participant      `json:"participant"`
		BotHopCount        int                   `json:"bot_hop_count"`
		SessionID          string                `json:"session_id"`
		Text               string                `json:"text"`
		Attachments        []string              `json:"attachment_ids"`
		Operation          string                `json:"idempotency_key"`
		Mode               string                `json:"mode"`
		Directives         *string               `json:"response_directives"`
		Overrides          struct {
			engine.RunOverrides
			CodeMode *bool `json:"code_mode"`
		} `json:"overrides"`
	}
	if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 256<<10), &body); err != nil {
		return api.ErrInvalid
	}
	interactive := q.Action == "interactive.submit"
	if p, isApp := appCaller(r.Context()); isApp {
		if !interactive || body.ExternalMessageID == "" {
			return api.ErrInvalid
		}
		speaker := api.Participant{ActorID: p.Actor, DisplayName: p.Actor, ActorType: "HUMAN"}
		if p.ActorType != "" {
			speaker.ActorType = p.ActorType
		}
		if body.Participant != nil {
			speaker = *body.Participant
			if speaker.ActorID != p.Actor || p.ActorType != "" && speaker.ActorType != p.ActorType {
				return api.ErrForbidden
			}
		}
		if speaker.Validate() != nil {
			return api.ErrInvalid
		}
		q.External = &store.ExternalMessage{AppID: p.Policy.ID, Owner: p.Owner, Participant: speaker, ExternalSessionKey: body.ExternalSessionKey, ExternalMessageID: body.ExternalMessageID, Topology: body.Topology, DeliveryMode: body.DeliveryMode, UpsertSession: body.UpsertSession, BotHopCount: body.BotHopCount}
	} else if body.ExternalSessionKey != "" || body.ExternalMessageID != "" || body.UpsertSession || body.DeliveryMode != "" || body.Topology != "" || body.Participant != nil || body.BotHopCount != 0 {
		return api.ErrForbidden
	}
	if body.SessionID != "" {
		if (!interactive && q.Action != "submit.agent") || len(body.SessionID) > 128 ||
			q.ID != "" && q.ID != body.SessionID {
			return api.ErrInvalid
		}
		q.ID = body.SessionID
	}
	o := body.Overrides.RunOverrides
	if body.Mode != "" || body.Directives != nil {
		if !interactive || (body.Mode != "" && body.Mode != "auto" && body.Mode != "queue") {
			return api.ErrInvalid
		}
		q.ForceQueue = q.ForceQueue || body.Mode == "queue"
		if body.Directives != nil {
			if o.ResponseDirectives != "" && *body.Directives != o.ResponseDirectives {
				return api.ErrInvalid
			}
			o.ResponseDirectives = *body.Directives
		}
	}
	if alias := body.Overrides.CodeMode; alias != nil {
		if o.CodeModeEnabled != nil && *alias != *o.CodeModeEnabled {
			return api.ErrInvalid
		}
		o.CodeModeEnabled = alias
	}
	q.Input = turnInput{CanvasSelection: body.CanvasSelection, Text: body.Text, Attachments: body.Attachments, Overrides: o}
	q.OperationID = r.Header.Get("Idempotency-Key")
	if body.Operation != "" {
		if q.OperationID != "" && body.Operation != q.OperationID {
			return api.ErrInvalid
		}
		q.OperationID = body.Operation
	}
	if len(r.Header.Values("Idempotency-Key")) > 1 || !validOperationID(q.OperationID) {
		return api.ErrInvalid
	}
	if q.External != nil {
		if q.OperationID != "" && q.OperationID != q.External.ExternalMessageID {
			return api.ErrInvalid
		}
		q.External.SessionID, q.External.AgentID = q.ID, q.AgentID
		if q.External.SessionID == "" && q.External.ExternalSessionKey == "" {
			return api.ErrInvalid
		}
	}
	return nil
}

func validOperationID(key string) bool {
	return len(key) <= 200 && strings.IndexFunc(key, func(c rune) bool { return c < ' ' || c == 127 }) < 0
}

// Journal and canonical sequence numbers each have their own namespace. The
// standard reconnect header supersedes the stream URL's original bookmark.
func workbenchCursor(r *http.Request, stream bool) (uint64, error) {
	raw := r.URL.Query().Get("after_seq")
	if stream && r.Header.Get("Last-Event-ID") != "" {
		raw = r.Header.Get("Last-Event-ID")
	}
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.ParseUint(raw, 10, 63)
	if err != nil {
		return 0, api.ErrInvalid
	}
	return v, nil
}

func (s *service) workbenchAction(w http.ResponseWriter, r *http.Request, owner api.Scope, action string) {
	q := workbenchRequest{Action: action, Owner: owner, ID: r.PathValue("session_id")}
	var err error
	switch action {
	case "submit.primary", "submit.task":
		err = readWorkbenchTurn(w, r, &q)
	case "history", "runs", "tasks":
		q.Limit, err = pageSize(r)
		if action == "runs" {
			switch r.URL.Query().Get("status") {
			case "":
			case "WAITING_APPROVAL":
				q.WaitingApprovals = true
			case "WAITING_USER_INPUT":
				q.WaitingInput = true
			default:
				err = api.ErrInvalid
			}
		}
		if err == nil && action == "history" {
			q.After, err = workbenchCursor(r, false)
		}
		if action == "tasks" {
			q.Cursor = r.URL.Query().Get("after")
		}
	case "run", "cancel":
		q.ID = r.PathValue("run_id")
	}
	if err != nil {
		fail(w, err)
		return
	}
	reply, err := s.workbench(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	switch action {
	case "submit.primary", "submit.task":
		if reply.Run == nil {
			callProblem(w, 502, "runtime_unavailable")
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]string{"run_id": reply.Run.ID, "session_id": reply.Run.SessionID, "stream_url": "/v1/sessions/" + url.PathEscape(reply.Run.SessionID) + "/stream"})
	case "run", "cancel":
		if reply.Run == nil {
			callProblem(w, 502, "runtime_unavailable")
			return
		}
		writeJSON(w, http.StatusOK, reply.Run)
	case "history":
		w.Header().Set("X-Lineage-Revision", strconv.FormatUint(reply.LineageRevision, 10))
		w.Header().Set("X-Stream-Cursor", strconv.FormatUint(reply.StreamHead, 10))
		writeWorkbenchList(w, reply.History)
	case "runs":
		writeWorkbenchList(w, reply.Runs)
	case "tasks":
		writeWorkbenchList(w, reply.Tasks)
	}
}

func writeWorkbenchList[T any](w http.ResponseWriter, rows []T) {
	if rows == nil {
		rows = []T{}
	}
	writeJSON(w, http.StatusOK, rows)
}

type workbenchStreamEvent struct {
	Seq       uint64          `json:"seq_no"`
	SessionID string          `json:"session_id"`
	RunID     string          `json:"run_id"`
	Type      string          `json:"type"`
	Data      json.RawMessage `json:"data,omitempty"`
}
