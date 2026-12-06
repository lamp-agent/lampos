package a2a

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/lamp-agent/lampos/gateway/interop"
)

type Server struct{ backend interop.Backend }

func New(b interop.Backend) *Server { return &Server{backend: b} }

// Serve receives only an authenticated principal and a policy-filtered Agent
// projection. The gateway also uses GET to preview the same card in Studio.
func (s *Server) Serve(w http.ResponseWriter, r *http.Request, c interop.Caller) {
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	switch r.Method {
	case http.MethodGet:
		jsonResponse(w, agentCard(c))
		return
	case http.MethodPost:
	default:
		w.Header().Set("Allow", "GET, POST")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	q, problem := readRPC(w, r)
	if problem != nil {
		jsonResponse(w, reply(q.ID, nil, problem))
		return
	}
	req, problem := translate(r, q, c)
	if problem != nil {
		jsonResponse(w, reply(q.ID, nil, problem))
		return
	}
	ctx := r.Context()
	stream := q.Method == "tasks/sendSubscribe" || q.Method == "tasks/resubscribe"
	if stream {
		release := interop.ReserveStream(ctx, w)
		if release == nil {
			return
		}
		defer release()
	}
	if req.Action == interop.Respond {
		// Capture the committed boundary before resolving this challenge. A fast
		// worker can already be at the next interaction when Respond returns.
		before, err := s.backend.Execute(ctx, c, interop.Request{Action: interop.Get, TaskID: req.TaskID})
		if err != nil {
			jsonResponse(w, reply(q.ID, nil, rpcFailure(q.Method, err)))
			return
		}
		if !matchesChallenge(before.Task, req) {
			jsonResponse(w, reply(q.ID, nil, badState))
			return
		}
		req.After = before.Task.AfterSeq
	}
	out, err := s.backend.Execute(ctx, c, req)
	if err != nil {
		jsonResponse(w, reply(q.ID, nil, rpcFailure(q.Method, err)))
		return
	}
	if req.Action == interop.PushSet || req.Action == interop.PushGet {
		var public any
		if out.Push != nil {
			public = object{"url": out.Push.URL}
		}
		jsonResponse(w, reply(q.ID, object{"id": req.TaskID, "pushNotificationConfig": public}, nil))
		return
	}
	if out.Task.ID != req.TaskID {
		jsonResponse(w, reply(q.ID, nil, noTask))
		return
	}
	if stream {
		s.subscribe(w, r, c, q, req, out.Task)
		return
	}
	if q.Method == "tasks/send" {
		out.Task, problem = s.wait(ctx, c, req, out.Task)
	}
	if ctx.Err() != nil {
		return
	}
	jsonResponse(w, reply(q.ID, presentTask(out.Task, req.HistoryLength), problem))
}

func matchesChallenge(t interop.Task, req interop.Request) bool {
	if t.ID != req.TaskID || req.SessionID != "" && t.SessionID != req.SessionID {
		return false
	}
	d := req.Decision
	if (d.Decision == "RESPOND" && t.Status != "WAITING_USER_INPUT") || (d.Decision != "RESPOND" && t.Status != "WAITING_APPROVAL") {
		return false
	}
	var current struct {
		InteractionID string `json:"interaction_id"`
		CallID        string `json:"call_id"`
	}
	return json.Unmarshal(t.Interaction, &current) == nil && current.InteractionID == d.InteractionID && current.CallID == d.CallID
}

func pollDelay(delay time.Duration) time.Duration { return min(800*time.Millisecond, delay*2) }

func sameTask(before, after interop.Task) bool {
	return before.ID == after.ID && (before.RunID == "" || before.RunID == after.RunID) &&
		(before.SessionID == "" || before.SessionID == after.SessionID)
}

func (s *Server) wait(ctx context.Context, c interop.Caller, req interop.Request, t interop.Task) (interop.Task, *rpcError) {
	for delay := 50 * time.Millisecond; !cycleDone(t.Status); delay = pollDelay(delay) {
		select {
		case <-ctx.Done():
			return interop.Task{}, unavailable
		case <-time.After(delay):
		}
		out, err := s.backend.Execute(ctx, c, interop.Request{Action: interop.Get, TaskID: req.TaskID, HistoryLength: req.HistoryLength})
		if err != nil {
			return interop.Task{}, rpcFailure("tasks/send", err)
		}
		if !sameTask(t, out.Task) {
			return interop.Task{}, noTask
		}
		t = out.Task
	}
	return t, nil
}
