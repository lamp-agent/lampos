package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

const agentAPIPrefix = "/v1/agent-api"

func (s *service) mountInteractiveAPI(mux *http.ServeMux) {
	s.mountCanvas(mux)
	s.mountPulse(mux)
	s.mountProactiveInbox(mux)
	s.mountMemoryStudio(mux)
	s.mountChannelCatalog(mux)
	s.mountMCPHub(mux)
	s.mountEvolution(mux)
	mux.HandleFunc("POST "+agentAPIPrefix+"/auth/token", s.exchangeApp)
	s.mountAgentCatalog(mux, agentAPIPrefix)
	s.mountAgentResources(mux)
	bind := func(method, path string, h ownedHandler) {
		mux.HandleFunc(method+" "+agentAPIPrefix+path, s.authenticated(h))
	}
	bind("POST", "/attachments", s.uploadAttachmentHTTP)
	bind("GET", "/skills", s.listImportedSkillsHTTP)
	bind("POST", "/skills/import", s.importSkillHTTP)
	bind("GET", "/sessions/{session_id}/plan", s.readSessionPlanHTTP)
	bind("POST", "/sessions/{session_id}/prewarm", s.prewarmHTTP)
	bind("DELETE", "/sessions/{session_id}", s.task)
	bind("GET", "/sessions/{session_id}/stream", func(w http.ResponseWriter, r *http.Request, o api.Scope) {
		s.sessionEventStream(w, r, o, true)
	})
	for route, action := range map[string]string{
		"GET /sessions/{session_id}":                                   "session",
		"POST /sessions/{session_id}/messages":                         "submit",
		"POST /agents/{agent_id}/messages":                             "submit",
		"GET /sessions/{session_id}/events":                            "history",
		"GET /sessions/{session_id}/runs":                              "runs",
		"POST /sessions/{session_id}/steer":                            "steer",
		"GET /sessions/{session_id}/queue":                             "list",
		"POST /sessions/{session_id}/queue":                            "enqueue",
		"PATCH /sessions/{session_id}/queue/{item_id}":                 "edit",
		"DELETE /sessions/{session_id}/queue/{item_id}":                "delete",
		"POST /sessions/{session_id}/queue/{item_id}/promote-to-steer": "promote",
		"GET /runs/{run_id}":                                           "run",
		"POST /runs/{run_id}/cancel":                                   "cancel",
		"POST /runs/{run_id}/feedback":                                 "feedback",
		"POST /runs/{run_id}/briefing-review":                          "briefing-review",
		"POST /runs/{run_id}/business-outcome":                         "business-outcome",
		"POST /runs/{run_id}/respond":                                  "respond",
		"POST /runs/{run_id}/hitl":                                     "hitl",
	} {
		method, path, _ := strings.Cut(route, " ")
		bind(method, path, func(w http.ResponseWriter, r *http.Request, o api.Scope) {
			s.interactiveHTTP(w, r, o, action)
		})
	}
}

func (s *service) interactiveHTTP(w http.ResponseWriter, r *http.Request, o api.Scope, action string) {
	// Use the same authenticated reads and cursor semantics as the session
	// store. Only tool messages carry tool metadata in neutral history.
	if action == "runs" || action == "run" {
		s.workbenchAction(w, r, o, action)
		return
	}
	q := workbenchRequest{Owner: o, Action: "interactive." + action, ID: r.PathValue("session_id"), AgentID: r.PathValue("agent_id"), ItemID: r.PathValue("item_id")}
	if id := r.PathValue("run_id"); id != "" {
		q.ID = id
	}
	decode := func(dst any) error { return decodeCallJSON(http.MaxBytesReader(w, r.Body, 256<<10), dst) }
	var err error
	switch action {
	case "history":
		q.Action = "history"
		q.After, err = workbenchCursor(r, false)
		if err == nil {
			q.Limit, err = pageSize(r)
		}
	case "submit", "enqueue":
		q.Action = "interactive.submit"
		q.ForceQueue = action == "enqueue"
		if q.AgentID != "" && !api.ValidAgentID(q.AgentID) {
			err = api.ErrInvalid
		} else {
			err = readWorkbenchTurn(w, r, &q)
		}
	case "edit":
		err = decode(&q.Patch)
	case "steer":
		var b struct {
			Text string `json:"text"`
		}
		err = decode(&b)
		q.Input.Text = b.Text
		q.OperationID = r.Header.Get("Idempotency-Key")
		if q.OperationID == "" || len(r.Header.Values("Idempotency-Key")) != 1 || !validOperationID(q.OperationID) {
			err = api.ErrInvalid
		}
	case "feedback":
		var b api.NegativeFeedback
		err = decode(&b)
		q.FeedbackReason = b.Reason
	case "briefing-review":
		p, ok := appCaller(r.Context())
		if !ok || !p.Policy.Managed || p.ActorType != "" && p.ActorType != "HUMAN" {
			err = api.ErrForbidden
		} else {
			err = decode(&q.BriefingReview)
		}
	case "business-outcome":
		p, ok := appCaller(r.Context())
		if !ok || !p.Policy.Managed || p.ActorType != "" && p.ActorType != "HUMAN" || len(r.Header.Values("X-Lamp-App-Key")) != 1 {
			err = api.ErrForbidden
		} else {
			err = decode(&q.BusinessOutcome)
		}
	case "respond", "hitl":
		err = decode(&q.Decision)
		if action == "respond" {
			if q.Decision.Decision != "" {
				err = api.ErrInvalid
			}
			q.Decision.Decision = "RESPOND"
		} else if q.Decision.Decision != "APPROVE" && q.Decision.Decision != "MODIFY_AND_APPROVE" && q.Decision.Decision != "REJECT" {
			err = api.ErrInvalid
		}
	case "cancel":
		q.Action = "cancel"
		if vals, ok := r.URL.Query()["clear_queue"]; ok {
			if len(vals) != 1 || (vals[0] != "true" && vals[0] != "false") {
				err = api.ErrInvalid
			} else {
				q.ClearQueue = vals[0] == "true"
			}
		}
	}
	if err != nil {
		if errors.Is(err, api.ErrForbidden) {
			fail(w, err)
		} else {
			fail(w, api.ErrInvalid)
		}
		return
	}
	result, err := s.workbench(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	switch action {
	case "session":
		if result.Session == nil {
			fail(w, store.ErrNotFound)
			return
		}
		viewer := api.SessionViewer{TenantID: o.TenantID, UserID: o.UserID}
		if p, ok := appCaller(r.Context()); ok {
			viewer.AppID, viewer.ActorID, viewer.ActorType = p.Policy.ID, p.Actor, p.ActorType
			if viewer.ActorType == "" {
				viewer.ActorType = "HUMAN"
			}
		}
		w.Header().Set("Cache-Control", "private, no-store")
		if !setAuthorizationTTL(w, authorizationDeadline(r.Context())) {
			return
		}
		writeJSON(w, http.StatusOK, struct {
			*sessionInfo
			Viewer api.SessionViewer `json:"viewer"`
		}{result.Session, viewer})
	case "submit", "enqueue":
		if rec := result.Receipt; rec != nil {
			writeJSON(w, http.StatusAccepted, struct {
				*store.IngressReceipt
				Stream string `json:"stream_url"`
			}{rec, agentAPIPrefix + "/sessions/" + url.PathEscape(rec.SessionID) + "/stream"})
			return
		}
		if result.Run == nil {
			callProblem(w, http.StatusBadGateway, "runtime_unavailable")
			return
		}
		sid := result.Run.SessionID
		data := map[string]string{"session_id": sid, "run_id": result.Run.ID, "stream_url": agentAPIPrefix + "/sessions/" + url.PathEscape(sid) + "/stream"}
		if q.ForceQueue {
			data["queue_id"] = result.Run.ID
		}
		writeJSON(w, http.StatusAccepted, data)
	case "history":
		for i := range result.History {
			h := &result.History[i]
			if h.Modality != api.ToolUse {
				h.Tool = nil
				continue
			}
			var public struct {
				ToolCalls  json.RawMessage `json:"ToolCalls,omitempty"`
				ToolCallID string          `json:"ToolCallID,omitempty"`
				Parts      json.RawMessage `json:"Parts,omitempty"`
			}
			if json.Unmarshal(h.Tool, &public) != nil {
				h.Tool = nil
				continue
			}
			h.Tool, _ = json.Marshal(public)
		}
		w.Header().Set("X-Lineage-Revision", strconv.FormatUint(result.LineageRevision, 10))
		w.Header().Set("X-Stream-Cursor", strconv.FormatUint(result.StreamHead, 10))
		writeWorkbenchList(w, result.History)
	case "list":
		writeWorkbenchList(w, result.Queue)
	case "edit":
		writeJSON(w, http.StatusOK, result.Item)
	case "delete", "feedback", "briefing-review", "business-outcome":
		w.WriteHeader(http.StatusNoContent)
	case "steer", "promote":
		writeJSON(w, http.StatusAccepted, result.Steer)
	case "cancel", "respond", "hitl":
		writeJSON(w, http.StatusOK, result.Run)
	}
}

// localInteractive is reachable through the authenticated Gateway -> Runtime
// Workbench RPC and through the same handler in a single-process deployment.
func (s *service) localInteractive(ctx context.Context, q workbenchRequest) (out workbenchReply, err error) {
	if q.Action == "interactive.session" || q.Action == "interactive.room" {
		if s.repo == nil {
			return out, errWorkbenchUnavailable
		}
		session, err := s.repo.Get(ctx, q.Owner, q.ID)
		archived := errors.Is(err, store.ErrNotFound)
		if archived {
			session, err = s.repo.GetArchivedTask(ctx, q.Owner, q.ID)
		}
		if err != nil {
			return out, err
		}
		if q.Action == "interactive.room" {
			p := api.Participant{ActorID: q.ActorID, ActorType: q.ActorType}
			if session.AppID == "" {
				return out, api.ErrForbidden
			}
			if err = store.AuthorizeSessionParticipant(api.WithInitiatingParticipant(ctx, p), s.repo, session); err != nil {
				return out, err
			}
		}
		info := sessionJSON(session)
		if archived {
			info.Status = "ARCHIVED"
		}
		out.Session = &info
		return out, nil
	}
	if s.runs == nil {
		return out, errWorkbenchUnavailable
	}
	switch q.Action {
	case "interactive.submit":
		if s.kernel == nil || s.repo == nil {
			return out, errWorkbenchUnavailable
		}
		if m := q.External; m != nil {
			if m.Owner != q.Owner || m.Owner.TenantID != "app."+m.AppID || m.AgentID != q.AgentID || m.SessionID != q.ID {
				return out, api.ErrForbidden
			}
			if m.SessionID != "" {
				session, e := s.repo.Get(ctx, q.Owner, m.SessionID)
				if e != nil {
					return out, e
				}
				if session.AppID != m.AppID || session.ExternalSessionKey == "" || m.AgentID != "" && session.AgentID != m.AgentID {
					return out, api.ErrForbidden
				}
				m.AgentID = session.AgentID
			}
			if api.IsSystemAgentID(m.AgentID) {
				return out, api.ErrForbidden
			}
			if err := s.authorizeAppAgent(ctx, q.Owner, m.AgentID); err != nil {
				return out, err
			}
			m.MaxBotHops = s.config.MaxBotHops
			input := engine.TurnInput{CanvasSelection: q.Input.CanvasSelection, Text: q.Input.Text, Overrides: q.Input.Overrides}
			for _, id := range q.Input.Attachments {
				a, e := s.resolveExternalAttachment(ctx, q.Owner, m.SessionID, id)
				if e != nil {
					return out, e
				}
				input.Images = append(input.Images, a)
			}
			receipt, e := s.kernel.SubmitExternalMessage(store.WithTurnQueue(ctx, q.ForceQueue), *m, input)
			out.Receipt = &receipt
			return out, e
		}
		if q.AgentID != "" {
			q.Action = "submit.agent"
		} else if q.ID == "" {
			return out, api.ErrInvalid
		}
		var run store.Run
		run, err = s.submitWorkbench(store.WithTurnQueue(ctx, q.ForceQueue), q)
		out.Run = &run
	case "interactive.plan":
		if s.repo == nil {
			return out, errWorkbenchUnavailable
		}
		if strings.HasPrefix(q.Owner.TenantID, "app.") {
			session, e := s.repo.Get(ctx, q.Owner, q.ID)
			if e != nil {
				return out, e
			}
			if session.AppID == "" {
				return out, api.ErrForbidden
			}
			p := api.Participant{ActorID: q.ActorID, ActorType: q.ActorType}
			if e = store.AuthorizeSessionParticipant(api.WithInitiatingParticipant(ctx, p), s.repo, session); e != nil {
				return out, e
			}
		}
		reader, ok := s.runs.(contracts.PlanReader)
		if !ok {
			return out, errWorkbenchUnavailable
		}
		out.Plan, err = reader.LatestPlan(ctx, q.Owner, q.ID, q.RunID)
	case "interactive.list":
		out.Queue, err = s.runs.ListQueue(ctx, q.Owner, q.ID)
	case "interactive.edit":
		var item store.QueueItem
		item, err = s.runs.EditQueue(ctx, q.Owner, q.ID, q.ItemID, q.Patch)
		out.Item = &item
	case "interactive.delete":
		err = s.runs.DeleteQueue(ctx, q.Owner, q.ID, q.ItemID)
	case "interactive.promote", "interactive.steer":
		var item store.SteerItem
		if q.Action == "interactive.promote" {
			item, err = s.runs.PromoteQueue(ctx, q.Owner, q.ID, q.ItemID)
		} else {
			item, err = s.runs.AddSteer(ctx, q.Owner, q.ID, q.OperationID, q.Input.Text)
		}
		out.Steer = &item
	case "interactive.feedback":
		if q.FeedbackReason != "" && !q.FeedbackReason.Valid() {
			return out, api.ErrInvalid
		}
		if feedback, ok := s.runs.(store.ReasonedNegativeFeedbackStore); ok {
			err = feedback.RecordNegativeFeedbackWithReason(ctx, q.Owner, q.ID, q.FeedbackReason)
		} else if feedback, ok := s.runs.(store.NegativeFeedbackStore); ok && q.FeedbackReason == "" {
			err = feedback.RecordNegativeFeedback(ctx, q.Owner, q.ID)
		} else {
			return out, errWorkbenchUnavailable
		}
	case "interactive.respond", "interactive.hitl":
		decisions, ok := s.runs.(store.InteractionStore)
		if !ok {
			return out, errWorkbenchUnavailable
		}
		var run store.Run
		run, err = decisions.DecideInteraction(ctx, q.Owner, q.ID, q.Decision)
		out.Run = &run
		if err == nil && s.kernel != nil {
			s.kernel.NotifyRunReady(ctx, q.Owner)
		}
	default:
		return out, api.ErrInvalid
	}
	return out, err
}
