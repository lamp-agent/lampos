package gateway

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
)

func (s *service) mountProactiveInbox(mux *http.ServeMux) {
	for _, base := range []string{"/v1/inbox", agentAPIPrefix + "/inbox"} {
		for pattern, action := range map[string]string{
			"GET " + base:                         "inbox.list",
			"GET " + base + "/metrics":            "inbox.metrics",
			"POST " + base + "/{item_id}/approve": "inbox.approve",
			"POST " + base + "/{item_id}/dismiss": "inbox.dismiss",
		} {
			mux.HandleFunc(pattern, s.authenticated(func(w http.ResponseWriter, r *http.Request, owner api.Scope) {
				s.inboxHTTP(w, r, owner, action)
			}))
		}
	}
}

func (s *service) inboxHTTP(w http.ResponseWriter, r *http.Request, owner api.Scope, action string) {
	q := workbenchRequest{Owner: owner, Action: action, ItemID: r.PathValue("item_id")}
	status := http.StatusOK
	if action == "inbox.metrics" {
		if r.URL.RawQuery != "" || r.ContentLength != 0 {
			fail(w, api.ErrInvalid)
			return
		}
	} else if action == "inbox.list" {
		values, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			fail(w, api.ErrInvalid)
			return
		}
		for name, v := range values {
			if (name != "status" && name != "limit") || len(v) != 1 || v[0] == "" {
				fail(w, api.ErrInvalid)
				return
			}
		}
		q.InboxStatus = values.Get("status")
		q.Limit, err = pageSize(r)
		if err != nil {
			fail(w, err)
			return
		}
	} else {
		if !api.ValidExternalID(q.ItemID) || strings.Contains(q.ItemID, "/") || r.URL.RawQuery != "" {
			fail(w, api.ErrInvalid)
			return
		}
		body := http.MaxBytesReader(w, r.Body, 4096)
		if action == "inbox.approve" {
			var req api.ApproveInboxItemRequest
			q.OperationID = r.Header.Get("Idempotency-Key")
			if len(r.Header.Values("Idempotency-Key")) != 1 || !validInboxKey(q.OperationID) ||
				decodeCallJSON(body, &req) != nil || req.ExpectedActionHash == "" {
				fail(w, api.ErrInvalid)
				return
			}
			q.ExpectedActionHash = req.ExpectedActionHash
			status = http.StatusAccepted
		} else if err := decodeCallJSON(body, &struct{}{}); err != nil && err != io.EOF {
			fail(w, api.ErrInvalid)
			return
		}
	}
	reply, err := s.workbench(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	if action == "inbox.metrics" {
		if reply.InboxMetrics == nil {
			workbenchError(w, errWorkbenchUnavailable)
			return
		}
		writeJSON(w, http.StatusOK, reply.InboxMetrics)
		return
	}
	if action == "inbox.list" {
		if reply.InboxItems == nil {
			reply.InboxItems = []api.ProactiveInboxItem{}
		}
		writeJSON(w, status, struct {
			Items []api.ProactiveInboxItem `json:"items"`
		}{reply.InboxItems})
		return
	}
	if reply.InboxAction == nil {
		callProblem(w, http.StatusBadGateway, "runtime_unavailable")
		return
	}
	writeJSON(w, status, reply.InboxAction)
}

func validInboxKey(key string) bool {
	return validOperationID(key) && api.ValidExternalID(key)
}

func (s *service) localInbox(ctx context.Context, q workbenchRequest) (out workbenchReply, err error) {
	if strings.HasPrefix(q.Owner.TenantID, "app.") || q.ActorID != "" || q.ActorType != "" {
		return out, api.ErrForbidden
	}
	inbox, ok := s.runs.(store.ProactiveInboxStore)
	if !ok {
		return out, errWorkbenchUnavailable
	}
	var item api.ProactiveInboxItem
	switch q.Action {
	case "inbox.metrics":
		reader, ok := inbox.(store.InboxMetricsStore)
		if !ok {
			return out, errWorkbenchUnavailable
		}
		metrics, err := reader.InboxMetrics(ctx, q.Owner)
		out.InboxMetrics = &metrics
		return out, err
	case "inbox.list":
		out.InboxItems, err = inbox.ListInbox(ctx, q.Owner, q.InboxStatus, q.Limit)
		return out, err
	case "inbox.dismiss":
		item, err = inbox.DismissInboxItem(ctx, q.Owner, q.ItemID)
	case "inbox.approve":
		if !validInboxKey(q.OperationID) || q.ExpectedActionHash == "" {
			return out, api.ErrInvalid
		}
		item, err = s.approveInboxItem(ctx, inbox, q)
	default:
		return out, api.ErrInvalid
	}
	if err != nil {
		return out, err
	}
	out.InboxAction = &api.InboxActionResponse{Item: item, ExecutionRunID: item.ApprovalRunID, SessionID: item.SessionID}
	return out, nil
}

func (s *service) approveInboxItem(ctx context.Context, inbox store.ProactiveInboxStore, q workbenchRequest) (api.ProactiveInboxItem, error) {
	item, err := inbox.GetInboxItem(ctx, q.Owner, q.ItemID)
	if err != nil {
		return item, err
	}
	if item.ActionHash != q.ExpectedActionHash {
		return item, api.ErrConflict
	}
	// A retry after a lost response returns the original receipt, even if
	// the Agent's current deployment has changed since the run was admitted.
	if item.Status == api.InboxApproved && item.ApprovalRunID == engine.InboxRunID(q.Owner, item.SessionID, item.ItemID, q.OperationID) {
		return item, nil
	}
	if item.Status != api.InboxPendingApproval {
		return item, api.ErrConflict
	}
	if s.kernel == nil || s.repo == nil {
		return item, errWorkbenchUnavailable
	}
	session, err := s.repo.Get(ctx, q.Owner, item.SessionID)
	if err != nil {
		return item, err
	}
	if session.Owner != q.Owner || session.AgentID != item.AgentID || api.IsSystemAgentID(session.AgentID) || session.AppID != "" {
		return item, api.ErrForbidden
	}
	in := engine.TurnInput{Text: item.ForegroundPrompt, InboxApproval: &store.InboxApproval{
		ItemID: item.ItemID, ExpectedActionHash: q.ExpectedActionHash,
		TargetConnector: item.TargetConnector, TargetAccountLabel: item.TargetAccountLabel,
	}}
	if item.ActionKind == "connector_action" || item.ActionKind == api.CalendarPrep {
		profile, err := s.kernel.ResolveExecutionSpec(ctx, session, engine.RunOverrides{})
		if err != nil {
			return item, err
		}
		in.Overrides = inboxConnectorOverrides(profile, item.TargetConnector)
	}
	// CreateRun rechecks the proposal and hash under the same lock as admission.
	run, err := s.kernel.SubmitRun(ctx, q.Owner, session.ID, q.OperationID, in)
	if err != nil {
		return item, err
	}
	item, err = inbox.GetInboxItem(ctx, q.Owner, q.ItemID)
	if err == nil && (item.Status != api.InboxApproved || item.ApprovalRunID != run.ID) {
		return item, api.ErrConflict
	}
	return item, err
}

func inboxConnectorOverrides(profile engine.HarnessProfile, target string) engine.RunOverrides {
	off := false
	return engine.RunOverrides{ToolNames: connectors.InboxTools(profile.ToolNames, target), SkillNames: []string{}, CodeModeEnabled: &off, ComputerAccess: &off}
}
