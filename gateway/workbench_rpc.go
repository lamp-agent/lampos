package gateway

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/internalrpc"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

var errWorkbenchUnavailable = errors.New("durable workbench unavailable")

type workbenchRequest struct {
	CallTask                *api.CallTaskRequest   `json:"call_task,omitempty"`
	Canvas                  *canvasRequest         `json:",omitempty"`
	ActorType               string                 `json:",omitempty"`
	ActorID                 string                 `json:",omitempty"`
	External                *store.ExternalMessage `json:",omitempty"`
	Action                  string
	Owner                   api.Scope
	AgentID                 string
	ID, Cursor, OperationID string
	RunID                   string `json:",omitempty"`
	After                   uint64
	Limit                   int
	Input                   turnInput
	WaitingApprovals        bool                      `json:",omitempty"`
	WaitingInput            bool                      `json:",omitempty"`
	ForceQueue              bool                      `json:",omitempty"`
	ClearQueue              bool                      `json:",omitempty"`
	FeedbackReason          api.FeedbackReason        `json:",omitempty"`
	BriefingReview          api.BriefingReview        `json:",omitzero"`
	BusinessOutcome         api.BusinessOutcome       `json:",omitzero"`
	InboxStatus             string                    `json:",omitempty"`
	ExpectedActionHash      string                    `json:",omitempty"`
	ItemID                  string                    `json:",omitempty"`
	Patch                   store.QueuePatch          `json:",omitzero"`
	Decision                store.InteractionDecision `json:",omitzero"`
}

type workbenchSession struct {
	sessionInfo
	LatestRun          *store.Run `json:"latest_run,omitempty"`
	PendingApprovalRun *store.Run `json:"pending_approval_run,omitempty"`
}

type workbenchReply struct {
	CallReceipt     *api.CallTaskReceipt     `json:"call_receipt,omitempty"`
	InboxMetrics    *api.InboxMetrics        `json:"inbox_metrics,omitempty"`
	InboxItems      []api.ProactiveInboxItem `json:"inbox_items,omitempty"`
	InboxAction     *api.InboxActionResponse `json:"inbox_action,omitempty"`
	TraceTree       *api.TraceTree           `json:"trace_tree,omitempty"`
	Canvas          *canvasReply             `json:"canvas,omitempty"`
	LineageRevision uint64                   `json:"lineage_revision,omitempty"`
	Receipt         *store.IngressReceipt    `json:"receipt,omitempty"`
	Session         *sessionInfo             `json:"session,omitempty"`
	Run             *store.Run               `json:"run,omitempty"`
	Runs            []store.Run              `json:"runs,omitempty"`
	Events          []store.RunEvent         `json:"events,omitempty"`
	History         []eventInfo              `json:"history,omitempty"`
	StreamHead      uint64                   `json:"stream_head,omitempty"`
	Tasks           []workbenchSession       `json:"tasks,omitempty"`
	Queue           []store.QueueItem        `json:"queue,omitempty"`
	Item            *store.QueueItem         `json:"item,omitempty"`
	Steer           *store.SteerItem         `json:"steer,omitempty"`
	Plan            *contracts.PlanLedger    `json:"plan,omitempty"`
}

// The existing service authentication middleware dispatches only validated
// internal requests here. Runtime authorizes every read against the full scope.
func (s *service) rpcWorkbench(w http.ResponseWriter, r *http.Request) {
	var q workbenchRequest
	if err := internalrpc.DecodeStrict(http.MaxBytesReader(w, r.Body, 2<<20), &q); err != nil {
		fail(w, api.ErrInvalid)
		return
	}
	out, err := s.localWorkbench(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func workbenchError(w http.ResponseWriter, err error) {
	var remote brainFailure
	if errors.Is(err, errWorkbenchUnavailable) || (errors.As(err, &remote) && remote.Code == "workbench_unavailable") {
		callProblem(w, http.StatusServiceUnavailable, "workbench_unavailable")
		return
	}
	fail(w, err)
}

func (s *service) workbench(ctx context.Context, q workbenchRequest) (workbenchReply, error) {
	if p, ok := appCaller(ctx); ok {
		q.ActorID = p.Actor
		q.ActorType = p.ActorType
	}
	if s.brain == nil || s.roles.Harness {
		return s.localWorkbench(ctx, q)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	out, err := internalrpc.DoJSON[workbenchReply](ctx, s.brain.Client, "Workbench", q, internalrpc.MaxJSONBytes)
	// A rolling deployment may still be reading from an older Runtime.
	hideFeedback(out.Events)
	return out, err
}

// Neither the legacy stream nor the neutral Agent API can expose a room
// participant's vote, the backend's outcome, or their run. Preserve cursors.
func hideFeedback(events []store.RunEvent) {
	for i, event := range events {
		if event.Type == "agent.feedback.negative" || event.Type == api.BusinessOutcomeEvent {
			events[i] = store.RunEvent{Seq: event.Seq, Type: "agent.stream.cursor"}
		}
	}
}

func (s *service) localWorkbench(ctx context.Context, q workbenchRequest) (workbenchReply, error) {
	var out workbenchReply
	if err := q.Owner.Validate(); err != nil {
		return out, err
	}
	role := "member"
	switch q.Action {
	case "handoff.get":
		role = "viewer"
	case "trace.tree", "tasks", "history", "run", "runs", "stream", "interactive.session", "interactive.list", "interactive.plan", "canvas.read", "canvas.history", "inbox.list", "inbox.metrics":
		role = "viewer"
	}
	if err := s.guardOrgRole(ctx, q.Owner, role); err != nil {
		return out, err
	}
	if q.Action == "trace.tree" {
		return s.localTraceTree(ctx, q)
	}
	if strings.HasPrefix(q.Action, "inbox.") {
		return s.localInbox(ctx, q)
	}
	if strings.HasPrefix(q.Action, "canvas.") {
		return s.localCanvas(ctx, q)
	}
	if strings.HasPrefix(q.Action, "handoff.") {
		return s.localCallHandoff(ctx, q)
	}
	if q.Action == "preview.owner" {
		return s.previewOwner(ctx, q)
	}
	if strings.HasPrefix(q.Owner.TenantID, "app.") {
		var runID string
		switch q.Action {
		case "interactive.hitl", "interactive.respond", "interactive.feedback", "interactive.briefing-review", "interactive.business-outcome", "cancel":
			runID = q.ID
		case "interactive.edit", "interactive.delete", "interactive.promote":
			runID = q.ItemID
		}
		if runID != "" || q.Action == "interactive.steer" {
			if !api.ValidExternalID(q.ActorID) || s.runs == nil {
				return out, api.ErrForbidden
			}
			participant := api.Participant{ActorID: q.ActorID, ActorType: q.ActorType}
			if participant.ActorType == "" {
				participant.ActorType = "HUMAN"
			}
			ctx = api.WithInitiatingParticipant(ctx, participant)
			if runID != "" {
				if q.Action == "interactive.briefing-review" || q.Action == "interactive.business-outcome" {
					// The writer checks the room, initiating actor and enrollment
					// in the same transaction as the immutable receipt.
					db, ok := s.runs.(*store.Postgres)
					if !ok {
						return out, api.ErrForbidden
					}
					if q.Action == "interactive.business-outcome" {
						return out, db.RecordBusinessOutcome(ctx, q.Owner, runID, q.BusinessOutcome)
					}
					return out, db.ReviewBriefing(ctx, q.Owner, runID, q.BriefingReview)
				}
				// GetRun deliberately omits quarantined inputs. The feedback
				// store can verify the speaker under lock without reading the
				// input into a response. Other actions and adapters still
				// require the original preflight check.
				if q.Action == "interactive.feedback" {
					if feedback, ok := store.ParticipantFeedbackWriter(s.runs); ok {
						return out, feedback.RecordNegativeFeedbackWithReason(ctx, q.Owner, runID, q.FeedbackReason)
					}
				}
				run, err := s.runs.GetRun(ctx, q.Owner, runID)
				if err != nil {
					return out, err
				}
				if !run.AllowsInitiatingActor(ctx) {
					return out, api.ErrForbidden
				}
			}
		}
	}
	if strings.HasPrefix(q.Action, "interactive.") {
		return s.localInteractive(ctx, q)
	}
	switch q.Action {
	case "tasks", "history":
		if s.workbenchHistory == nil {
			return out, errWorkbenchUnavailable
		}
	case "submit.primary", "submit.task", "submit.agent", "run", "cancel", "runs", "stream":
		if s.runs == nil {
			return out, errWorkbenchUnavailable
		}
	default:
		return out, api.ErrInvalid
	}
	var err error
	switch q.Action {
	case "submit.primary", "submit.task", "submit.agent":
		if s.kernel == nil || s.repo == nil {
			return out, errWorkbenchUnavailable
		}
		run, err := s.submitWorkbench(ctx, q)
		out.Run = &run
		return out, err
	case "tasks":
		windows, err := s.workbenchHistory.WorkbenchTasks(ctx, q.Owner, q.Cursor, q.Limit)
		for _, window := range windows {
			row := workbenchSession{sessionInfo: sessionJSON(window.Session), LatestRun: window.LatestRun, PendingApprovalRun: window.PendingApprovalRun}
			if window.Archived {
				row.Status = "ARCHIVED"
			}
			out.Tasks = append(out.Tasks, row)
		}
		return out, err
	case "history":
		page, err := s.workbenchHistory.WorkbenchHistoryPage(ctx, q.Owner, q.ID, q.After, q.Limit)
		out.History = publicEvents(page.Events)
		out.StreamHead = page.StreamHead
		out.LineageRevision = page.LineageRevision
		return out, err
	case "runs":
		if q.WaitingInput {
			pending, ok := s.runs.(interface {
				ListWaitingInputs(context.Context, api.Scope, string, int) ([]store.Run, error)
			})
			if !ok {
				return out, errWorkbenchUnavailable
			}
			out.Runs, err = pending.ListWaitingInputs(ctx, q.Owner, q.ID, q.Limit)
		} else if q.WaitingApprovals {
			approvals, ok := s.runs.(interface {
				ListWaitingApprovals(context.Context, api.Scope, string, int) ([]store.Run, error)
			})
			if !ok {
				return out, errWorkbenchUnavailable
			}
			out.Runs, err = approvals.ListWaitingApprovals(ctx, q.Owner, q.ID, q.Limit)
		} else {
			out.Runs, err = s.runs.ListRuns(ctx, q.Owner, q.ID, q.Limit)
		}
	case "stream":
		out.Events, err = s.runs.ListRunEvents(ctx, q.Owner, q.ID, q.After, q.Limit)
		if err == nil {
			hideFeedback(out.Events)
			err = s.filterCanvasEvents(ctx, q, out.Events)
		}
		return out, err
	case "run", "cancel":
		var run store.Run
		if q.Action == "cancel" {
			run, err = s.cancelInteractiveRun(ctx, q.Owner, q.ID, q.ClearQueue)
		} else {
			run, err = s.runs.GetRun(ctx, q.Owner, q.ID)
		}
		out.Run = &run
	}
	return out, err
}

func (s *service) submitWorkbench(ctx context.Context, q workbenchRequest) (store.Run, error) {
	if api.IsSystemAgentID(q.AgentID) {
		return store.Run{}, api.ErrForbidden
	}
	if (strings.TrimSpace(q.Input.Text) == "" && len(q.Input.Attachments) == 0) || len(q.Input.Attachments) > 4 || len(q.OperationID) > 200 {
		return store.Run{}, api.ErrInvalid
	}
	var session harness.Session
	var err error
	if defcon.Current() >= defcon.SafeReadonly && q.ID == "" && (q.Action == "submit.primary" || q.Action == "submit.agent") {
		// Looking for an idempotent receipt must not create a new personal
		// Dot or specialist session as a side effect of a rejected turn.
		if q.OperationID == "" {
			return store.Run{}, fault.Maintenance()
		}
		agent := q.AgentID
		if q.Action == "submit.primary" {
			agent = harness.DefaultAgentID
		}
		if s.agents == nil {
			return store.Run{}, fault.Maintenance()
		}
		binding, e := s.agents.Resolve(ctx, q.Owner, agent, 0)
		if e != nil {
			if q.Action == "submit.primary" && errors.Is(e, registry.ErrNotFound) {
				return store.Run{}, fault.Maintenance()
			}
			return store.Run{}, e
		}
		sid := binding.Binding.PrimarySessionID
		if sid == "" {
			sid = agentMessageSession(q.Owner, agent, q.OperationID)
		}
		session, err = s.repo.Get(ctx, q.Owner, sid)
		if errors.Is(err, store.ErrNotFound) {
			return store.Run{}, fault.Maintenance()
		}
	} else if q.Action == "submit.agent" && q.ID == "" {
		if q.OperationID == "" {
			session, err = s.repo.OpenAgentSession(ctx, q.Owner, q.AgentID, "")
		} else {
			session, err = s.repo.OpenAgentSession(ctx, q.Owner, q.AgentID, "", agentMessageSession(q.Owner, q.AgentID, q.OperationID))
		}
	} else if q.Action == "submit.primary" {
		_, session, err = s.repo.EnsureDot(ctx, q.Owner)
	} else {
		session, err = s.repo.Get(ctx, q.Owner, q.ID)
	}
	if err != nil {
		return store.Run{}, err
	}
	if api.IsSystemAgentID(session.AgentID) || session.Owner != q.Owner || (q.Action == "submit.primary" && session.Kind != harness.Primary) || (q.Action == "submit.task" && session.Kind != harness.Task) {
		return store.Run{}, api.ErrForbidden
	}
	if q.Action == "submit.agent" && session.AgentID != q.AgentID {
		return store.Run{}, api.ErrForbidden
	}
	input := engine.TurnInput{CanvasSelection: q.Input.CanvasSelection, Text: q.Input.Text, Overrides: q.Input.Overrides}
	for _, id := range q.Input.Attachments {
		_, attachment, err := s.readMedia(ctx, q.Owner, id)
		if err != nil {
			return store.Run{}, err
		}
		input.Images = append(input.Images, attachment)
	}
	return s.kernel.SubmitRun(ctx, q.Owner, session.ID, q.OperationID, input)
}
