package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/interop"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

// App ownership is shared by a room. Keep the initiating principal on the
// context for both the authorization checks and the actual store mutations.
func interopParticipant(ctx context.Context, c interop.Caller) (context.Context, error) {
	app, business := strings.CutPrefix(c.Owner.TenantID, "app.")
	if c.Owner.Validate() != nil || !api.ValidAgentID(c.AgentID) || business != (c.AppID != "") {
		return ctx, api.ErrForbidden
	}
	if !business {
		if c.ActorID != "" || c.ActorType != "" || c.BotHopCount != 0 {
			return ctx, api.ErrForbidden
		}
		return ctx, nil
	}
	p := api.Participant{ActorID: c.ActorID, ActorType: c.ActorType, DisplayName: c.ActorID}
	if app != c.AppID || !validAppID(app) || p.Validate() != nil {
		return ctx, api.ErrForbidden
	}
	return api.WithInitiatingParticipant(ctx, p), nil
}

func (s *service) interopRoom(ctx context.Context, c interop.Caller, sid string) (harness.Session, error) {
	var zero harness.Session
	if !s.roles.Harness || s.repo == nil {
		return zero, errWorkbenchUnavailable
	}
	ctx, err := interopParticipant(ctx, c)
	if err != nil {
		return zero, err
	}
	if !validCallID(sid) {
		return zero, api.ErrInvalid
	}
	room, err := s.repo.Get(ctx, c.Owner, sid)
	if err != nil {
		return zero, err
	}
	if room.ID != sid || room.Owner != c.Owner || room.AgentID != c.AgentID || room.AppID != c.AppID {
		return zero, store.ErrNotFound
	}
	if err = s.authorizeAppAgent(ctx, c.Owner, c.AgentID); err != nil {
		return zero, err
	}
	if err = store.AuthorizeSessionParticipant(ctx, s.repo, room); err != nil {
		return zero, err
	}
	return room, nil
}

func (s *service) interopRunRoom(ctx context.Context, c interop.Caller, r store.Run) (harness.Session, error) {
	var zero harness.Session
	if r.Owner != c.Owner || r.Origin != store.OriginUserTurn || r.Kind != store.KindTurn {
		return zero, store.ErrNotFound
	}
	room, err := s.interopRoom(ctx, c, r.SessionID)
	if err != nil {
		return zero, err
	}
	if c.AppID == "" {
		return room, nil
	}
	actor := api.Participant{ActorID: c.ActorID, ActorType: c.ActorType}
	if r.InitiatedBy(actor) {
		return room, nil
	}
	// Quarantine withholds the entire run input, including the participant.
	// The committed ingress event remains an independent actor binding.
	if r.Status == store.RunQuarantined && r.OriginEventSeq > 0 && r.TriggerExternalMessageID != "" {
		page, err := s.repo.History(ctx, c.Owner, r.SessionID, r.OriginEventSeq-1, 1)
		if err != nil {
			return zero, err
		}
		if len(page) == 1 {
			e := page[0]
			if e.Seq == r.OriginEventSeq && e.SourceSessionID == "" && e.Role == api.User && e.ExternalMessageID == r.TriggerExternalMessageID && e.Participant != nil && e.Participant.ActorID == actor.ActorID && e.Participant.ActorType == actor.ActorType {
				return room, nil
			}
		}
	}
	return zero, api.ErrForbidden
}

// The journal survives rewinds. Once a session has branched, check the
// latest committed event of this turn against the active local lineage.
// Comparing only against the head would revive an inactive turn after
// another append advanced past its old sequence number.
func (s *service) interopActiveTurn(ctx context.Context, room harness.Session, r store.Run) error {
	if room.LineageRevision == 0 && room.ActiveHeadSeqNo == nil {
		return nil
	}
	var cp struct {
		OriginSeq  uint64
		WindowSeqs []uint64
	}
	if len(r.Checkpoint) > 0 && json.Unmarshal(r.Checkpoint, &cp) != nil {
		return api.ErrConflict
	}
	seq := max(r.OriginEventSeq, cp.OriginSeq)
	if len(cp.WindowSeqs) > 0 {
		seq = max(seq, cp.WindowSeqs[len(cp.WindowSeqs)-1])
	}
	if seq == 0 {
		return nil // No committed input yet, for example a queued turn.
	}
	events, err := s.repo.History(ctx, r.Owner, r.SessionID, seq-1, 1)
	if err != nil {
		return err
	}
	if len(events) != 1 || events[0].Seq != seq || events[0].SourceSessionID != "" {
		return store.ErrNotFound
	}
	return nil
}

// bindInterop supplies a stable, caller-scoped operation id. External
// messages must use normal business ingress, including bot-loop protection.
func (s *service) submitInteropRun(ctx context.Context, c interop.Caller, q interop.Request) (store.Run, error) {
	var zero store.Run
	if q.OperationID == "" || !validOperationID(q.OperationID) || strings.TrimSpace(q.Text) == "" || len(q.Text) > 256<<10 {
		return zero, api.ErrInvalid
	}
	if q.SessionID != "" {
		if _, err := s.interopRoom(ctx, c, q.SessionID); err != nil {
			return zero, err
		}
	}
	req := workbenchRequest{Owner: c.Owner, AgentID: c.AgentID, ID: q.SessionID, OperationID: q.OperationID, Action: "interactive.submit", Input: turnInput{Text: q.Text}}
	if c.AppID != "" {
		p, ok := api.InitiatingParticipant(ctx)
		maxHops := s.config.MaxBotHops
		if maxHops == 0 {
			maxHops = 3
		}
		if !ok || c.BotHopCount < 0 || c.BotHopCount >= maxHops || (p.ActorType == "AGENT" && c.BotHopCount == 0) {
			return zero, api.ErrForbidden
		}
		message := &store.ExternalMessage{Owner: c.Owner, AppID: c.AppID, AgentID: c.AgentID, SessionID: q.SessionID, ExternalMessageID: q.OperationID, Participant: p, BotHopCount: c.BotHopCount, DeliveryMode: store.TriggerRun}
		if q.SessionID == "" {
			message.ExternalSessionKey = "interop." + q.OperationID
			message.UpsertSession = true
			message.Topology = "DIRECT"
		}
		req.External = message
	}
	result, err := s.localWorkbench(ctx, req)
	if err != nil {
		return zero, err
	}
	if result.Run != nil {
		return *result.Run, nil
	}
	if result.Receipt == nil || result.Receipt.RunID == "" {
		return zero, api.ErrConflict
	}
	return s.runs.GetRun(ctx, c.Owner, result.Receipt.RunID)
}

func (s *service) interopRun(ctx context.Context, c interop.Caller, q interop.Request, runID string) (interop.Reply, error) {
	var out interop.Reply
	if !s.roles.Harness || s.runs == nil || s.repo == nil {
		return out, errWorkbenchUnavailable
	}
	journal, ok := s.runs.(store.TaskJournal)
	if !ok {
		return out, errWorkbenchUnavailable
	}
	ctx, err := interopParticipant(ctx, c)
	if err != nil {
		return out, err
	}
	if q.HistoryLength < 0 || q.HistoryLength > 100 {
		return out, api.ErrInvalid
	}
	var r store.Run
	if q.Action == interop.Submit {
		if runID != "" {
			return out, api.ErrConflict
		}
		r, err = s.submitInteropRun(ctx, c, q)
	} else {
		if !validCallID(runID) {
			return out, api.ErrInvalid
		}
		r, err = s.runs.GetRun(ctx, c.Owner, runID)
	}
	if err != nil {
		return out, err
	}
	if q.SessionID != "" && q.SessionID != r.SessionID {
		return out, store.ErrNotFound
	}
	room, err := s.interopRunRoom(ctx, c, r)
	if err != nil {
		return out, err
	}
	if err = s.interopActiveTurn(ctx, room, r); err != nil {
		return out, err
	}
	switch q.Action {
	case interop.Submit, interop.Get, interop.Events:
	case interop.Respond, interop.Cancel:
		req := workbenchRequest{ID: r.ID, Owner: c.Owner, AgentID: c.AgentID, ActorID: c.ActorID, ActorType: c.ActorType, Action: "cancel"}
		if q.Action == interop.Respond {
			d := q.Decision
			req.Decision = store.InteractionDecision{InteractionID: d.InteractionID, CallID: d.CallID, Decision: d.Decision,
				ModifiedArgs: d.ModifiedArgs, Feedback: d.Feedback, Selected: d.Selected, Freeform: d.Freeform}
			switch req.Decision.Decision {
			case store.Respond:
				req.Action = "interactive.respond"
			case store.Approve, store.Reject, store.ModifyAndApprove:
				req.Action = "interactive.hitl"
			default:
				return out, api.ErrInvalid
			}
		}
		result, err := s.localWorkbench(ctx, req)
		if err != nil {
			return out, err
		}
		if result.Run == nil || result.Run.ID != r.ID {
			return out, api.ErrConflict
		}
		r = *result.Run
	default:
		return out, api.ErrInvalid
	}
	out.Task = interop.Task{ID: q.TaskID, SessionID: r.SessionID, RunID: r.ID, Status: string(r.Status)}
	if r.Interaction != nil {
		challenge := *r.Interaction
		if harness.UntrustedInterop(ctx) && challenge.Kind == store.InteractionHITL {
			// An external peer cannot authorize a mutation. Preserve warnings
			// and challenge identity without handing it proposed arguments.
			challenge.ProposedArgs = nil
			challenge.AllowedDecisions = nil
			if slices.Contains(r.Interaction.AllowedDecisions, store.Reject) {
				challenge.AllowedDecisions = []string{store.Reject}
			}
		}
		out.Task.Interaction, err = json.Marshal(challenge)
		if err != nil {
			return interop.Reply{}, err
		}
	}
	query := store.TaskJournalQuery{SessionID: r.SessionID, RunID: r.ID}
	if q.Action == interop.Events {
		const pageSize = 64
		query.After, query.Limit = q.After, pageSize+1
		events, err := journal.ListTaskJournal(ctx, c.Owner, query)
		if err != nil {
			return interop.Reply{}, err
		}
		out.More = len(events) > pageSize
		for _, e := range events[:min(pageSize, len(events))] {
			out.Events = append(out.Events, interopProgress(e))
			out.Task.AfterSeq = e.Seq
		}
	} else if q.Action == interop.Get || q.Action == interop.Respond {
		query.Latest, query.Limit = true, 1
		events, err := journal.ListTaskJournal(ctx, c.Owner, query)
		if err != nil {
			return interop.Reply{}, err
		}
		if len(events) > 0 {
			out.Task.AfterSeq = events[0].Seq
		}
	}
	if q.HistoryLength > 0 || r.Status == store.RunCompleted {
		query = store.TaskJournalQuery{SessionID: r.SessionID, RunID: r.ID, History: true, Limit: max(q.HistoryLength, 1)}
		events, err := journal.ListTaskJournal(ctx, c.Owner, query)
		if err != nil {
			return interop.Reply{}, err
		}
		if err = s.interopHistory(ctx, &out.Task, r, events, q.HistoryLength); err != nil {
			return interop.Reply{}, err
		}
	}
	return out, nil
}

// Progress conveys state and timing without arguments, tool results,
// deliberation, or uncommitted partial assistant output.
func interopProgress(e store.RunEvent) interop.Event {
	event := interop.Event{Seq: e.Seq, Type: e.Type}
	var d struct {
		Status   string `json:"status"`
		Step     int    `json:"step"`
		Tool     string `json:"tool_name"`
		Revision int    `json:"revision"`
	}
	switch e.Type {
	case "run.status", "run.resuming", "run.quarantined":
		_ = json.Unmarshal(e.Data, &d)
		event.Status = d.Status
		event.Text = d.Status
	case "model.started":
		_ = json.Unmarshal(e.Data, &d)
		event.Text = fmt.Sprintf("Model step %d", d.Step)
	case "tool.call", "agent.tool.started", "tool.result":
		_ = json.Unmarshal(e.Data, &d)
		event.Text = e.Type
		if len(d.Tool) > 0 && len(d.Tool) <= 128 {
			event.Text += " " + d.Tool
		}
	case "agent.plan.updated":
		_ = json.Unmarshal(e.Data, &d)
		event.Text = fmt.Sprintf("Plan revision %d", d.Revision)
	default:
		event.Text = e.Type
	}
	return event
}

func (s *service) interopHistory(ctx context.Context, task *interop.Task, r store.Run, events []store.RunEvent, limit int) error {
	var history []interop.Message
	if limit > len(events) && len(r.Input) > 0 {
		// Admission retains the original request for idempotency. Once a
		// queued turn is committed, show the text after any authorized edits.
		var cp struct{ OriginSeq uint64 }
		if len(r.Checkpoint) > 0 && json.Unmarshal(r.Checkpoint, &cp) != nil {
			return api.ErrConflict
		}
		var in struct{ Text string }
		if seq := max(r.OriginEventSeq, cp.OriginSeq); seq != 0 {
			page, err := s.repo.History(ctx, r.Owner, r.SessionID, seq-1, 1)
			if err != nil {
				return err
			}
			if len(page) != 1 || page[0].Seq != seq || page[0].Role != api.User || page[0].SourceSessionID != "" {
				return store.ErrNotFound
			}
			in.Text = page[0].Text
		} else if json.Unmarshal(r.Input, &in) != nil {
			return api.ErrConflict
		}
		if in.Text != "" {
			history = append(history, interop.Message{Role: "user", Text: in.Text})
		}
	}
	for _, e := range events {
		var m interop.Message
		switch e.Type {
		case "agent.interaction.ask_user", "agent.interaction.hitl_required":
			var i store.Interaction
			if json.Unmarshal(e.Data, &i) != nil {
				continue
			}
			m = interop.Message{Role: "agent", Text: i.Question.Question}
			if e.Type == "agent.interaction.hitl_required" {
				m.Text = "Approval requested for " + i.ToolName
			}
		case "agent.interaction.resolved":
			var d store.InteractionDecision
			if json.Unmarshal(e.Data, &d) != nil {
				continue
			}
			m = interop.Message{Role: "user", Text: d.Decision}
			if d.Decision == store.Respond {
				m.Text = strings.TrimSpace(strings.Join(d.Selected, ", ") + " " + d.Freeform)
			}
		case "agent.steer.applied", "turn.completed":
			var d struct {
				Text string `json:"text"`
			}
			if json.Unmarshal(e.Data, &d) != nil {
				continue
			}
			m = interop.Message{Role: "user", Text: d.Text}
			if e.Type == "turn.completed" {
				if r.Status != store.RunCompleted {
					continue
				}
				task.Text = d.Text
				m.Role = "agent"
			}
		}
		if limit > 0 && m.Text != "" {
			history = append(history, m)
		}
	}
	task.History = interopHistoryTail(history, 8<<20)
	return nil
}

// A history request selects a suffix of complete messages. Count encoded
// bytes, including escaping, to leave room for the final answer, challenge,
// and artifact metadata in the 48 MiB inter-service response.
func interopHistoryTail(history []interop.Message, budget int) []interop.Message {
	budget -= 2
	for i := len(history) - 1; i >= 0; i-- {
		encoded, _ := json.Marshal(history[i])
		budget -= len(encoded)
		if budget < 0 {
			return history[i+1:]
		}
		budget-- // Separator before the next older message.
	}
	return history
}
