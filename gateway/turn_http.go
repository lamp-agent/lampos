package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	wirecanvas "github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/api/sse"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/admission"
	"github.com/lamp-agent/lampos/pkg/fault"
	delivery "github.com/lamp-agent/lampos/pkg/stream"
)

type turnInput struct {
	CanvasSelection *wirecanvas.Selection `json:"canvas_selection,omitempty"`
	Text            string                `json:"text"`
	Attachments     []string              `json:"attachment_ids"`
	Overrides       engine.RunOverrides   `json:"overrides"`
}

func (s *service) executeTurn(ctx context.Context, owner api.Scope, id string, input turnInput, emit func(engine.RuntimeEvent) error) error {
	if err := s.guardOrgRole(ctx, owner, "member"); err != nil {
		return err
	}
	if strings.TrimSpace(input.Text) == "" && len(input.Attachments) == 0 {
		return fault.InvalidField("text", http.StatusBadRequest, api.ErrInvalid)
	}
	if len(input.Attachments) > 4 {
		return fault.InvalidField("attachment_ids", http.StatusBadRequest, api.ErrInvalid)
	}
	if s.brain != nil && !s.roles.Harness {
		return s.brain.turn(ctx, turnRPC{owner, id, input}, emit)
	}
	req := engine.TurnRequest{Owner: owner, SessionID: id, Text: input.Text, Overrides: input.Overrides, Emit: emit}
	for _, ref := range input.Attachments {
		_, attachment, err := s.readMedia(ctx, owner, ref)
		if err != nil {
			return err
		}
		req.Images = append(req.Images, attachment)
	}
	if s.runs != nil && s.kernel != nil && s.kernel.Scheduler() != nil {
		// The same runtime signs and fences Hands calls from either public API.
		// Take the cursor before submission so even a very short run is replayed.
		var cursor uint64
		if s.workbenchHistory != nil {
			_, head, err := s.workbenchHistory.WorkbenchHistory(ctx, owner, id, 0, 1)
			if err != nil {
				return err
			}
			cursor = head
		}
		run, err := s.kernel.SubmitRun(ctx, owner, id, "", engine.TurnInput{CanvasSelection: input.CanvasSelection, Text: req.Text, Images: req.Images, Overrides: req.Overrides})
		if err != nil {
			return err
		}
		return s.followTurn(ctx, owner, run, cursor, emit)
	}
	if input.CanvasSelection != nil {
		return errWorkbenchUnavailable
	}
	return (engine.TurnDriver{Harness: s.kernel}).RunTurn(ctx, req)
}

func (s *service) followTurn(ctx context.Context, owner api.Scope, run store.Run, cursor uint64, emit func(engine.RuntimeEvent) error) error {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	var failure *fault.Envelope
	for {
		page, err := s.runs.ListRunEvents(ctx, owner, run.SessionID, cursor, store.MaxPageSize)
		if err != nil {
			return err
		}
		for _, e := range page {
			if e.Seq != cursor+1 {
				return errors.New("incomplete runtime event journal")
			}
			cursor = e.Seq
			if e.RunID != run.ID {
				continue
			}
			if e.Type == "run.status" {
				var status struct{ Status store.RunStatus }
				if err := json.Unmarshal(e.Data, &status); err != nil {
					return err
				}
				switch status.Status {
				case store.RunFailed, store.RunQuarantined:
					failed, err := s.runs.GetRun(ctx, owner, run.ID)
					if err != nil {
						return err
					}
					return journalFailure(failed.LastError, failure)
				case store.RunCanceled, store.RunWaitingApproval, store.RunWaitingUserInput:
					return api.ErrConflict
				case store.RunCompletedSuppressed:
					return nil
				case store.RunCompleted:
					return errors.New("runtime journal is missing completion")
				}
				continue
			}
			if e.Type != "turn.failed" && !publicTurnEventType(e.Type) {
				continue
			}
			var event engine.RuntimeEvent
			if err := json.Unmarshal(e.Data, &event); err != nil {
				return err
			}
			if event.Type != e.Type || event.SessionID != run.SessionID {
				return errors.New("invalid runtime event journal payload")
			}
			if event.Type == "turn.failed" {
				failure = event.Fault
				continue
			}
			if event.Fault != nil {
				return errors.New("unexpected fault on runtime progress event")
			}
			if err := emit(event); err != nil {
				return err
			}
			if event.Type == "turn.completed" {
				return nil
			}
		}
		if len(page) == store.MaxPageSize {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// The turn stream carries provider-authorized summaries and tool progress.
// Failures have a separate typed frame and are projected at the public edge.
func publicTurnEventType(kind string) bool {
	switch kind {
	case "turn.started", "text.delta", "assistant.thinking.delta", "model.usage", "tool.call", "tool.result", "compaction.pending", "turn.completed":
		return true
	}
	return false
}

// The terminal row owns the outcome. Supplement it with safe metadata from
// the same run's fenced journal entry, including the originating incident ID.
func journalFailure(lastError string, e *fault.Envelope) error {
	cause := completedRunError(lastError)
	f := publicFault(cause)
	if e == nil || e.Code != f.Error() || e.Category != f.Category() {
		return cause
	}
	return brainFailure{Code: e.Code, Category: e.Category, Status: f.HTTPStatus(), Field: e.Field, RetryAfterSeconds: e.RetryAfterSeconds, TraceID: e.TraceID}
}

func completedRunError(code string) error {
	switch code {
	case "cache_fallback_limited":
		return store.ErrFallbackLimited
	case "quota_exceeded":
		return api.ErrQuotaExceeded
	case "authorization denied":
		return api.ErrForbidden
	case "invalid request":
		return api.ErrInvalid
	case "context budget exceeded":
		return engine.ErrContextLimit
	case "model step limit reached":
		return engine.ErrStepLimit
	case "model output limit reached":
		return engine.ErrOutputLimit
	case "content filtered":
		return engine.ErrContentFiltered
	default:
		return fault.ByCode(code)
	}
}

func (s *service) primaryTurn(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	_, primary, err := s.control().EnsureDot(r.Context(), owner)
	if err != nil {
		fail(w, err)
		return
	}
	s.serveTurn(w, r, owner, primary.ID)
}

func (s *service) taskTurn(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	task, err := s.control().Get(r.Context(), owner, r.PathValue("session_id"))
	if err != nil {
		fail(w, err)
		return
	}
	if task.Kind != harness.Task {
		fail(w, api.ErrForbidden)
		return
	}
	s.serveTurn(w, r, owner, task.ID)
}

func (s *service) sessionTurn(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	s.serveTurn(w, r, owner, r.PathValue("session_id"))
}

func (s *service) serveTurn(w http.ResponseWriter, r *http.Request, owner api.Scope, sessionID string) {
	var input turnInput
	if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 256<<10), &input); err != nil {
		fail(w, fault.InvalidField("body", http.StatusBadRequest, err))
		return
	}
	stream := strings.Contains(r.Header.Get("Accept"), "text/event-stream")
	ctx := r.Context()
	var lease *admission.StreamLease
	if stream {
		lease = s.streams.AdmitHTTP(w, owner, admission.EventStream)
		if lease == nil {
			return
		}
		defer lease.Release()
	}
	if deadline := authorizationDeadline(ctx); stream && !deadline.IsZero() {
		sse.ObserveDeadline(ctx, deadline)
		bounded, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		ctx = bounded
	}
	var output *delivery.Writer
	defer func() {
		if output != nil {
			output.Close()
		}
	}()
	var response strings.Builder
	var responseStep int
	send := func(name string, payload any) error {
		data, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		if output == nil {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("X-Accel-Buffering", "no")
			output = delivery.NewHTTPWriter(ctx, w, lease.QueueBytes)
		}
		frame := fmt.Appendf(nil, "event: %s\ndata: %s\n\n", name, data)
		return output.Offer(frame, name == "text.delta")
	}
	emit := func(event engine.RuntimeEvent) error {
		if stream {
			return send(event.Type, event)
		}
		if event.Type == "turn.completed" && event.Text != "" {
			// The committed final reply supersedes provisional streamed text
			// when an interrupted model attempt had to be restarted.
			response.Reset()
			response.WriteString(event.Text)
		} else if event.Type == "text.delta" {
			if event.Step != responseStep {
				response.Reset()
				responseStep = event.Step
			}
			response.WriteString(event.Text)
		}
		return r.Context().Err()
	}
	if err := s.executeTurn(ctx, owner, sessionID, input, emit); err != nil {
		if r.Context().Err() != nil {
			return
		}
		if output != nil {
			_ = send("turn.failed", turnFailure(ctx, err))
		} else {
			fail(w, err)
		}
		return
	}
	if !stream {
		writeJSON(w, http.StatusOK, map[string]string{"session_id": sessionID, "text": response.String()})
	}
}

func turnFailure(ctx context.Context, err error) any {
	return struct {
		Type string `json:"type"`
		fault.Envelope
	}{"turn.failed", fault.ReportInRequest(ctx, publicFault(err)).Envelope(fault.RequestTraceID(ctx))}
}
