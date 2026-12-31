package gateway

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (s *service) mountCallHandoffs(mux *http.ServeMux) {
	for pattern, action := range map[string]string{
		"POST " + agentAPIPrefix + "/call-handoffs/preview":     "handoff.preview",
		"POST " + agentAPIPrefix + "/call-handoffs/confirm":     "handoff.confirm",
		"GET " + agentAPIPrefix + "/runs/{run_id}/call-handoff": "handoff.get",
	} {
		mux.HandleFunc(pattern, s.authenticated(func(w http.ResponseWriter, r *http.Request, owner api.Scope) {
			w.Header().Set("Cache-Control", "private, no-store")
			q := workbenchRequest{Owner: owner, Action: action, RunID: r.PathValue("run_id")}
			if _, ok := appCaller(r.Context()); ok {
				fail(w, api.ErrForbidden)
				return
			}
			if r.URL.RawQuery != "" || action == "handoff.get" && (!contracts.ValidID(q.RunID) || r.ContentLength != 0) {
				fail(w, api.ErrInvalid)
				return
			}
			if action != "handoff.get" {
				q.CallTask = &api.CallTaskRequest{}
				if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 32<<10), q.CallTask); err != nil {
					fail(w, api.ErrInvalid)
					return
				}
			}
			out, err := s.workbench(r.Context(), q)
			if err != nil {
				workbenchError(w, err)
				return
			}
			if out.CallReceipt == nil {
				workbenchError(w, errWorkbenchUnavailable)
				return
			}
			code := http.StatusOK
			if action == "handoff.confirm" {
				code = http.StatusAccepted
			}
			writeJSON(w, code, out.CallReceipt)
		}))
	}
}

// Only the owner API can request the transfer. Workbench carries authenticated
// scope to Runtime. No media, client provenance label or task status is input.
func (s *service) localCallHandoff(ctx context.Context, q workbenchRequest) (workbenchReply, error) {
	var out workbenchReply
	if q.ActorID != "" || q.ActorType != "" || q.External != nil || strings.HasPrefix(q.Owner.TenantID, "app.") || harness.UntrustedInterop(ctx) {
		return out, api.ErrForbidden
	}
	if s.kernel == nil || s.repo == nil || s.runs == nil {
		return out, errWorkbenchUnavailable
	}
	if q.Action == "handoff.get" {
		run, err := s.runs.GetRun(ctx, q.Owner, q.RunID)
		if err != nil {
			return out, err
		}
		out.CallReceipt, err = s.readCallReceipt(ctx, q.Owner, run)
		return out, err
	}
	req := q.CallTask
	if req == nil || !contracts.ValidCallTask(req.CallTask, req.Text) || q.Action != "handoff.preview" && q.Action != "handoff.confirm" ||
		(q.Action == "handoff.confirm") != (req.ExpectedActionHash != "") {
		return out, api.ErrInvalid
	}
	if q.Action == "handoff.confirm" {
		prior, err := s.runs.GetRun(ctx, q.Owner, contracts.CallTaskRunID(q.Owner, req.CallTask))
		if err == nil {
			receipt, err := s.readCallReceipt(ctx, q.Owner, prior)
			if err != nil {
				return out, err
			}
			if receipt.ActionHash != req.ExpectedActionHash || receipt.Text != req.Text || !reflect.DeepEqual(req.CallTask, receipt.CallTask) {
				return out, api.ErrConflict
			}
			out.CallReceipt = receipt
			return out, nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return out, err
		}
	}
	review, target, err := s.reviewCallTask(ctx, q.Owner, req.CallTask, req.Text, 0)
	if err != nil {
		return out, err
	}
	if q.Action == "handoff.preview" {
		if err = s.kernel.CheckCallTask(ctx, target, review.CallHandoff); err != nil {
			return out, err
		}
		out.CallReceipt = review
		return out, nil
	}
	if review.ActionHash != req.ExpectedActionHash {
		return out, api.ErrConflict
	}
	run, err := s.kernel.SubmitRun(ctx, q.Owner, target.ID, review.ActionHash, engine.TurnInput{Text: req.Text, CallHandoff: &review.CallHandoff})
	if err != nil {
		return out, err
	}
	out.CallReceipt, err = s.readCallReceipt(ctx, q.Owner, run)
	return out, err
}

func (s *service) reviewCallTask(ctx context.Context, owner api.Scope, q api.CallTask, text string, admittedVersion int) (*api.CallTaskReceipt, harness.Session, error) {
	target, err := s.repo.Get(ctx, owner, q.SessionID)
	if err != nil {
		return nil, target, err
	}
	source, err := s.repo.Get(ctx, owner, q.SourceSessionID)
	if err != nil {
		return nil, target, err
	}
	if source.Owner != owner || target.Owner != owner {
		return nil, target, store.ErrNotFound
	}
	// A later publication cannot rewrite the version on a committed receipt.
	if admittedVersion > 0 {
		target.AgentVersion = admittedVersion
	}
	page, err := s.repo.History(ctx, owner, source.ID, q.SourceSeq-1, 1)
	if err != nil {
		return nil, target, err
	}
	review, err := contracts.ReviewCallTask(source, target, page, q, text)
	if err != nil {
		return nil, target, err
	}
	return &api.CallTaskReceipt{CallHandoff: review, Text: text, Transcript: page[0].Text}, target, nil
}

func (s *service) readCallReceipt(ctx context.Context, owner api.Scope, run store.Run) (*api.CallTaskReceipt, error) {
	in := contracts.ContentOf(run)
	h := in.CallHandoff
	if h == nil || run.Owner != owner || run.ID != contracts.CallTaskRunID(owner, h.CallTask) || run.SessionID != h.SessionID ||
		run.Origin != store.OriginUserTurn || run.ParentRunID != "" || run.Kind != store.KindTurn {
		return nil, store.ErrNotFound
	}
	receipt, target, err := s.reviewCallTask(ctx, owner, h.CallTask, in.Text, h.AgentVersion)
	if err != nil {
		return nil, err
	}
	if target.DotID != run.DotID || !reflect.DeepEqual(receipt.CallHandoff, *h) {
		return nil, store.ErrNotFound
	}
	receipt.RunID, receipt.Status, receipt.ConfirmedAt = run.ID, string(run.Status), run.CreatedAt
	if run.Status == store.RunCompleted {
		id, seq, err := engine.CallTaskResult(run)
		if err != nil {
			return nil, err
		}
		rows, err := s.repo.History(ctx, owner, run.SessionID, seq-1, 1)
		if err != nil {
			return nil, err
		}
		if len(rows) != 1 || rows[0].ID != id || rows[0].Seq != seq || rows[0].SourceSessionID != "" || rows[0].Role != api.Assistant || rows[0].Modality != api.Text {
			return nil, store.ErrNotFound
		}
		receipt.ResultEventID, receipt.ResultSeq = id, seq
	}
	return receipt, nil
}
