package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	wire "github.com/lamp-agent/lampos/api/rewind"
	runner "github.com/lamp-agent/lampos/harness/rewind"
	"github.com/lamp-agent/lampos/harness/store"
)

type timelineQuery struct {
	Action                                           string
	Owner                                            api.Scope
	SessionID, ID, From, To, SafetyID, MaintenanceID string
	Sequence                                         uint64
	Limit                                            int
	Request                                          wire.Request
	Checkpoint                                       wire.Checkpoint
}
type timelineResult struct {
	Head       runner.Head
	Operation  wire.Operation
	Checkpoint wire.Checkpoint
	Items      []wire.Checkpoint
}
type timelineClient struct{ s *service }

func (c timelineClient) call(ctx context.Context, q timelineQuery) (timelineResult, error) {
	q.MaintenanceID = wire.OperationID(ctx)
	if c.s.roles.Harness || c.s.brain == nil {
		return c.s.applyTimeline(ctx, q)
	}
	body, err := c.s.brain.post(ctx, "Timeline", q)
	if err != nil {
		return timelineResult{}, err
	}
	defer body.Close()
	var res timelineResult
	err = json.NewDecoder(io.LimitReader(body, 64<<20)).Decode(&res)
	return res, err
}
func (c timelineClient) Head(ctx context.Context, o api.Scope, sid string) (runner.Head, error) {
	r, e := c.call(ctx, timelineQuery{Action: "head", Owner: o, SessionID: sid})
	return r.Head, e
}
func (c timelineClient) SaveCheckpoint(ctx context.Context, o api.Scope, v wire.Checkpoint) error {
	_, e := c.call(ctx, timelineQuery{Action: "save", Owner: o, SessionID: v.SessionID, Checkpoint: v})
	return e
}
func (c timelineClient) Checkpoints(ctx context.Context, o api.Scope, sid string, before uint64, limit int) ([]wire.Checkpoint, error) {
	r, e := c.call(ctx, timelineQuery{Action: "list", Owner: o, SessionID: sid, Sequence: before, Limit: limit})
	return r.Items, e
}
func (c timelineClient) ResolveCheckpoint(ctx context.Context, o api.Scope, sid string, seq uint64, id string) (wire.Checkpoint, error) {
	r, e := c.call(ctx, timelineQuery{Action: "resolve", Owner: o, SessionID: sid, Sequence: seq, ID: id})
	return r.Checkpoint, e
}
func (c timelineClient) BeginTimeline(ctx context.Context, o api.Scope, q wire.Request) (wire.Operation, error) {
	res, err := c.call(ctx, timelineQuery{Action: "begin", Owner: o, SessionID: q.SessionID, Request: q})
	return res.Operation, err
}
func (c timelineClient) AdvanceTimeline(ctx context.Context, o api.Scope, sid, id, from, to, safety string) (wire.Operation, error) {
	r, e := c.call(ctx, timelineQuery{Action: "advance", Owner: o, SessionID: sid, ID: id, From: from, To: to, SafetyID: safety})
	return r.Operation, e
}
func (c timelineClient) TimelineOperation(ctx context.Context, o api.Scope, sid, id string) (wire.Operation, error) {
	r, e := c.call(ctx, timelineQuery{Action: "operation", Owner: o, SessionID: sid, ID: id})
	return r.Operation, e
}
func (c timelineClient) cancelRuns(ctx context.Context, o api.Scope, q wire.Request) error {
	_, e := c.call(ctx, timelineQuery{Action: "cancel", Owner: o, SessionID: q.SessionID, Request: q})
	return e
}
func (c timelineClient) authorizeWorkspace(ctx context.Context, o api.Scope, sid string, cp wire.Checkpoint) error {
	if cp.TargetKind == "CLIENT_EDGE" {
		_, e := c.call(ctx, timelineQuery{Action: "edge-authorize", Owner: o, SessionID: sid, ID: cp.TargetID})
		return e
	}
	if cp.TargetKind != "CLOUD_COMPUTER" || cp.TargetID != hands.OwnerKey(o) {
		return api.ErrForbidden
	}
	q := hands.SnapshotRequest{Action: "capture", SessionID: sid, OperationID: "preflight"}
	_, err := c.s.userComputerContext(ctx, o, sid, hands.ManualSnapshotScope(q))
	return err
}
func (s *service) rpcTimeline(w http.ResponseWriter, r *http.Request) {
	var q timelineQuery
	if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 20<<20), &q); err != nil {
		fail(w, api.ErrInvalid)
		return
	}
	v, err := s.applyTimeline(r.Context(), q)
	if errors.Is(err, wire.ErrActiveRuns) {
		callProblem(w, 409, "timeline_runs_active")
		return
	}
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, v)
}
func (s *service) applyTimeline(ctx context.Context, q timelineQuery) (out timelineResult, err error) {
	db := s.timelineStore()
	if db == nil || s.repo == nil {
		return out, errWorkbenchUnavailable
	}
	if q.Owner.Validate() != nil || strings.HasPrefix(q.Owner.TenantID, "app.") || !hands.ValidSessionID(q.SessionID) {
		return out, api.ErrForbidden
	}
	if q.Action == "begin" {
		if err := s.guardOrgRole(ctx, q.Owner, "member"); err != nil {
			return out, err
		}
	}
	sess, err := s.repo.Get(ctx, q.Owner, q.SessionID)
	if err != nil {
		return out, err
	}
	if sess.Owner != q.Owner || sess.AppID != "" || sess.ParentSessionID != "" || sess.DelegationCeiling != "" || sess.Topology == "GROUP" {
		return out, api.ErrForbidden
	}
	if q.MaintenanceID != "" {
		ctx = wire.WithOperation(ctx, q.MaintenanceID)
	}
	switch q.Action {
	case "point":
		reader, ok := s.repo.(store.TimelinePointReader)
		if !ok {
			return out, errWorkbenchUnavailable
		}
		err = reader.CheckTimelinePoint(ctx, q.Owner, q.SessionID, q.Sequence, true)
	case "head":
		out.Head = runner.Head{Active: sess.ActiveHead(), Last: sess.LastSeq, Revision: sess.LineageRevision}
	case "list":
		out.Items, err = db.Checkpoints(ctx, q.Owner, q.SessionID, q.Sequence, q.Limit)
	case "resolve":
		out.Checkpoint, err = db.ResolveCheckpoint(ctx, q.Owner, q.SessionID, q.Sequence, q.ID)
	case "operation":
		out.Operation, err = db.TimelineOperation(ctx, q.Owner, q.SessionID, q.ID)
	case "begin":
		if q.Request.SessionID != q.SessionID {
			return out, api.ErrInvalid
		}
		out.Operation, err = db.BeginTimeline(ctx, q.Owner, q.Request)
	case "advance":
		out.Operation, err = db.AdvanceTimeline(ctx, q.Owner, q.SessionID, q.ID, q.From, q.To, q.SafetyID)
	case "save":
		if q.Checkpoint.SessionID != q.SessionID || q.MaintenanceID == "" {
			return out, api.ErrForbidden
		}
		err = db.SaveCheckpoint(ctx, q.Owner, q.Checkpoint)
	case "edge-authorize":
		err = s.authorizeEdgeTimeline(ctx, q.Owner, q.SessionID, q.ID)
	case "cancel":
		if q.Request.SessionID != q.SessionID || q.Request.Kind != wire.Rewind {
			return out, api.ErrForbidden
		}
		_, err = db.BeginTimeline(ctx, q.Owner, q.Request)
		if !errors.Is(err, wire.ErrActiveRuns) {
			return out, err
		}
		list, ok := s.runs.(interface {
			ActiveTimelineRuns(context.Context, api.Scope, string) ([]string, error)
		})
		if !ok {
			return out, errWorkbenchUnavailable
		}
		ids, e := list.ActiveTimelineRuns(ctx, q.Owner, q.SessionID)
		if e != nil {
			return out, e
		}
		for _, id := range ids {
			if _, e = s.runs.CancelTurn(ctx, q.Owner, id, true); e != nil {
				return out, e
			}
		}
		err = nil
	default:
		err = api.ErrInvalid
	}
	return out, err
}
