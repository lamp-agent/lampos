package gateway

import (
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	wire "github.com/lamp-agent/lampos/api/rewind"
	runner "github.com/lamp-agent/lampos/harness/rewind"
	"github.com/lamp-agent/lampos/harness/store"
)

type timelineWrite struct {
	Target           *uint64 `json:"target_seq_no"`
	Mode             string  `json:"mode"`
	OperationID      string  `json:"operation_id"`
	ExpectedHead     *uint64 `json:"expected_head_seq_no"`
	ExpectedRevision *uint64 `json:"expected_revision"`
	CheckpointID     string  `json:"checkpoint_id"`
}
type timelinePreview struct {
	runner.Head
	Items      []wire.Checkpoint `json:"items"`
	Checkpoint *wire.Checkpoint  `json:"workspace_checkpoint,omitempty"`
}

func (s *service) mountTimeline(m *http.ServeMux) {
	if !s.roles.Gateway || !s.roles.Harness && s.brain == nil {
		return
	}
	base := agentAPIPrefix + "/sessions/{session_id}/"
	for _, route := range []struct{ method, path, action string }{{"GET", "checkpoints", "checkpoints"}, {"POST", "rewind/preview", "preview"}, {"POST", "rewind", "rewind"}, {"POST", "fork", "fork"}, {"GET", "timeline-operations/{operation_id}", "operation"}, {"DELETE", "timeline-operations/{operation_id}", "abort"}} {
		m.HandleFunc(route.method+" "+base+route.path, s.authenticated(func(w http.ResponseWriter, r *http.Request, o api.Scope) {
			if _, app := appCaller(r.Context()); app || strings.HasPrefix(o.TenantID, "app.") {
				fail(w, api.ErrForbidden)
				return
			}
			s.timelineHTTP(w, r, o, route.action)
		}))
	}
}
func (s *service) timelineHTTP(w http.ResponseWriter, r *http.Request, o api.Scope, action string) {
	ctx := r.Context()
	sid := r.PathValue("session_id")
	if !hands.ValidSessionID(sid) {
		fail(w, api.ErrInvalid)
		return
	}
	c := timelineClient{s}
	f := runner.Service{Store: c, Head: c.Head, CancelRuns: c.cancelRuns, Snapshot: s.manualWorkspaceSnapshot, AuthorizeWorkspace: c.authorizeWorkspace, NotFound: store.ErrNotFound}
	if action == "operation" || action == "abort" {
		id := r.PathValue("operation_id")
		if !wire.ValidOperationID(id) {
			fail(w, api.ErrInvalid)
			return
		}
		op, err := c.TimelineOperation(ctx, o, sid, id)
		if err == nil && action == "abort" && !op.Terminal() {
			switch op.Stage {
			case wire.Pending:
				op, err = c.AdvanceTimeline(ctx, o, sid, id, wire.Pending, wire.Aborted, "")
			case wire.Forked, wire.SafetySaved:
				if op.Checkpoint == nil || r.URL.Query().Get("acknowledge_uncertain_workspace") != "true" {
					fail(w, api.ErrConflict)
					return
				}
				if op.Checkpoint.TargetKind == "CLOUD_COMPUTER" {
					op, err = f.AbandonCloud(ctx, o, op)
					break
				}
				if op.Stage != wire.SafetySaved || s.edgeRegistry == nil || op.Checkpoint.TargetKind != "CLIENT_EDGE" {
					fail(w, api.ErrConflict)
					return
				}
				binding, e := s.edgeRegistry.Binding(ctx, o, sid)
				if e != nil {
					fail(w, e)
					return
				}
				if binding.MountID == op.Checkpoint.TargetID {
					fail(w, api.ErrConflict)
					return
				}
				op, err = c.AdvanceTimeline(ctx, o, sid, id, wire.SafetySaved, wire.Aborted, "")
			default:
				fail(w, api.ErrConflict)
				return
			}
		}
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, 200, op)
		return
	}
	var q wire.Request
	q.SessionID = sid
	switch action {
	case "checkpoints":
		var seq *uint64
		if v, ok := r.URL.Query()["seq_no"]; ok {
			if len(v) != 1 {
				fail(w, api.ErrInvalid)
				return
			}
			n, e := strconv.ParseUint(v[0], 10, 64)
			if e != nil || n >= math.MaxInt64 {
				fail(w, api.ErrInvalid)
				return
			}
			seq = &n
		}
		s.previewTimeline(w, r, o, sid, seq, "", false, false)
		return
	case "fork":
		var body struct {
			Seq              *uint64 `json:"seq_no"`
			OperationID      string  `json:"operation_id"`
			Workspace        bool    `json:"fork_workspace"`
			ExpectedHead     *uint64 `json:"expected_head_seq_no"`
			ExpectedRevision *uint64 `json:"expected_revision"`
			CheckpointID     string  `json:"checkpoint_id"`
		}
		if !readTimeline(w, r, &body) {
			return
		}
		if body.Seq == nil {
			fail(w, api.ErrInvalid)
			return
		}
		q.Kind = wire.Fork
		q.TargetSeqNo = *body.Seq
		q.OperationID = body.OperationID
		q.ChildSessionID = wire.ChildID(sid, q.OperationID)
		q.ForkWorkspace = body.Workspace
		q.ExpectedHeadSeqNo = body.ExpectedHead
		q.ExpectedRevision = body.ExpectedRevision
		q.CheckpointID = body.CheckpointID
	default:
		var body timelineWrite
		if !readTimeline(w, r, &body) {
			return
		}
		if body.Target == nil || *body.Target >= math.MaxInt64 {
			fail(w, api.ErrInvalid)
			return
		}
		q.Kind = wire.Rewind
		q.Mode = body.Mode
		q.OperationID = body.OperationID
		q.TargetSeqNo = *body.Target
		q.ExpectedHeadSeqNo = body.ExpectedHead
		q.ExpectedRevision = body.ExpectedRevision
		q.CheckpointID = body.CheckpointID
		if action == "preview" {
			if q.OperationID == "" {
				q.OperationID = "preview"
			}
			if err := q.Validate(); err != nil {
				fail(w, err)
				return
			}
			s.previewTimeline(w, r, o, sid, body.Target, q.CheckpointID, q.WantsWorkspace(), q.Mode != wire.WorkspaceOnly || q.CheckpointID == "")
			return
		}
	}
	op, err := f.Execute(ctx, o, q)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, op)
}
func readTimeline(w http.ResponseWriter, r *http.Request, dst any) bool {
	if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 16<<10), dst); err != nil {
		fail(w, api.ErrInvalid)
		return false
	}
	return true
}
func (s *service) previewTimeline(w http.ResponseWriter, r *http.Request, o api.Scope, sid string, seq *uint64, id string, requireFiles, validatePoint bool) {
	ctx := r.Context()
	c := timelineClient{s}
	head, err := c.Head(ctx, o, sid)
	if err != nil {
		fail(w, err)
		return
	}
	if seq != nil && *seq > head.Last {
		fail(w, api.ErrInvalid)
		return
	}
	if seq != nil && validatePoint {
		_, e := c.call(ctx, timelineQuery{Action: "point", Owner: o, SessionID: sid, Sequence: *seq})
		if e != nil {
			fail(w, e)
			return
		}
	}
	before := uint64(0)
	if seq != nil {
		before = *seq + 1
	}
	rows, err := c.Checkpoints(ctx, o, sid, before, 50)
	if err != nil {
		fail(w, err)
		return
	}
	out := timelinePreview{Head: head, Items: []wire.Checkpoint{}}
	for _, v := range rows {
		if seq == nil || *seq == v.SeqNo {
			out.Items = append(out.Items, v)
		}
	}
	if seq != nil {
		cp, e := c.ResolveCheckpoint(ctx, o, sid, *seq, id)
		if e == nil {
			out.Checkpoint = &cp
		} else if requireFiles || !errors.Is(e, store.ErrNotFound) {
			fail(w, e)
			return
		}
	}
	after, err := c.Head(ctx, o, sid)
	if err != nil {
		fail(w, err)
		return
	}
	if after != head {
		fail(w, api.ErrConflict)
		return
	}
	writeJSON(w, 200, out)
}
