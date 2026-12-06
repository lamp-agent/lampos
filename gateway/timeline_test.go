package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

type timelineBinding struct {
	edge.Registry
	target edge.Target
}

func (b *timelineBinding) Binding(context.Context, api.Scope, string) (edge.Target, error) {
	return b.target, nil
}

func TestTimelineFencesLiveRunAndRecoversDetachedDevice(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "test-tenant", UserID: "owner"}
	db := store.NewMemory()
	binding := &timelineBinding{target: edge.Target{DeviceID: newUUID(), MountID: newUUID()}}
	dot, session, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	s := &service{roles: Roles{Gateway: true, Harness: true}, repo: db, runs: db, edgeRegistry: binding, access: &access{keys: []credentials{{owner, sha256.Sum256([]byte("timeline-owner"))}}}}
	mux := http.NewServeMux()
	s.mountTimeline(mux)
	call := func(method, path string, body any, want int) rewind.Operation {
		t.Helper()
		b, _ := json.Marshal(body)
		r := httptest.NewRequest(method, agentAPIPrefix+"/sessions/"+session.ID+path, bytes.NewReader(b))
		r.Header.Set("Authorization", "Bearer timeline-owner")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s got %d %s", method, path, w.Code, w.Body.String())
		}
		var op rewind.Operation
		_ = json.Unmarshal(w.Body.Bytes(), &op)
		return op
	}
	appendEvent := func(head uint64) {
		t.Helper()
		_, e := db.AppendEvent(ctx, harness.SessionEvent{ID: newUUID(), DotID: dot.ID, SessionID: session.ID, Owner: owner, Role: api.User, Modality: api.Text, Text: "turn"}, head)
		if e != nil {
			t.Fatal(e)
		}
	}
	appendEvent(0)
	live, err := db.CreateRun(ctx, store.Run{ID: newUUID(), Owner: owner, SessionID: session.ID, DotID: dot.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := db.ClaimRun(ctx, "timeline-worker", time.Minute)
	if err != nil || lease == nil || lease.ID != live.ID {
		t.Fatalf("claim %v: %v", lease, err)
	}
	req := map[string]any{"operation_id": "cancel-and-rewind", "mode": rewind.ConversationOnly, "target_seq_no": 9}
	call("POST", "/rewind", req, 400)
	if e := db.CheckRunLease(ctx, *lease); e != nil {
		t.Fatalf("invalid point canceled active run: %v", e)
	}
	req["target_seq_no"] = 0
	if op := call("POST", "/rewind", req, 200); op.Stage != rewind.Completed {
		t.Fatalf("rewind returned %s", op.Stage)
	}
	if e := db.CheckRunLease(ctx, *lease); e == nil {
		t.Fatal("rewound run still holds lease")
	}
	req["target_seq_no"] = 1
	call("POST", "/rewind", req, 409)
	req["operation_id"] = "redo"
	call("POST", "/rewind", req, 200)

	target := rewind.Checkpoint{ID: newUUID(), SessionID: session.ID, SeqNo: 0, Kind: "STEP", TargetKind: "CLIENT_EDGE", TargetID: binding.target.MountID, ManifestDigest: strings.Repeat("a", 64)}
	if e := db.SaveCheckpoint(ctx, owner, target); e != nil {
		t.Fatal(e)
	}
	q := rewind.Request{OperationID: "device-lost", SessionID: session.ID, Kind: rewind.Rewind, Mode: rewind.Both, TargetSeqNo: 0, CheckpointID: target.ID}
	if _, e := db.BeginTimeline(ctx, owner, q); e != nil {
		t.Fatal(e)
	}
	safety := target
	safety.ID = rewind.SafetyID(session.ID, q.OperationID)
	safety.SeqNo = 1
	safety.Kind = "PRE_REWIND_SAFETY"
	safety.ManifestDigest = strings.Repeat("b", 64)
	scoped := rewind.WithOperation(ctx, q.OperationID)
	if e := db.SaveCheckpoint(scoped, owner, safety); e != nil {
		t.Fatal(e)
	}
	if _, e := db.AdvanceTimeline(scoped, owner, session.ID, q.OperationID, rewind.Pending, rewind.SafetySaved, safety.ID); e != nil {
		t.Fatal(e)
	}
	path := "/timeline-operations/" + q.OperationID
	call("DELETE", path, nil, 409)
	call("DELETE", path+"?acknowledge_uncertain_workspace=true", nil, 409)
	binding.target = edge.Target{}
	result := call("DELETE", path+"?acknowledge_uncertain_workspace=true", nil, 200)
	if result.Stage != rewind.Aborted || result.SafetyCheckpointID != safety.ID {
		t.Fatalf("unexpected final state %+v", result)
	}
	if actual, e := db.Get(ctx, owner, session.ID); e != nil || actual.ActiveHead() != 1 {
		t.Fatal("abandon moved the conversation")
	}
	appendEvent(1)
	call("DELETE", path, nil, 200)
}
