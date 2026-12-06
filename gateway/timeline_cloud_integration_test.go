package gateway

import (
	"context"
	"database/sql"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/computer/guestd"
	host "github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/identity"
)

// Only the carrier is a fixture. The test controls its private temporary
// volume, while Hands, lease checks and guestd's manifest receipts use the
// production implementations. Ingress and runtime hold separate signing keys.
type timelineTestVolume struct {
	*host.Mock
	state, sessions  string
	owner            api.Scope
	loseRestoreReply atomic.Bool
	loseCloneReply   atomic.Bool
}

func (v *timelineTestVolume) start(t *testing.T, authority *identity.Authority, runtimeURL string) HandsConfig {
	t.Helper()
	v.Mock = host.NewMock()
	v.state, v.sessions = t.TempDir(), t.TempDir()
	h, err := host.New(t.Context(), host.Config{HostID: "fixture", JobDir: t.TempDir()}, v)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	check, err := host.NewLeaseChecker(runtimeURL, authority)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := h.SignedHandler(authority, check)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return HandsConfig{URL: srv.URL}
}

func (v *timelineTestVolume) WorkspaceSnapshot(ctx context.Context, r host.Resource, q wire.SnapshotRequest) (wire.SnapshotResult, error) {
	if r.OwnerKey != wire.OwnerKey(v.owner) || r.Lane != wire.PersonalLane {
		return wire.SnapshotResult{}, api.ErrForbidden
	}
	if err := q.Validate(); err != nil {
		return wire.SnapshotResult{}, err
	}
	if q.Action != "abandon" {
		if err := os.MkdirAll(filepath.Join(v.sessions, q.SessionID), 0700); err != nil {
			return wire.SnapshotResult{}, err
		}
	}
	dir, err := os.Open(v.sessions)
	if err != nil {
		return wire.SnapshotResult{}, err
	}
	defer dir.Close()
	out, err := guestd.ApplyWorkspaceSnapshot(ctx, v.state, dir, q, false)
	if err == nil && q.Action == "clone" && v.loseCloneReply.CompareAndSwap(true, false) {
		return wire.SnapshotResult{}, host.ErrUnavailable
	}
	if err == nil && q.Action == "restore" && v.loseRestoreReply.CompareAndSwap(true, false) {
		return wire.SnapshotResult{}, host.ErrUnavailable
	}
	return out, err
}

func TestSplitCloudTimelineAndSafetyRestore(t *testing.T) {
	volume := &timelineTestVolume{}
	base, token, other, _ := splitAgentServers(t, "", false, volume)
	owner := splitAgentClient{t, base, token}
	foreign := splitAgentClient{t, base, other}
	const agent = "timeline-author"
	const agents = "/v1/agents/"
	owner.request("POST", "/v1/me/bootstrap", "", nil, nil, 200)
	owner.request("POST", "/v1/agents", "", map[string]any{"agent_id": agent, "visibility": "PRIVATE", "archetype": "TASK_SPECIALIST", "version": map[string]string{"system_prompt": "Keep a short record.", "sandbox_policy": "PERSONAL_COMPUTER"}}, nil, 201)
	owner.request("POST", "/v1/me/agents/"+agent+"/install", "", map[string]any{}, nil, 200)
	var session sessionInfo
	owner.request("POST", agents+agent+"/sessions", "", map[string]string{"title": "restore fixture"}, &session, 201)
	db, err := sql.Open("postgres", os.Getenv("LAMP_POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	repo := store.NewPostgres(db)
	principal := volume.owner
	root := filepath.Join(volume.sessions, session.ID)
	write := func(dir, path, contents string) {
		t.Helper()
		name := filepath.Join(dir, filepath.FromSlash(path))
		if err := os.MkdirAll(filepath.Dir(name), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	read := func(dir, path, want string) {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(path)))
		if err != nil || string(b) != want {
			t.Fatalf("%s: got %q, want %q (%v)", path, b, want, err)
		}
	}
	checkpoint := func(id, previous string) rewind.Checkpoint {
		t.Helper()
		room, err := repo.Get(t.Context(), principal, session.ID)
		if err != nil {
			t.Fatal(err)
		}
		result, err := volume.WorkspaceSnapshot(t.Context(), host.Resource{OwnerKey: wire.OwnerKey(principal), Lane: wire.PersonalLane}, wire.SnapshotRequest{Action: "capture", OperationID: id, SessionID: session.ID, AgentID: agent, AgentVersion: 1, PreviousDigest: previous})
		if err != nil {
			t.Fatal(err)
		}
		cp := rewind.Checkpoint{ID: id, SessionID: session.ID, SeqNo: room.ActiveHead(), Kind: "STEP", TargetKind: "CLOUD_COMPUTER", TargetID: wire.OwnerKey(principal), ManifestDigest: result.Digest, AddedPaths: result.AddedPaths, ModifiedPaths: result.ModifiedPaths, DeletedPaths: result.DeletedPaths, FilesChangedCount: len(result.AddedPaths) + len(result.ModifiedPaths) + len(result.DeletedPaths), LinesAdded: result.LinesAdded, LinesDeleted: result.LinesDeleted}
		if err = repo.SaveCheckpoint(t.Context(), principal, cp); err != nil {
			t.Fatal(err)
		}
		return cp
	}
	run1 := owner.submit(agents+agent+"/messages", "turn-one", "first version", session.ID)
	owner.verifyTurns(run1, "first version")
	write(root, "main.go", "v1\n")
	write(root, "old.txt", "original")
	write(root, ".git/HEAD", "ref: refs/heads/test")
	write(root, ".gitignore", "node_modules/\n")
	write(root, "node_modules/heavy.js", "ignored")
	cp1 := checkpoint(newUUID(), "")
	run2 := owner.submit(agents+agent+"/messages", "turn-two", "second version", session.ID)
	owner.verifyTurns(run2, "first version", "second version")
	write(root, "main.go", "v2\n")
	write(root, "helper.go", "helper")
	if err := os.Remove(filepath.Join(root, "old.txt")); err != nil {
		t.Fatal(err)
	}
	cp2 := checkpoint(newUUID(), cp1.ManifestDigest)
	if cp1.SeqNo >= cp2.SeqNo || cp2.FilesChangedCount != 3 {
		t.Fatal("unexpected checkpoints", cp1.SeqNo, cp2.SeqNo, cp2.FilesChangedCount)
	}
	path := "/v1/agent-api/sessions/" + session.ID
	fork := map[string]any{"seq_no": cp1.SeqNo, "fork_workspace": true, "operation_id": "fork-copy"}
	foreign.request("POST", path+"/fork", "", fork, nil, 403, 404)
	volume.loseCloneReply.Store(true)
	var unavailable fault.Envelope
	owner.request("POST", path+"/fork", "", fork, &unavailable, 502)
	if unavailable.Category != fault.TransientUpstream || !unavailable.Retryable || unavailable.TraceID == "" {
		t.Fatalf("lost carrier reply classification: %+v", unavailable)
	}
	provisional := rewind.ChildID(session.ID, "fork-copy")
	owner.request("POST", "/v1/me/computer/view?session_id="+provisional, "", nil, nil, 409)
	var branch rewind.Operation
	owner.request("POST", path+"/fork", "", fork, &branch, 200)
	if branch.Stage != rewind.Completed || branch.ChildSessionID != rewind.ChildID(session.ID, "fork-copy") || branch.Checkpoint == nil || branch.Checkpoint.ID != cp1.ID {
		t.Fatal("fork did not complete", branch.Stage)
	}
	child := filepath.Join(volume.sessions, branch.ChildSessionID)
	read(child, "main.go", "v1\n")
	read(child, "old.txt", "original")
	write(child, "main.go", "independent")
	read(root, "main.go", "v2\n")
	var repeat rewind.Operation
	owner.request("POST", path+"/fork", "", fork, &repeat, 200)
	if repeat.ChildSessionID != branch.ChildSessionID || repeat.Stage != rewind.Completed {
		t.Fatal("fork replay lost branch", repeat)
	}
	read(child, "main.go", "independent")
	checkHead := func(active, last uint64) {
		t.Helper()
		var head timelinePreview
		owner.request("GET", path+"/checkpoints", "", nil, &head, 200)
		if head.Active != active || head.Last != last {
			t.Fatalf("public head %d/%d, want %d/%d", head.Active, head.Last, active, last)
		}
	}
	restore := func(op, mode string, seq uint64, cp string) rewind.Operation {
		t.Helper()
		body := map[string]any{"operation_id": op, "mode": mode, "target_seq_no": seq}
		if cp != "" {
			body["checkpoint_id"] = cp
		}
		var result rewind.Operation
		owner.request("POST", path+"/rewind", "", body, &result, 200)
		if result.Stage != rewind.Completed {
			t.Fatalf("%s: stage %s", mode, result.Stage)
		}
		return result
	}
	restore("hide", "CONVERSATION_ONLY", cp1.SeqNo, "")
	checkHead(cp1.SeqNo, cp2.SeqNo)
	read(root, "main.go", "v2\n")
	restore("redo", "CONVERSATION_ONLY", cp2.SeqNo, "")
	checkHead(cp2.SeqNo, cp2.SeqNo)
	write(root, "scratch.txt", "unsaved user edit")
	write(root, "main.go", "working version\n")
	write(root, ".git/HEAD", "ref: refs/heads/edited")
	write(root, "node_modules/heavy.js", "changed ignored")
	// Losing the remote reply after applying the manifest must leave an
	// inspectable safety receipt and a retryable operation.
	volume.loseRestoreReply.Store(true)
	request := map[string]any{"operation_id": "both", "target_seq_no": cp1.SeqNo, "mode": "BOTH", "checkpoint_id": cp1.ID}
	owner.request("POST", path+"/rewind", "", request, nil, 502)
	var pending rewind.Operation
	owner.request("GET", path+"/timeline-operations/both", "", nil, &pending, 200)
	if pending.Stage != rewind.SafetySaved || pending.SafetyCheckpointID == "" {
		t.Fatalf("lost restore reply left operation at %s, safety %q", pending.Stage, pending.SafetyCheckpointID)
	}
	owner.request("POST", "/v1/me/computer/takeover?session_id="+session.ID, "", nil, nil, 409)
	owner.request("POST", "/v1/me/computer/view?session_id="+branch.ChildSessionID, "", nil, nil, 409)
	owner.request("POST", "/v1/computer/reset", "", nil, nil, 409)
	foreign.request("GET", "/v1/me/computer", "", nil, nil, 200)
	read(root, "main.go", "v1\n")
	both := restore("both", "BOTH", cp1.SeqNo, cp1.ID)
	if both.SafetyCheckpointID != pending.SafetyCheckpointID {
		t.Fatal("retry lost original uncommitted files")
	}
	room, err := repo.Get(t.Context(), principal, session.ID)
	if err != nil || room.ActiveHead() != cp1.SeqNo || room.LastSeq != cp2.SeqNo || both.SafetyCheckpointID == "" {
		t.Fatal("failed to coordinate safety receipt and active head", err)
	}
	read(root, "main.go", "v1\n")
	read(root, "old.txt", "original")
	if _, err = os.Stat(filepath.Join(root, "helper.go")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("new tracked file survived restore", err)
	}
	if _, err = os.Stat(filepath.Join(root, "scratch.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("safety-only file survived restore", err)
	}
	read(root, ".git/HEAD", "ref: refs/heads/edited")
	read(root, "node_modules/heavy.js", "changed ignored")
	retry := restore("both", "BOTH", cp1.SeqNo, cp1.ID)
	if retry.SafetyCheckpointID != both.SafetyCheckpointID {
		t.Fatal("duplicate safety checkpoint")
	}
	restore("undo-files", "WORKSPACE_ONLY", cp2.SeqNo, both.SafetyCheckpointID)
	read(root, "main.go", "working version\n")
	read(root, "scratch.txt", "unsaved user edit")
	read(root, "helper.go", "helper")
	read(child, "main.go", "independent")
	room, err = repo.Get(t.Context(), principal, session.ID)
	if err != nil || room.ActiveHead() != cp1.SeqNo {
		t.Fatal("files-only changed conversation", err)
	}
}
