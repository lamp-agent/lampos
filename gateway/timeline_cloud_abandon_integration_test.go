package gateway

import (
	"database/sql"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/rewind"
	host "github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/fault"
)

func TestSplitCloudTimelineAbandon(t *testing.T) {
	volume := &timelineTestVolume{}
	base, token, outside, _ := splitAgentServers(t, "", false, volume)
	owner, foreign := splitAgentClient{t, base, token}, splitAgentClient{t, base, outside}
	const agent = "timeline-abandon"
	const agents = "/v1/agents/"
	owner.request("POST", "/v1/me/bootstrap", "", nil, nil, 200)
	owner.request("POST", "/v1/agents", "", map[string]any{"agent_id": agent, "visibility": "PRIVATE", "archetype": "TASK_SPECIALIST", "version": map[string]string{"system_prompt": "Keep a short record.", "sandbox_policy": "PERSONAL_COMPUTER"}}, nil, 201)
	owner.request("POST", "/v1/me/agents/"+agent+"/install", "", map[string]any{}, nil, 200)
	var session sessionInfo
	owner.request("POST", agents+agent+"/sessions", "", map[string]string{"title": "Recovery after a storage fault"}, &session, 201)
	db, err := sql.Open("postgres", os.Getenv("LAMP_POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	repo := store.NewPostgres(db)
	path := "/v1/agent-api/sessions/" + session.ID
	comp := host.Resource{OwnerKey: hands.OwnerKey(volume.owner), Lane: hands.PersonalLane}
	head := func() uint64 {
		t.Helper()
		s, e := repo.Get(t.Context(), volume.owner, session.ID)
		if e != nil {
			t.Fatal(e)
		}
		return s.ActiveHead()
	}
	write := func(name, contents string) {
		t.Helper()
		if err := os.WriteFile(name, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	contents := func(name string) string {
		t.Helper()
		b, e := os.ReadFile(name)
		if e != nil {
			t.Fatal(e)
		}
		return string(b)
	}
	run := owner.submit(agents+agent+"/messages", "before", "before", session.ID)
	owner.verifyTurns(run, "before")
	work := filepath.Join(volume.sessions, session.ID)
	if err := os.MkdirAll(work, 0700); err != nil {
		t.Fatal(err)
	}
	note := filepath.Join(work, "notes.txt")
	write(note, "initial")
	cp := rewind.Checkpoint{ID: newUUID(), SessionID: session.ID, SeqNo: head(), TargetKind: "CLOUD_COMPUTER", TargetID: comp.OwnerKey, Kind: "STEP"}
	capReq := hands.SnapshotRequest{Action: "capture", OperationID: cp.ID, AgentID: agent, AgentVersion: 1, SessionID: session.ID}
	result, err := volume.WorkspaceSnapshot(t.Context(), comp, capReq)
	if err != nil {
		t.Fatal(err)
	}
	cp.ManifestDigest = result.Digest
	cp.AddedPaths, cp.FilesChangedCount, cp.LinesAdded = result.AddedPaths, len(result.AddedPaths), result.LinesAdded
	if err := repo.SaveCheckpoint(t.Context(), volume.owner, cp); err != nil {
		t.Fatal(err)
	}
	run = owner.submit(agents+agent+"/messages", "after", "after", session.ID)
	owner.verifyTurns(run, "before", "after")
	preHead := head()
	if preHead <= cp.SeqNo {
		t.Fatal("expected later conversation head")
	}
	write(note, "working copy")
	manifest := filepath.Join(volume.state, "shadow-cas", "manifests", cp.ManifestDigest+".json")
	original := contents(manifest)
	status := func(id string) rewind.Operation {
		t.Helper()
		var op rewind.Operation
		owner.request("GET", path+"/timeline-operations/"+id, "", nil, &op, 200)
		return op
	}
	ack := func(id string) string {
		return path + "/timeline-operations/" + id + "?acknowledge_uncertain_workspace=true"
	}
	blocked := func() {
		t.Helper()
		owner.request("POST", path+"/rewind", "", map[string]any{"operation_id": "fence-probe", "mode": "CONVERSATION_ONLY", "target_seq_no": cp.SeqNo}, nil, 409)
	}
	// A lost/corrupt source is permanent until someone repairs the volume.
	// The failed copy must not keep the parent locked or expose a partial branch.
	write(manifest, "damaged manifest")
	const forkID = "corrupt-source"
	fork := map[string]any{"operation_id": forkID, "seq_no": cp.SeqNo, "fork_workspace": true, "checkpoint_id": cp.ID}
	var corrupt fault.Envelope
	owner.request("POST", path+"/fork", "", fork, &corrupt, 502)
	if corrupt.Category != fault.InternalInvariant || corrupt.Retryable || corrupt.TraceID == "" {
		t.Fatalf("corrupt checkpoint classification: %+v", corrupt)
	}
	branch := status(forkID)
	if branch.Stage != rewind.Forked {
		t.Fatal(branch.Stage)
	}
	owner.request("DELETE", path+"/timeline-operations/"+forkID, "", nil, nil, 409)
	foreign.request("DELETE", ack(forkID), "", nil, nil, 403, 404)
	// Make the carrier's durable receipt store unavailable. SQL must retain its fence until
	// the executor has made its durable decision, even with owner consent.
	unavailable := volume.state + "-offline"
	if err := os.Rename(volume.state, unavailable); err != nil {
		t.Fatal(err)
	}
	write(volume.state, "temporarily unavailable")
	owner.request("DELETE", ack(forkID), "", nil, nil, 502, 503)
	if status(forkID).Terminal() {
		t.Fatal("released while carrier was unavailable")
	}
	blocked()
	if err := os.Remove(volume.state); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(unavailable, volume.state); err != nil {
		t.Fatal(err)
	}
	clone := hands.SnapshotRequest{Action: "clone", OperationID: rewind.SafetyID(branch.ChildSessionID, forkID), SessionID: branch.ChildSessionID, SourceSessionID: session.ID, AgentID: agent, AgentVersion: 1, TargetDigest: cp.ManifestDigest}
	// The carrier committed a tombstone, but its reply did not reach SQL.
	// The retried owner action must obtain the same physical decision.
	fence := clone
	fence.AbandonAction, fence.Action = clone.Action, "abandon"
	receipt, err := volume.WorkspaceSnapshot(t.Context(), comp, fence)
	if err != nil || receipt.FenceOutcome != hands.SnapshotAbandoned {
		t.Fatalf("host fence %q: %v", receipt.FenceOutcome, err)
	}
	// Independent clients can replay both requests after the reply was lost.
	// Each authenticated DELETE observes either its own fence or the winner.
	replies := make(chan int, 2)
	start := make(chan struct{})
	for range 2 {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodDelete, base+ack(forkID), nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		go func() {
			<-start
			r, e := http.DefaultClient.Do(req)
			if e != nil {
				replies <- 0
				return
			}
			r.Body.Close()
			replies <- r.StatusCode
		}()
	}
	close(start)
	first, second := <-replies, <-replies
	if first != http.StatusOK || second != http.StatusOK {
		t.Fatalf("concurrent owner acknowledgements returned %d and %d", first, second)
	}
	owner.request("DELETE", ack(forkID), "", nil, nil, 200)
	if status(forkID).Stage != rewind.Aborted || head() != preHead {
		t.Fatal("failed fork changed parent head or stayed active")
	}
	if _, err := repo.Get(t.Context(), volume.owner, branch.ChildSessionID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("partial branch remained usable: %v", err)
	}
	write(manifest, original)
	if _, err := volume.WorkspaceSnapshot(t.Context(), comp, clone); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("late clone after repair: %v", err)
	}
	// After taking the safety checkpoint, the target fails integrity checks.
	// Repair the target and independently edit the worktree before retrying.
	const restoreID = "post-safety-edit"
	restore := map[string]any{"operation_id": restoreID, "target_seq_no": cp.SeqNo, "mode": "BOTH", "checkpoint_id": cp.ID}
	write(manifest, "damaged manifest")
	owner.request("POST", path+"/rewind", "", restore, nil, 502)
	waiting := status(restoreID)
	if waiting.Stage != rewind.SafetySaved || waiting.SafetyCheckpointID == "" {
		t.Fatal(waiting)
	}
	write(manifest, original)
	write(note, "user edits after safety")
	owner.request("POST", path+"/rewind", "", restore, nil, 409)
	owner.request("DELETE", path+"/timeline-operations/"+restoreID, "", nil, nil, 409)
	blocked()
	owner.request("DELETE", ack(restoreID), "", nil, nil, 200)
	stopped := status(restoreID)
	if stopped.Stage != rewind.Aborted || stopped.SafetyCheckpointID != waiting.SafetyCheckpointID || head() != preHead || contents(note) != "user edits after safety" {
		t.Fatal("abandon changed the files, safety checkpoint or conversation head")
	}
	safety, err := repo.ResolveCheckpoint(t.Context(), volume.owner, session.ID, preHead, stopped.SafetyCheckpointID)
	if err != nil {
		t.Fatal(err)
	}
	write(note, "working copy")
	delayed := hands.SnapshotRequest{Action: "restore", OperationID: rewind.ChildID(session.ID, restoreID), SessionID: session.ID, AgentID: agent, AgentVersion: 1, TargetDigest: cp.ManifestDigest, SafetyDigest: safety.ManifestDigest}
	if _, err := volume.WorkspaceSnapshot(t.Context(), comp, delayed); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("late restore: %v", err)
	}
	if contents(note) != "working copy" {
		t.Fatal("late restore changed the workspace")
	}
	// A lost successful restore reply is the opposite case. The host knows
	// the files were applied, so the owner acknowledgement finishes BOTH.
	volume.loseRestoreReply.Store(true)
	restore["operation_id"] = "lost-success"
	owner.request("POST", path+"/rewind", "", restore, nil, 502)
	if status("lost-success").Stage != rewind.SafetySaved || contents(note) != "initial" {
		t.Fatal("lost success fixture did not reach the intended boundary")
	}
	owner.request("POST", agents+agent+"/versions", "", map[string]string{"system_prompt": "Continue the discussion.", "sandbox_policy": "NONE"}, nil, 201)
	owner.request("DELETE", ack("lost-success"), "", nil, nil, 200)
	if status("lost-success").Stage != rewind.Completed || head() != cp.SeqNo {
		t.Fatal("applied workspace receipt did not advance its conversation head")
	}
}
