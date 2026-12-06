package gateway

import (
	"crypto/ed25519"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/computer/edge/workspace"
)

func testEdgeWorkspaceRewind(t *testing.T, owner, device splitAgentClient, paired edge.PairResult, priv ed25519.PrivateKey, mount edge.Target, sid, dir string) {
	t.Helper()
	const base = "/v1/agent-api/edge"
	const checkpointOp = "save-local"
	const rewindID = "restore-local"
	principal := api.Scope{TenantID: paired.TenantID, UserID: paired.UserID}
	var approval *edge.RestoreApproval
	var expiryOffset time.Duration
	var lastAction string
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("last local snapshot request: %s", lastAction)
		}
	})
	send := func(action, op string, cp *rewind.Checkpoint, status int) edge.SnapshotReply {
		t.Helper()
		lastAction = action + " " + op
		var nonce edge.Challenge
		device.request("POST", base+"/challenge", "", edge.ChallengeRequest{DeviceID: paired.DeviceID}, &nonce, 200)
		statement := edge.SnapshotStatement{Owner: principal, DeviceID: paired.DeviceID, MountID: mount.MountID, SessionID: sid, OperationID: op, Nonce: nonce.Nonce, ExpiresAt: nonce.ExpiresAt.Add(expiryOffset), Receipt: cp, Action: action}
		if action == edge.RestoreComplete || action == edge.RestoreAuthorize {
			statement.Approval = approval
		}
		proof := edge.SnapshotProof{Statement: statement, Signature: ed25519.Sign(priv, statement.ProofMessage())}
		var out edge.SnapshotReply
		if status == 200 {
			device.request("POST", base+"/local-snapshots", "", proof, &out, 200)
		} else {
			device.request("POST", base+"/local-snapshots", "", proof, nil, status)
		}
		return out
	}
	credential, err := os.CreateTemp(t.TempDir(), "mock-key")
	if err != nil {
		t.Fatal(err)
	}
	info, err := credential.Stat()
	credential.Close()
	if err != nil {
		t.Fatal(err)
	}
	local, err := workspace.OpenLocalTimeline(dir, filepath.Join(t.TempDir(), "cas"), info)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	note := filepath.Join(dir, "note.txt")
	before, err := os.ReadFile(note)
	if err != nil {
		t.Fatal(err)
	}
	// A valid device key and fresh nonce still cannot authorize an expired
	// or overlong statement, including across gateway/runtime clock domains.
	for _, expiryOffset = range []time.Duration{-time.Minute, time.Minute} {
		send(edge.SnapshotHead, checkpointOp, nil, 403)
	}
	expiryOffset = 0
	head := send(edge.SnapshotHead, checkpointOp, nil, 200)
	cp, err := local.Capture(t.Context(), checkpointOp, head.PreviousDigest, rewind.Checkpoint{ID: edge.MountID(sid, "snapshot-"+checkpointOp), TargetID: mount.MountID, TargetKind: "CLIENT_EDGE", Kind: "STEP", SessionID: sid, SeqNo: head.SeqNo})
	if err != nil {
		t.Fatal(err)
	}
	send(edge.SnapshotSave, checkpointOp, &cp, 200)
	later := owner.submit("/v1/agents/paired-reader/messages", "second-read", "Read note.txt again", sid)
	owner.verifyTurns(later, "verified device read", "verified device read")
	if err = os.WriteFile(note, []byte("changed on device"), 0600); err != nil {
		t.Fatal(err)
	}
	owner.request("POST", "/v1/agent-api/sessions/"+sid+"/rewind", rewindID, map[string]any{"operation_id": rewindID, "mode": rewind.Both, "target_seq_no": head.SeqNo, "checkpoint_id": cp.ID}, nil, 200, 202)
	plan := send(edge.RestorePlan, rewindID, nil, 200)
	if plan.Complete || plan.SeqNo <= head.SeqNo || plan.Target == nil || plan.Target.ManifestDigest != cp.ManifestDigest || plan.SafetyID != rewind.SafetyID(sid, rewindID) {
		t.Fatal("missing device-confirmed restore plan")
	}
	safe, err := local.Capture(t.Context(), plan.SafetyID, cp.ManifestDigest, rewind.Checkpoint{ID: plan.SafetyID, TargetID: mount.MountID, TargetKind: "CLIENT_EDGE", Kind: "PRE_REWIND_SAFETY", SessionID: sid, SeqNo: plan.SeqNo})
	if err != nil {
		t.Fatal(err)
	}
	send(edge.RestoreSafety, rewindID, &safe, 200)
	plan = send(edge.RestorePlan, rewindID, nil, 200)
	if plan.Safety == nil || plan.Safety.ManifestDigest != safe.ManifestDigest {
		t.Fatal("safety receipt lost")
	}
	send(edge.RestoreAuthorize, rewindID, nil, 403)
	reviewed, err := (edge.SnapshotStatement{Owner: principal, DeviceID: paired.DeviceID, MountID: mount.MountID, SessionID: sid, OperationID: rewindID}).RestoreApproval(&cp, &safe)
	if err != nil {
		t.Fatal(err)
	}
	wrong := reviewed
	wrong.CommandHash = safe.ManifestDigest
	approval = &wrong
	send(edge.RestoreAuthorize, rewindID, nil, 403)
	send(edge.RestoreComplete, rewindID, &cp, 403)
	approval = &reviewed
	send(edge.RestoreAuthorize, rewindID, nil, 200)
	bad := cp
	bad.ManifestDigest = safe.ManifestDigest
	send(edge.RestoreComplete, rewindID, &bad, 403)
	if err = local.Restore(t.Context(), plan.Target.ManifestDigest, plan.Safety.ManifestDigest); err != nil {
		t.Fatal(err)
	}
	finish := send(edge.RestoreComplete, rewindID, &cp, 200)
	send(edge.RestoreComplete, rewindID, &cp, 200)
	confirmed := send(edge.RestorePlan, rewindID, nil, 200)
	if !finish.Complete || !confirmed.Complete || confirmed.SeqNo != head.SeqNo {
		t.Fatal("device receipt did not finish rewind")
	}
	after, err := os.ReadFile(note)
	if err != nil || string(after) != string(before) {
		t.Fatal("workspace differs from verified manifest", err)
	}
	owner.request("POST", "/v1/agents/paired-reader/versions", "", map[string]any{"system_prompt": "Do not access the paired workspace.", "sandbox_policy": "NONE"}, nil, 201)
	send(edge.SnapshotHead, checkpointOp, nil, 403)

	// The owner's local mutation restore revalidates the bound session by
	// signed head proof even for an Agent with no reads or timeline grants.
	const writer = "/v1/agents/paired-writer"
	version := map[string]any{"system_prompt": "Edit the authorized file.", "sandbox_policy": "CLIENT_EDGE", "tool_policy": map[string]any{"allowed_tools": []string{"edge_write_file"}}}
	owner.request("POST", "/v1/agents", "", map[string]any{"agent_id": "paired-writer", "visibility": "PRIVATE", "archetype": "TASK_SPECIALIST", "version": version}, nil, 201)
	owner.request("POST", "/v1/me/agents/paired-writer/install", "", map[string]any{}, nil, 200)
	var writerSession sessionInfo
	owner.request("POST", writer+"/sessions", "", map[string]string{"title": "recover a single edit"}, &writerSession, 201)
	sid = writerSession.ID
	owner.request("PUT", "/v1/agent-api/sessions/"+sid+"/edge-mount", "", mount, nil, 200)
	send(edge.SnapshotHead, "recover-edit", nil, 200)
	send(edge.RestorePlan, "recover-edit", nil, 403)
}
