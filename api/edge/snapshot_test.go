package edge

import (
	"crypto/ed25519"
	"crypto/rand"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
)

func TestLocalSnapshotProofBindsContextAndCheckpoint(t *testing.T) {
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	q := SnapshotStatement{Owner: api.Scope{TenantID: "tenant", UserID: "user"}, DeviceID: "device", MountID: "mount", SessionID: "session", Action: RestoreSafety, OperationID: "_op", ExpiresAt: now.Add(time.Minute), Nonce: strings.Repeat("x", 43), Receipt: &rewind.Checkpoint{ManifestDigest: strings.Repeat("a", 64)}}
	base := SnapshotProof{Statement: q, Signature: ed25519.Sign(private, q.ProofMessage())}
	if !base.Verify(pub, now) {
		t.Fatal("valid device signature rejected")
	}
	if base.Verify(pub, q.ExpiresAt) {
		t.Fatal("expired device proof accepted")
	}
	for _, change := range []func(*SnapshotStatement){
		func(q *SnapshotStatement) { q.Owner.UserID = "other" },
		func(q *SnapshotStatement) { q.DeviceID = "second" },
		func(q *SnapshotStatement) { q.SessionID = "another" },
		func(q *SnapshotStatement) { q.MountID = "new" },
		func(q *SnapshotStatement) { q.Nonce = strings.Repeat("y", 43) },
		func(q *SnapshotStatement) { q.OperationID = "retry" },
		func(q *SnapshotStatement) { q.Action = RestoreComplete },
		func(q *SnapshotStatement) {
			cp := *q.Receipt
			cp.ManifestDigest = strings.Repeat("b", 64)
			q.Receipt = &cp
		},
	} {
		copy := base
		change(&copy.Statement)
		if copy.Verify(pub, now) {
			t.Fatal("altered snapshot authorization accepted")
		}
	}
}

func TestRestoreCommandHashChangesWithOwnerAndArguments(t *testing.T) {
	q := SnapshotStatement{Owner: api.Scope{TenantID: "org", UserID: "alice"}, DeviceID: "device", MountID: "mount", SessionID: "s", OperationID: "op"}
	target := rewind.Checkpoint{ID: "checkpoint", Kind: "STEP", SessionID: "s", TargetID: "mount", TargetKind: "CLIENT_EDGE", SeqNo: 2, ManifestDigest: strings.Repeat("a", 64)}
	safety := target
	safety.Kind, safety.ID, safety.SeqNo, safety.ManifestDigest = "PRE_REWIND_SAFETY", "safety", 3, strings.Repeat("b", 64)
	expected, err := q.RestoreApproval(&target, &safety)
	if err != nil {
		t.Fatal(err)
	}
	for _, alter := range []func(*SnapshotStatement, *rewind.Checkpoint, *rewind.Checkpoint){
		func(s *SnapshotStatement, _, _ *rewind.Checkpoint) { s.Owner.UserID = "another" },
		func(s *SnapshotStatement, _, _ *rewind.Checkpoint) { s.Owner.TenantID = "another" },
		func(s *SnapshotStatement, _, _ *rewind.Checkpoint) { s.DeviceID = "another" },
		func(s *SnapshotStatement, t, safe *rewind.Checkpoint) {
			s.MountID, t.TargetID, safe.TargetID = "other", "other", "other"
		},
		func(s *SnapshotStatement, t, safe *rewind.Checkpoint) {
			s.SessionID, t.SessionID, safe.SessionID = "other", "other", "other"
		},
		func(s *SnapshotStatement, _, _ *rewind.Checkpoint) { s.OperationID = "other" },
		func(_ *SnapshotStatement, t, _ *rewind.Checkpoint) { t.ManifestDigest = strings.Repeat("b", 64) },
		func(_ *SnapshotStatement, _, s *rewind.Checkpoint) { s.ManifestDigest = strings.Repeat("a", 64) },
		func(_ *SnapshotStatement, _, s *rewind.Checkpoint) { s.ID = "new-safety" },
		func(_ *SnapshotStatement, t, _ *rewind.Checkpoint) { t.SeqNo++ },
	} {
		s, a, b := q, target, safety
		alter(&s, &a, &b)
		v, e := s.RestoreApproval(&a, &b)
		if e != nil || v.CommandHash == expected.CommandHash {
			t.Fatal("restore approval did not bind its exact arguments", v, e)
		}
	}
	q.Nonce = strings.Repeat("x", 43)
	again, err := q.RestoreApproval(&target, &safety)
	if again != expected || err != nil {
		t.Fatal("fresh challenge changed command hash")
	}
}
