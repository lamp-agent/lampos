package edge

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
)

// Snapshot actions belong to the device owner's local CLI. They are never
// accepted by the Agent tool transport.
const (
	SnapshotHead     = "CHECKPOINT_HEAD"
	SnapshotSave     = "CHECKPOINT_SAVE"
	RestorePlan      = "RESTORE_PLAN"
	RestoreSafety    = "RESTORE_SAFETY"
	RestoreAuthorize = "RESTORE_AUTHORIZE"
	RestoreComplete  = "RESTORE_COMPLETE"
)

// SnapshotCheckpoint is the workspace receipt exchanged by the paired device.
type SnapshotCheckpoint = rewind.Checkpoint

func ValidSnapshotRequestID(id string) bool { return rewind.ValidOperationID(id) }

type SnapshotStatement struct {
	Owner       api.Scope           `json:"owner"`
	DeviceID    string              `json:"device_id"`
	MountID     string              `json:"mount_id"`
	SessionID   string              `json:"session_id"`
	Action      string              `json:"action"`
	OperationID string              `json:"operation_id"`
	Nonce       string              `json:"nonce"`
	ExpiresAt   time.Time           `json:"expires_at"`
	Approval    *RestoreApproval    `json:"approval,omitempty"`
	Receipt     *SnapshotCheckpoint `json:"receipt,omitempty"`
}

type SnapshotProof struct {
	Statement SnapshotStatement `json:"statement"`
	Signature []byte            `json:"signature"`
}

func (s SnapshotStatement) ProofMessage() []byte {
	data, _ := json.Marshal(s)
	return append([]byte("lamp:edge:local-snapshot:v1\n"), data...)
}

func (p SnapshotProof) Verify(key ed25519.PublicKey, now time.Time) bool {
	s := p.Statement
	if s.Owner.Validate() != nil || !ValidBindingID(s.DeviceID) || !ValidBindingID(s.MountID) || !ValidBindingID(s.SessionID) || !ValidSnapshotRequestID(s.OperationID) || len(s.Nonce) != 43 || !s.ExpiresAt.After(now) || s.ExpiresAt.After(now.Add(time.Minute)) || len(key) != ed25519.PublicKeySize {
		return false
	}
	switch s.Action {
	case SnapshotHead, RestorePlan, RestoreAuthorize:
		if s.Receipt != nil {
			return false
		}
	case SnapshotSave, RestoreSafety, RestoreComplete:
		if s.Receipt == nil {
			return false
		}
	default:
		return false
	}
	needsApproval := s.Action == RestoreAuthorize || s.Action == RestoreComplete
	if needsApproval != (s.Approval != nil) || needsApproval && !ValidCommandHash(s.Approval.CommandHash) {
		return false
	}
	return ed25519.Verify(key, s.ProofMessage(), p.Signature)
}

type SnapshotReply struct {
	ValidUntil     time.Time           `json:"valid_until"`
	SeqNo          uint64              `json:"seq_no"`
	PreviousDigest string              `json:"previous_digest,omitempty"`
	Target         *SnapshotCheckpoint `json:"target,omitempty"`
	Safety         *SnapshotCheckpoint `json:"safety,omitempty"`
	SafetyID       string              `json:"safety_id,omitempty"`
	Complete       bool                `json:"complete,omitempty"`
}

// RestoreApproval identifies the exact owner-reviewed mutation. Each use also
// requires a fresh one-time challenge signed by the paired device.
type RestoreApproval struct {
	CommandHash string `json:"command_sha256"`
	SafetySeqNo uint64 `json:"safety_seq_no"`
}

func ValidCommandHash(s string) bool {
	if len(s) != sha256.Size*2 || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

// RestoreApproval derives a stable hash from the operation identity and the
// exact target and safety manifests. Challenge rotation does not change it.
func (s SnapshotStatement) RestoreApproval(target, safety *SnapshotCheckpoint) (RestoreApproval, error) {
	if s.Owner.Validate() != nil || !ValidBindingID(s.DeviceID) || !ValidBindingID(s.MountID) || !ValidBindingID(s.SessionID) || !ValidSnapshotRequestID(s.OperationID) {
		return RestoreApproval{}, api.ErrInvalid
	}
	type ref struct {
		ID       string
		Seq      uint64
		Manifest string
	}
	var refs [2]ref
	for i, cp := range []*SnapshotCheckpoint{target, safety} {
		if cp == nil || !ValidBindingID(cp.ID) || cp.SessionID != s.SessionID || cp.TargetKind != "CLIENT_EDGE" || cp.TargetID != s.MountID || !ValidCommandHash(cp.ManifestDigest) || cp.Kind != "PRE_REWIND_SAFETY" && (i == 1 || cp.Kind != "STEP") {
			return RestoreApproval{}, api.ErrInvalid
		}
		refs[i] = ref{cp.ID, cp.SeqNo, cp.ManifestDigest}
	}
	cmd := struct {
		Owner                             api.Scope
		Device, Mount, Session, Operation string
		Target, Safety                    ref
	}{s.Owner, s.DeviceID, s.MountID, s.SessionID, s.OperationID, refs[0], refs[1]}
	raw, err := json.Marshal(cmd)
	if err != nil {
		return RestoreApproval{}, err
	}
	digest := sha256.Sum256(append([]byte("lamp:edge:owner-restore:v1\n"), raw...))
	return RestoreApproval{CommandHash: hex.EncodeToString(digest[:]), SafetySeqNo: safety.SeqNo}, nil
}
