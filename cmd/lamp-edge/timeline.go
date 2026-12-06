package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/computer/edge/workspace"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type localSnapshotClient struct {
	dir, origin string
	http        *http.Client
	s           edge.SnapshotStatement
	key         ed25519.PrivateKey
}

const restoreMutation = "restore-mutation"

func (c *localSnapshotClient) exchange(ctx context.Context, action string, cp *edge.SnapshotCheckpoint) (edge.SnapshotReply, error) {
	var ch edge.Challenge
	if err := post(ctx, c.http, c.origin, "/challenge", edge.ChallengeRequest{DeviceID: c.s.DeviceID}, &ch); err != nil {
		return edge.SnapshotReply{}, err
	}
	q := c.s
	q.Action, q.Nonce, q.ExpiresAt, q.Receipt = action, ch.Nonce, ch.ExpiresAt, cp
	proof := edge.SnapshotProof{Statement: q, Signature: ed25519.Sign(c.key, q.ProofMessage())}
	verifiedAt := time.Now()
	if !proof.Verify(c.key.Public().(ed25519.PublicKey), verifiedAt) {
		return edge.SnapshotReply{}, api.ErrForbidden
	}
	var reply edge.SnapshotReply
	err := post(ctx, c.http, c.origin, "/local-snapshots", proof, &reply)
	if err == nil && !reply.ValidUntil.IsZero() {
		if reply.ValidUntil.After(ch.ExpiresAt) {
			return edge.SnapshotReply{}, api.ErrForbidden
		}
		reply.ValidUntil = verifiedAt.Add(reply.ValidUntil.Sub(verifiedAt))
	}
	return reply, err
}

func (c *localSnapshotClient) pinName(id string) string {
	h := sha256.Sum256([]byte(c.s.DeviceID + "\n" + c.s.MountID + "\n" + c.s.SessionID + "\n" + id))
	return "checkpoint-" + hex.EncodeToString(h[:]) + ".json"
}

func (c *localSnapshotClient) matches(cp *edge.SnapshotCheckpoint, kind string) bool {
	if cp == nil || cp.Kind != kind || cp.TargetKind != "CLIENT_EDGE" || cp.TargetID != c.s.MountID || cp.SessionID != c.s.SessionID || !edge.ValidBindingID(cp.ID) || len(cp.ManifestDigest) != 64 {
		return false
	}
	_, err := hex.DecodeString(cp.ManifestDigest)
	return err == nil && strings.ToLower(cp.ManifestDigest) == cp.ManifestDigest
}

func (c *localSnapshotClient) pinned(cp *edge.SnapshotCheckpoint, kind string) bool {
	if !c.matches(cp, kind) {
		return false
	}
	var local edge.SnapshotCheckpoint
	return readPrivate(c.dir, c.pinName(cp.ID), &local) == nil && c.matches(&local, kind) && local.ID == cp.ID && local.SeqNo == cp.SeqNo && local.ManifestDigest == cp.ManifestDigest
}

func (c *localSnapshotClient) capture(ctx context.Context, t *workspace.LocalTimeline, id, kind, previous string, seq uint64) (edge.SnapshotCheckpoint, error) {
	name := c.pinName(id)
	var cp edge.SnapshotCheckpoint
	if err := readPrivate(c.dir, name, &cp); err == nil {
		if !c.matches(&cp, kind) || cp.ID != id {
			return cp, api.ErrConflict
		}
		return cp, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return cp, err
	}
	cp = edge.SnapshotCheckpoint{ID: id, Kind: kind, SessionID: c.s.SessionID, SeqNo: seq, TargetID: c.s.MountID, TargetKind: "CLIENT_EDGE"}
	cp, err := t.Capture(ctx, name, previous, cp)
	if err != nil {
		return cp, err
	}
	return cp, savePrivate(c.dir, name, cp)
}

func localSnapshot(ctx context.Context, dir, command, path, alias, sid, op, approvedHash string, local bool, client *http.Client, out io.Writer) (err error) {
	if !edge.ValidBindingID(sid) || op != "" && !edge.ValidSnapshotRequestID(op) || approvedHash != "" && !edge.ValidCommandHash(approvedHash) {
		return api.ErrInvalid
	}
	switch command {
	case "checkpoint":
		if approvedHash != "" {
			return api.ErrInvalid
		}
	case "restore":
	case restoreMutation:
		if !edge.ValidBindingID(op) {
			return api.ErrInvalid
		}
	default:
		return api.ErrInvalid
	}
	ctx, span := telemetry.Start(ctx, "edge.workspace.snapshot")
	defer func() { telemetry.End(span, err) }()
	guard, err := lockState(dir)
	if err != nil {
		return err
	}
	defer guard.Close()
	var p pairing
	credential, err := readPrivateIdentity(dir, credentialFile, &p)
	if err != nil {
		return err
	}
	if !p.valid() || !edge.ValidBindingID(p.DeviceID) {
		return api.ErrForbidden
	}
	origin, err := gatewayOrigin(p.Gateway, local)
	if err != nil {
		return err
	}
	root, err := resolveRoot(dir, path)
	if err != nil {
		return err
	}
	if alias == "" {
		alias = strings.ToLower(filepath.Base(root))
	}
	if !mountAlias.MatchString(alias) {
		return api.ErrInvalid
	}
	var expected string
	if err = readPrivate(dir, mountRecord(p.DeviceID, alias), &expected); err != nil || expected != root {
		return errors.New("choose a workspace previously registered on this device with the same alias")
	}
	mount := edge.MountID(p.DeviceID, alias)
	if op == "" {
		op = rand.Text()
	}
	c := localSnapshotClient{dir: dir, origin: origin, http: client, key: ed25519.NewKeyFromSeed(p.Seed), s: edge.SnapshotStatement{Owner: api.Scope{TenantID: p.TenantID, UserID: p.UserID}, DeviceID: p.DeviceID, MountID: mount, SessionID: sid, OperationID: op}}
	privateDir := filepath.Join(dir, "shadow-"+mount)
	if err = prepareDirectory(privateDir); err != nil {
		return err
	}
	t, err := workspace.OpenLocalTimeline(root, privateDir, credential)
	if err != nil {
		return err
	}
	defer t.Close()
	if command == restoreMutation {
		// A local edit can be recovered after a lost tool response. Check the
		// binding again before applying any change under the exclusive profile lock.
		permit, err := c.exchange(ctx, edge.SnapshotHead, nil)
		if err != nil {
			return err
		}
		if !permit.ValidUntil.After(time.Now()) || permit.ValidUntil.After(time.Now().Add(time.Minute)) {
			return api.ErrForbidden
		}
		apply, cancel := context.WithDeadline(ctx, permit.ValidUntil)
		defer cancel()
		plan, err := t.RestoreMutation(apply, c.s.Owner, c.s.DeviceID, mount, sid, op, approvedHash)
		if err != nil {
			return err
		}
		if !plan.Applied {
			fmt.Fprintf(out, "Review restore of %q in workspace %q for session %q, checkpoint %q.\nTarget SHA-256 %s, safety SHA-256 %s.\nTo restore this file, repeat the command with --approve-sha256 %s\n", plan.Path, alias, sid, op, plan.TargetDigest, plan.SafetyDigest, plan.CommandHash)
			return nil
		}
		fmt.Fprintf(out, "Restored %q from edit checkpoint %s.\n", plan.Path, op)
		return nil
	}
	fmt.Fprintf(out, "Local %s request %s for workspace %q.\n", command, op, alias)
	if command == "checkpoint" {
		head, err := c.exchange(ctx, edge.SnapshotHead, nil)
		if err != nil {
			return err
		}
		cp, err := c.capture(ctx, t, edge.MountID(sid, "snapshot-"+op), "STEP", head.PreviousDigest, head.SeqNo)
		if err != nil {
			return err
		}
		if _, err = c.exchange(ctx, edge.SnapshotSave, &cp); err != nil {
			return err
		}
		fmt.Fprintf(out, "Published checkpoint %s at conversation position %d.\n", cp.ID, cp.SeqNo)
		return nil
	}
	plan, err := c.exchange(ctx, edge.RestorePlan, nil)
	if err != nil {
		return err
	}
	if !c.pinned(plan.Target, "STEP") && !c.pinned(plan.Target, "PRE_REWIND_SAFETY") {
		return errors.New("selected checkpoint does not match this device's private record")
	}
	if plan.Complete {
		fmt.Fprintln(out, "The rewind is already complete.")
		return nil
	}
	if plan.Safety == nil {
		if !edge.ValidBindingID(plan.SafetyID) {
			return api.ErrInvalid
		}
		cp, err := c.capture(ctx, t, plan.SafetyID, "PRE_REWIND_SAFETY", plan.Target.ManifestDigest, plan.SeqNo)
		if err != nil {
			return err
		}
		if _, err = c.exchange(ctx, edge.RestoreSafety, &cp); err != nil {
			return err
		}
	}
	// Recheck the pairing, live binding, policy and pending approval just before
	// applying a local manifest. Device reads and remote tooling never enter here.
	permit, err := c.exchange(ctx, edge.RestorePlan, nil)
	if err != nil {
		return err
	}
	if !c.pinned(permit.Target, plan.Target.Kind) || permit.Target.ID != plan.Target.ID || permit.Target.ManifestDigest != plan.Target.ManifestDigest {
		return api.ErrConflict
	}
	if permit.Complete {
		return nil
	}
	if !c.pinned(permit.Safety, "PRE_REWIND_SAFETY") || permit.SafetyID != permit.Safety.ID {
		return api.ErrForbidden
	}
	approval, err := c.s.RestoreApproval(permit.Target, permit.Safety)
	if err != nil {
		return err
	}
	if approvedHash == "" {
		fmt.Fprintf(out, "Review local restore for owner %q / %q, device %q, session %q, directory %q.\nTarget %s SHA-256 %s; safety %s SHA-256 %s.\nTo apply this restore, repeat the command with --approve-sha256 %s\n", p.TenantID, p.UserID, p.DeviceID, sid, root, permit.Target.ID, permit.Target.ManifestDigest, permit.Safety.ID, permit.Safety.ManifestDigest, approval.CommandHash)
		return nil
	}
	if approvedHash != approval.CommandHash {
		return api.ErrForbidden
	}
	c.s.Approval = &approval
	permit, err = c.exchange(ctx, edge.RestoreAuthorize, nil)
	if err != nil {
		return err
	}
	actual, err := c.s.RestoreApproval(permit.Target, permit.Safety)
	if err != nil || actual != approval {
		return api.ErrForbidden
	}
	if permit.Complete {
		return nil
	}
	if !permit.ValidUntil.After(time.Now()) || permit.ValidUntil.After(time.Now().Add(time.Minute)) {
		return api.ErrForbidden
	}
	receipt := "restore-" + c.pinName(op)
	var applied string
	if err = readPrivate(dir, receipt, &applied); errors.Is(err, os.ErrNotExist) {
		// Persist the owner's exact approved intent first. After a mid-restore
		// crash, the CAS only reconciles entries matching the target or safety.
		intent := "intent-" + receipt
		var previous string
		if err = readPrivate(dir, intent, &previous); errors.Is(err, os.ErrNotExist) {
			err = savePrivate(dir, intent, approvedHash)
		} else if err == nil && previous != approvedHash {
			return api.ErrConflict
		}
		if err != nil {
			return err
		}
		apply, done := context.WithDeadline(ctx, permit.ValidUntil)
		err = t.Restore(apply, permit.Target.ManifestDigest, permit.Safety.ManifestDigest)
		done()
		if err != nil {
			return err
		}
		if err = savePrivate(dir, receipt, approvedHash); err != nil {
			return err
		}
		telemetry.AuditEdgeReceipt(ctx, approvedHash)
	} else if err != nil {
		return err
	} else if applied != approvedHash {
		return api.ErrConflict
	}

	if _, err = c.exchange(ctx, edge.RestoreComplete, permit.Target); err != nil {
		return err
	}
	fmt.Fprintf(out, "Restored checkpoint %s. Safety checkpoint %s is available.\n", permit.Target.ID, permit.Safety.ID)
	return nil
}
