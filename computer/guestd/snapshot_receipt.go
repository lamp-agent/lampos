package guestd

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/snapshot/shadow"
)

func readSnapshotRecord(root *os.Root, name string, limit int) ([]byte, error) {
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > limit {
		return nil, api.ErrInvalid
	}
	return raw, nil
}

func sameSnapshotOperation(saved, requested wire.SnapshotRequest) bool {
	// Rechecking policy may yield a newer blueprint during reconciliation.
	// Each actual invocation has already been authenticated for its revision.
	saved.AgentVersion = requested.AgentVersion
	return saved == requested
}

// Hold an OS-owned lock through the final synced receipt. A replacement
// process cannot admit a late writer between inspection and a durable fence.
// Fencing needs only the private journal, even if the working tree or CAS is
// damaged. Never interpret a missing blob as proof a mutation completed.
func journalWorkspaceSnapshot(ctx context.Context, state string, q wire.SnapshotRequest, apply func(string, string) (wire.SnapshotResult, error)) (wire.SnapshotResult, error) {
	var out wire.SnapshotResult
	if err := q.Validate(); err != nil {
		return out, err
	}
	index := filepath.Join(state, "snapshot-receipts")
	if err := os.Mkdir(index, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return out, err
	}
	if err := syncDirectory(state); err != nil {
		return out, err
	}
	root, err := os.OpenRoot(index)
	if err != nil {
		return out, err
	}
	defer root.Close()
	lock, err := shadow.LockJournal(ctx, root)
	if err != nil {
		return out, err
	}
	defer lock.Close()
	op := snapshotKey(q.SessionID, q.OperationID)
	abandon := q.Action == "abandon"
	if abandon {
		q.Action, q.AbandonAction = q.AbandonAction, ""
	}
	save := func(name string, value any) error {
		b, err := json.Marshal(value)
		if err != nil {
			return err
		}
		_, err = writeSessionJSON(index, name, b, 0600)
		return err
	}
	// A separate terminal record also preserves a damaged original receipt
	// for diagnosis when the owner acknowledges an uncertain workspace.
	fence := op + ".abandoned"
	marker, err := readSnapshotRecord(root, fence, 8192)
	if err == nil {
		var saved wire.SnapshotRequest
		if !abandon || json.Unmarshal(marker, &saved) != nil || !sameSnapshotOperation(saved, q) {
			return out, api.ErrConflict
		}
		return wire.SnapshotResult{FenceOutcome: wire.SnapshotAbandoned}, syncDirectory(index)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return out, err
	}
	name := op + ".json"
	raw, err := readSnapshotRecord(root, name, wire.MaxSnapshotReply+(8<<10))
	missing := errors.Is(err, os.ErrNotExist)
	if err != nil && !missing && !(abandon && errors.Is(err, api.ErrInvalid)) {
		return out, err
	}
	if !missing {
		var r snapshotReceipt
		valid := err == nil && json.Unmarshal(raw, &r) == nil && r.Request.Validate() == nil
		if valid {
			if !sameSnapshotOperation(r.Request, q) {
				return out, api.ErrConflict
			}
			if r.Result != nil {
				if q.Action == "capture" || r.Result.Digest == q.TargetDigest {
					if !abandon {
						return *r.Result, syncDirectory(index)
					}
					return wire.SnapshotResult{FenceOutcome: wire.SnapshotApplied, Digest: r.Result.Digest}, syncDirectory(index)
				}
				if !abandon {
					return out, api.ErrConflict
				}
			}
		} else if !abandon {
			return out, api.ErrConflict
		}
	}
	if abandon {
		if err := save(fence, q); err != nil {
			return out, err
		}
		return wire.SnapshotResult{FenceOutcome: wire.SnapshotAbandoned}, nil
	}
	if missing {
		if err := save(name, snapshotReceipt{Request: q}); err != nil {
			return out, err
		}
	}
	out, err = apply(index, op)
	if err != nil {
		return out, err
	}
	return out, save(name, snapshotReceipt{Request: q, Result: &out})
}
