package guestd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/snapshot/shadow"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const workspaceSnapshotPath = "/v1/workspace/snapshot"

func (c *Client) WorkspaceSnapshot(ctx context.Context, q wire.SnapshotRequest) (wire.SnapshotResult, error) {
	var out wire.SnapshotResult
	if err := q.Validate(); err != nil {
		return out, err
	}
	req, err := json.Marshal(q)
	if err != nil {
		return out, err
	}
	res, err := c.do(ctx, "POST", workspaceSnapshotPath, bytes.NewReader(req))
	if err != nil {
		return out, err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, wire.MaxSnapshotReply+1))
	if err != nil {
		return out, err
	}
	if len(raw) > wire.MaxSnapshotReply {
		return out, api.ErrInvalid
	}
	err = json.Unmarshal(raw, &out)
	return out, err
}

// Snapshot admission excludes foreground requests and background guest jobs.
// All personal sessions share this computer and can write each other's files.
func (s *Server) workspaceSnapshot(w http.ResponseWriter, r *http.Request) {
	var q wire.SnapshotRequest
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
	d.DisallowUnknownFields()
	if d.Decode(&q) != nil || d.Decode(&struct{}{}) != io.EOF || q.Validate() != nil {
		writeError(w, api.ErrInvalid)
		return
	}
	if !s.lifecycleMu.TryLock() {
		writeError(w, api.ErrConflict)
		return
	}
	defer s.lifecycleMu.Unlock()
	s.mu.Lock()
	editsWorkspace := q.Action != "abandon"
	if s.frozen || editsWorkspace && (s.admitted > 0 || s.active > 0) {
		s.mu.Unlock()
		writeError(w, api.ErrConflict)
		return
	}
	s.frozen = editsWorkspace
	s.mu.Unlock()
	defer func() { s.mu.Lock(); s.frozen = false; s.mu.Unlock() }()
	out, err := journalWorkspaceSnapshot(r.Context(), s.cfg.StateDir, q, func(index, op string) (wire.SnapshotResult, error) {
		_, release, err := s.sessions.acquireForAgent(q.SessionID, "", "", q.AgentID, q.AgentVersion)
		if err != nil {
			return wire.SnapshotResult{}, err
		}
		defer release()
		if s.cfg.QuiesceGuestUsers {
			resume, err := quiesceGuestUsers(r.Context())
			if err != nil {
				return wire.SnapshotResult{}, err
			}
			defer resume()
		}
		return snapshotTree(r.Context(), s.cfg.StateDir, s.sessions.parent, q, s.cfg.EnableExec, index, op)
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, out)
}

func snapshotKey(namespace, value string) string {
	sum := sha256.Sum256([]byte(namespace + "\x00" + value))
	return hex.EncodeToString(sum[:])
}

type snapshotReceipt struct {
	Request wire.SnapshotRequest `json:"request"`
	Result  *wire.SnapshotResult `json:"result,omitempty"`
}

// ApplyWorkspaceSnapshot is called only by guestd or a quiesced owner-volume
// helper. sessions is a trusted pinned directory and state is daemon-private.
// The caller must hold exclusive admission until the result is committed.
func ApplyWorkspaceSnapshot(ctx context.Context, state string, sessions *os.File, q wire.SnapshotRequest, isolated bool) (wire.SnapshotResult, error) {
	return journalWorkspaceSnapshot(ctx, state, q, func(index, op string) (wire.SnapshotResult, error) {
		return snapshotTree(ctx, state, sessions, q, isolated, index, op)
	})
}

func snapshotTree(ctx context.Context, state string, sessions *os.File, q wire.SnapshotRequest, isolated bool, index, op string) (_ wire.SnapshotResult, err error) {
	ctx, span := telemetry.Start(ctx, "guestd.workspace.snapshot")
	defer func() { telemetry.End(span, err) }()
	var out wire.SnapshotResult
	// A purged source directory can still have immutable blobs shared by a
	// surviving branch. It must not authorize a fresh cross-session restore.
	if q.SourceSessionID != "" && q.SourceSessionID != q.SessionID {
		source, err := openWorkspaceDir(filepath.Join(pinnedDirPath(sessions), q.SourceSessionID))
		if err != nil {
			return out, api.ErrForbidden
		}
		if err := source.Close(); err != nil {
			return out, err
		}
	}
	workdir, err := openWorkspaceDir(filepath.Join(pinnedDirPath(sessions), q.SessionID))
	if err != nil {
		return out, err
	}
	defer workdir.Close()
	work, err := os.OpenRoot(pinnedDirPath(workdir))
	if err != nil {
		return out, err
	}
	defer work.Close()
	store, err := shadow.Open(filepath.Join(state, "shadow-cas"))
	if err != nil {
		return out, err
	}
	if isolated {
		store = store.WithOwnership(1000, 1000)
	}
	defer store.Close()
	check := func(session, digest string) error {
		_, err := os.Stat(filepath.Join(index, "member-"+snapshotKey(session, digest)))
		if errors.Is(err, os.ErrNotExist) {
			return api.ErrForbidden
		}
		return err
	}
	switch q.Action {
	case "capture":
		if q.PreviousDigest != "" {
			if err := check(q.SessionID, q.PreviousDigest); err != nil {
				return out, err
			}
		}
		res, err := store.Capture(ctx, work, op, q.PreviousDigest)
		if err != nil {
			return out, err
		}
		out = wire.SnapshotResult{Digest: res.Digest, AddedPaths: res.AddedPaths, ModifiedPaths: res.ModifiedPaths, DeletedPaths: res.DeletedPaths, Warnings: res.Warnings, LinesAdded: res.LinesAdded, LinesDeleted: res.LinesDeleted}
	case "restore":
		source := q.SourceSessionID
		if source == "" {
			source = q.SessionID
		}
		if err := check(source, q.TargetDigest); err != nil {
			return out, err
		}
		if err := check(q.SessionID, q.SafetyDigest); err != nil {
			return out, err
		}
		if err := store.Restore(ctx, work, q.TargetDigest, q.SafetyDigest); err != nil {
			return out, err
		}
		out.Digest = q.TargetDigest
	case "clone":
		if err := check(q.SourceSessionID, q.TargetDigest); err != nil {
			return out, err
		}
		if err := store.Clone(ctx, work, q.TargetDigest); err != nil {
			return out, err
		}
		out.Digest = q.TargetDigest
	}
	if _, err := writeSessionJSON(index, "member-"+snapshotKey(q.SessionID, out.Digest), []byte("1"), 0600); err != nil {
		return out, err
	}
	return out, nil
}
