package guestd

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

// The isolated helper returns only fixed status codes to the controller.
// Docker reserves 125–127 and timeout(1) uses 124 for a deadline.
var volumeErrors = map[int]error{
	64:  api.ErrInvalid,
	73:  api.ErrConflict,
	77:  api.ErrForbidden,
	124: context.DeadlineExceeded,
}

func SnapshotVolumeExitCode(err error) int {
	for code, cause := range volumeErrors {
		if errors.Is(err, cause) {
			return code
		}
	}
	return 1
}

func SnapshotVolumeError(code int) error { return volumeErrors[code] }

// SnapshotVolume is the fixed-purpose entry point in the trusted Docker image.
// The service mounts only the validated owner's volume in this helper.
func SnapshotVolume(ctx context.Context, input io.Reader, output io.Writer) error {
	const sessions = "/home/lamp/workspace/sessions"
	var q wire.SnapshotRequest
	raw, err := io.ReadAll(io.LimitReader(input, 8193))
	if err != nil || len(raw) > 8192 || json.Unmarshal(raw, &q) != nil || q.Validate() != nil {
		return api.ErrInvalid
	}
	parent, err := openWorkspaceDir(sessions)
	if err != nil {
		return err
	}
	defer parent.Close()
	state := filepath.Join(pinnedDirPath(parent), ".lamp-shadow-state")
	if err = os.Mkdir(state, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	dir, err := openWorkspaceDir(state)
	if err != nil {
		return err
	}
	defer dir.Close()
	info, err := dir.Stat()
	if err != nil || info.Mode().Perm() != 0700 {
		return api.ErrForbidden
	}
	out, err := journalWorkspaceSnapshot(ctx, pinnedDirPath(dir), q, func(index, op string) (wire.SnapshotResult, error) {
		cmd := exec.CommandContext(ctx, "/usr/bin/python3", "-I", "/opt/lamp/session.py", "--create-personal", q.SessionID, q.AgentID, strconv.Itoa(q.AgentVersion), "", "")
		cmd.Dir = "/"
		if err := cmd.Run(); err != nil {
			return wire.SnapshotResult{}, err
		}
		return snapshotTree(ctx, pinnedDirPath(dir), parent, q, true, index, op)
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(out)
}
