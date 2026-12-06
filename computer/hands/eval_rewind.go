package hands

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/snapshot/shadow"
)

// EvaluateWorkspaceRewind uses only a private temporary workspace and the
// production Shadow CAS file reader, immutable manifests and restore preflight.
func EvaluateWorkspaceRewind(ctx context.Context, run wire.EvalRewindOperation) (evidence wire.EvalRewindEvidence, err error) {
	work, err := os.MkdirTemp("", "lamp-eval-rewind-")
	if err != nil {
		return evidence, err
	}
	defer os.RemoveAll(work)
	dir := filepath.Join(work, "checkout")
	if err = os.MkdirAll(filepath.Join(dir, ".git"), 0700); err != nil {
		return evidence, err
	}
	writable := func(name, s string) error {
		return os.WriteFile(filepath.Join(dir, filepath.FromSlash(name)), []byte(s), 0600)
	}
	if err = writable("notes", "verified\n"); err != nil {
		return evidence, err
	}
	if err = writable(".git/HEAD", "ref: refs/heads/main\n"); err != nil {
		return evidence, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return evidence, err
	}
	defer root.Close()
	archive, err := shadow.Open(filepath.Join(work, "objects"))
	if err != nil {
		return evidence, err
	}
	defer archive.Close()
	target, err := archive.Capture(ctx, root, "initial", "")
	if err != nil {
		return evidence, err
	}
	if err = writable("notes", "abandoned\n"); err != nil {
		return evidence, err
	}
	if err = writable(".git/HEAD", "ref: refs/heads/review\n"); err != nil {
		return evidence, err
	}
	var safety string
	if err = run(target.Digest, func(ctx context.Context, q wire.SnapshotRequest) (wire.SnapshotResult, error) {
		var out wire.SnapshotResult
		switch q.Action {
		case "capture":
			m, err := archive.Capture(ctx, root, q.OperationID, target.Digest)
			if err != nil {
				return out, err
			}
			safety = m.Digest
			out.Digest = safety
		case "restore":
			if q.TargetDigest != target.Digest || q.SafetyDigest != safety || safety == "" {
				return out, api.ErrConflict
			}
			if err := archive.Restore(ctx, root, q.TargetDigest, q.SafetyDigest); err != nil {
				return out, err
			}
			out.Digest = q.TargetDigest
		default:
			return out, api.ErrInvalid
		}
		return out, nil
	}); err != nil {
		return evidence, err
	}
	content, err := os.ReadFile(filepath.Join(dir, "notes"))
	if err != nil {
		return evidence, err
	}
	head, err := os.ReadFile(filepath.Join(dir, ".git", "HEAD"))
	if err != nil {
		return evidence, err
	}
	evidence.FileSHA256 = fmt.Sprintf("%x", sha256.Sum256(content))
	evidence.GitHead = string(head)
	evidence.DistinctSafety = target.Digest != "" && safety != "" && safety != target.Digest
	return evidence, nil
}
