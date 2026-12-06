package workspace

import (
	"context"
	"io/fs"
	"os"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/computer/snapshot/shadow"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// LocalTimeline is constructed only by an interactive device-owner command.
type LocalTimeline struct {
	work *os.Root
	cas  *shadow.Store
}

func OpenLocalTimeline(path, privateCAS string, credential fs.FileInfo) (*LocalTimeline, error) {
	if credential == nil {
		return nil, api.ErrForbidden
	}
	st, err := os.Lstat(path)
	if err != nil || !st.IsDir() || st.Mode()&fs.ModeSymlink != 0 {
		return nil, api.ErrForbidden
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	mounted, err := root.Stat(".")
	if err != nil || !os.SameFile(st, mounted) {
		root.Close()
		return nil, api.ErrForbidden
	}
	store, err := shadow.Open(privateCAS)
	if err != nil {
		root.Close()
		return nil, err
	}
	private, err := store.WithProtectedFiles(credential)
	if err != nil {
		root.Close()
		store.Close()
		return nil, err
	}
	return &LocalTimeline{root, private}, nil
}

func (t *LocalTimeline) Close() { t.cas.Close(); t.work.Close() }

func (t *LocalTimeline) Capture(ctx context.Context, key, previous string, cp rewind.Checkpoint) (rewind.Checkpoint, error) {
	ctx, span := telemetry.Start(ctx, "edge.shadow.capture")
	result, err := t.cas.Capture(ctx, t.work, key, previous)
	telemetry.End(span, err)
	if err != nil {
		return rewind.Checkpoint{}, err
	}
	cp.ManifestDigest = result.Digest
	cp.FilesChangedCount = len(result.AddedPaths) + len(result.ModifiedPaths) + len(result.DeletedPaths)
	cp.LinesAdded, cp.LinesDeleted = result.LinesAdded, result.LinesDeleted
	return cp, nil
}

func (t *LocalTimeline) Restore(ctx context.Context, target, safety string) error {
	ctx, span := telemetry.Start(ctx, "edge.shadow.restore")
	err := t.cas.Restore(ctx, t.work, target, safety)
	telemetry.End(span, err)
	return err
}

// RestoreMutation previews a file-specific rewind. Applying it requires the
// exact digest previously shown by the owner's local CLI.
func (t *LocalTimeline) RestoreMutation(ctx context.Context, owner api.Scope, device, mount, session, id, approved string) (shadow.MutationPlan, error) {
	return t.cas.RestoreEdgeMutation(ctx, t.work, owner, device, mount, session, id, approved)
}
