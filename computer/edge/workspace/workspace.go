// Package workspace serves authenticated operations on one paired
// workspace. The os.Root handle is retained for the lifetime of the mount.
package workspace

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/computer/snapshot/shadow"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type Workspace struct {
	root          *os.Root
	owner         api.Scope
	device, mount string
	verifier      *identity.EdgeVerifier
	protected     []fs.FileInfo
	mutations     *shadow.Store
}

// Pass the paired credential's File.Stat result from its already-open descriptor.
// Its filesystem identity remains recognizable if the file is renamed into the mount.
func Open(dir string, owner api.Scope, deviceID, mountID string, verifier *identity.EdgeVerifier, protected ...fs.FileInfo) (*Workspace, error) {
	if dir == "" || owner.Validate() != nil || !edge.ValidBindingID(deviceID) || !edge.ValidBindingID(mountID) || verifier == nil {
		return nil, api.ErrInvalid
	}
	for _, entry := range protected {
		if entry == nil || !entry.Mode().IsRegular() || !os.SameFile(entry, entry) {
			return nil, api.ErrInvalid
		}
	}
	original, err := os.Lstat(dir)
	if err != nil {
		return nil, publicError(err)
	}
	if !original.IsDir() || original.Mode()&fs.ModeSymlink != 0 {
		return nil, api.ErrForbidden
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, publicError(err)
	}
	mounted, err := root.Stat(".")
	if err != nil || !os.SameFile(original, mounted) {
		root.Close()
		return nil, api.ErrForbidden
	}
	return &Workspace{root: root, owner: owner, device: deviceID, mount: mountID, verifier: verifier, protected: slices.Clone(protected)}, nil
}

func (w *Workspace) Close() error {
	if w.mutations != nil {
		return errors.Join(w.mutations.Close(), w.root.Close())
	}
	return w.root.Close()
}

// EnableWrites is called once at startup when the local owner opts in.
// It binds the private mutation journal to the retained directory.
func (w *Workspace) EnableWrites(privateCAS string) error {
	if w.mutations != nil {
		return api.ErrConflict
	}
	store, err := shadow.Open(privateCAS)
	if err != nil {
		return err
	}
	if err := store.CheckMutationRoot(w.root); err != nil {
		store.Close()
		return err
	}
	w.mutations, err = store.WithProtectedFiles(w.protected...)
	if err != nil {
		store.Close()
	}
	return err
}

// OpenExecRoot gives the local command handler an independent handle for the
// exact mount and signed request. The caller owns local approval and deadline.
func (w *Workspace) OpenExecRoot(r edge.Request) (*os.Root, error) {
	if r.Operation != edge.Exec || r.Owner != w.owner || r.DeviceID != w.device || r.MountID != w.mount {
		return nil, api.ErrForbidden
	}
	if _, err := w.verifier.VerifyEdgePassport(r); err != nil {
		return nil, err
	}
	return w.root.OpenRoot(".")
}

func publicError(err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return fs.ErrNotExist
	}
	return api.ErrForbidden
}

func (w *Workspace) Execute(ctx context.Context, r edge.Request) (edge.Response, error) {
	if err := ctx.Err(); err != nil {
		return edge.Response{}, err
	}
	if r.Owner != w.owner || r.DeviceID != w.device || r.MountID != w.mount {
		return edge.Response{}, api.ErrForbidden
	}
	c, err := w.verifier.VerifyEdgePassport(r)
	if err != nil {
		return edge.Response{}, err
	}
	ctx, cancel := context.WithDeadline(ctx, c.VerifiedDeadline())
	defer cancel()
	switch r.Operation {
	case edge.Write, edge.Delete:
		if w.mutations == nil {
			return edge.Response{}, api.ErrForbidden
		}
		cp, err := w.mutations.ApplyEdgeMutation(ctx, w.root, r)
		if err != nil {
			return edge.Response{}, err
		}
		return edge.Response{Checkpoint: &cp}, nil
	case edge.List, edge.Read:
	default:
		return edge.Response{}, api.ErrForbidden
	}
	dir := r.Operation == edge.List
	f, info, err := w.openChecked(r.Path, dir)
	if err != nil {
		return edge.Response{}, err
	}
	defer f.Close()
	var out edge.Response
	if dir {
		out, err = w.list(ctx, r.Path, f)
	} else {
		out, err = read(ctx, f, info)
	}
	if err != nil {
		return edge.Response{}, err
	}
	if err := ctx.Err(); err != nil {
		return edge.Response{}, err
	}
	return out, nil
}

func (w *Workspace) openChecked(name string, wantDir bool) (*os.File, fs.FileInfo, error) {
	// Root scopes both lookup and open at kernel level even if a local process
	// replaces an ancestor during this check. Also reject in-root symlink aliases.
	for parent := path.Dir(name); parent != "."; parent = path.Dir(parent) {
		_, err := security.WorkspaceEntryInfo(w.root, filepath.FromSlash(parent), true)
		if err != nil {
			return nil, nil, publicError(err)
		}
	}
	local := filepath.FromSlash(name)
	original, err := security.WorkspaceEntryInfo(w.root, local, wantDir)
	if err != nil {
		return nil, nil, publicError(err)
	}
	f, err := w.root.OpenFile(local, os.O_RDONLY|readFlags(), 0)
	if err != nil {
		return nil, nil, publicError(err)
	}
	info, err := f.Stat()
	if err != nil || !os.SameFile(original, info) || (!wantDir && (!info.Mode().IsRegular() || !singleLink(f, info))) {
		f.Close()
		return nil, nil, api.ErrForbidden
	}
	for _, private := range w.protected {
		if os.SameFile(info, private) {
			f.Close()
			return nil, nil, api.ErrForbidden
		}
	}
	return f, info, nil
}

func read(ctx context.Context, f *os.File, info fs.FileInfo) (edge.Response, error) {
	buf := make([]byte, 0, min(info.Size(), edge.MaxReadBytes))
	var chunk [32 << 10]byte
	for len(buf) <= edge.MaxReadBytes {
		if err := ctx.Err(); err != nil {
			return edge.Response{}, err
		}
		n, err := f.Read(chunk[:min(len(chunk), edge.MaxReadBytes+1-len(buf))])
		buf = append(buf, chunk[:n]...)
		if err == io.EOF {
			break
		}
		if err != nil {
			return edge.Response{}, publicError(err)
		}
	}
	clipped := len(buf) > edge.MaxReadBytes
	return edge.Response{Content: buf[:min(len(buf), edge.MaxReadBytes)], Truncated: clipped}, nil
}

func (w *Workspace) list(ctx context.Context, name string, dir *os.File) (edge.Response, error) {
	entries, err := dir.ReadDir(edge.MaxEntries + 1)
	if err != nil && err != io.EOF {
		return edge.Response{}, publicError(err)
	}
	out := edge.Response{Entries: make([]edge.Entry, 0, min(len(entries), edge.MaxEntries)), Truncated: len(entries) > edge.MaxEntries}
	for _, entry := range entries[:min(edge.MaxEntries, len(entries))] {
		if err := ctx.Err(); err != nil {
			return edge.Response{}, err
		}
		child := path.Join(name, entry.Name())
		if !edge.ValidPath(child) || (!entry.IsDir() && !entry.Type().IsRegular()) {
			continue
		}
		// DirEntry.Info may perform another lookup by absolute path. Open under
		// the same root and check the descriptor before exposing metadata.
		f, info, err := w.openChecked(child, entry.IsDir())
		if err != nil {
			continue
		}
		f.Close()
		item := edge.Entry{Name: entry.Name(), Directory: info.IsDir()}
		if !item.Directory {
			item.Size = info.Size()
		}
		out.Entries = append(out.Entries, item)
	}
	slices.SortFunc(out.Entries, func(a, b edge.Entry) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}
