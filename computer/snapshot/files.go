package snapshot

import (
	"archive/tar"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Pack exports a quiesced, trusted volume root. A bounded sorted walk gives
// repeatable archives while refusing symlinks, special files and hard links.
func Pack(ctx context.Context, root string, dst io.Writer, limits Limits) error {
	return pack(ctx, root, dst, limits, false)
}

// PackGuest exports only the two managed directories of a frozen guest disk.
// Filesystem housekeeping entries on the volume root belong to the node.
func PackGuest(ctx context.Context, root string, dst io.Writer, limits Limits) error {
	return pack(ctx, root, dst, limits, true)
}

// PrivateGuestPath identifies daemon-owned metadata inside the portable
// workspace. A session's own .lamp directory is outside this namespace.
// Call only with a validated, slash-separated archive name.
func PrivateGuestPath(name string) bool {
	return name == "workspace/.lamp" || strings.HasPrefix(name, "workspace/.lamp/")
}

// ChromiumRuntimeLink identifies the three process-local links in the managed
// browser profile. Chromium recreates them for its new process after cold
// restore. Callers use this only when exporting a link, never when importing.
func ChromiumRuntimeLink(name string) bool {
	file, ok := strings.CutPrefix(name, "workspace/browser-profile/")
	if !ok {
		return false
	}
	switch file {
	case "SingletonCookie", "SingletonLock", "SingletonSocket":
		return true
	}
	return false
}

func pack(ctx context.Context, root string, dst io.Writer, limits Limits, guest bool) error {
	l, err := limits.bounded()
	if err != nil {
		return err
	}
	if dst == nil {
		return errArchive
	}
	r, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer r.Close()
	m := inventory(l)
	t := tar.NewWriter(dst)
	var walk func(string) error
	walk = func(parent string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		room := l.MaxEntries - m.entries
		entries, err := packEntries(r, parent, room, guest)
		if err != nil {
			return err
		}
		if len(entries) > room {
			return errLimit
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			name := entry.Name()
			if parent != "." {
				name = parent + "/" + name
			}
			local := filepath.FromSlash(name)
			st, err := r.Lstat(local)
			if err != nil {
				return err
			}
			if guest && st.Mode()&fs.ModeSymlink != 0 && ChromiumRuntimeLink(name) {
				continue
			}
			if !st.IsDir() && !st.Mode().IsRegular() {
				return errArchive
			}
			h, err := tar.FileInfoHeader(st, "")
			if err != nil {
				return err
			}
			h.Name = name
			if name == "workspace" && st.IsDir() {
				h.Mode &^= 01000 // guestd reinstates the managed workspace's sticky bit at boot
			}
			h, err = m.add(h)
			if err != nil {
				return err
			}
			if err := t.WriteHeader(h); err != nil {
				return err
			}
			if st.IsDir() {
				if err := walk(name); err != nil {
					return err
				}
				continue
			}
			if err := packFile(ctx, r, local, st, t); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk("."); err != nil {
		return err
	}
	return errors.Join(t.Close(), ctx.Err())
}

func packEntries(r *os.Root, parent string, room int, guest bool) ([]fs.DirEntry, error) {
	if guest && parent == "." {
		var roots []fs.DirEntry
		for _, name := range []string{".lamp-state", "workspace"} {
			st, err := r.Lstat(name)
			if err != nil {
				return nil, err
			}
			if !st.IsDir() {
				return nil, errArchive
			}
			roots = append(roots, fs.FileInfoToDirEntry(st))
		}
		return roots, nil
	}
	dir, err := r.Open(filepath.FromSlash(parent))
	if err != nil {
		return nil, err
	}
	entries, readErr := dir.ReadDir(room + 1)
	closeErr := dir.Close()
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return nil, readErr
	}
	slices.SortFunc(entries, func(a, b fs.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	return entries, closeErr
}

func packFile(ctx context.Context, r *os.Root, path string, original fs.FileInfo, dst io.Writer) error {
	f, err := r.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() || !os.SameFile(original, st) || st.Size() != original.Size() || !singleLink(f, st) {
		return errArchive
	}
	_, err = io.CopyN(dst, contextReader{ctx, f}, st.Size())
	if err != nil {
		return err
	}
	var extra [1]byte
	if n, err := f.Read(extra[:]); n != 0 || err != io.EOF {
		return errArchive
	}
	return nil
}

// Unpack restores into an existing empty, private staging directory. The
// caller owns the staging directory and publishes it only after success.
func Unpack(ctx context.Context, src io.Reader, root string, limits Limits) error {
	l, err := limits.bounded()
	if err != nil {
		return err
	}
	r, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer r.Close()
	f, err := r.Open(".")
	if err != nil {
		return err
	}
	items, readErr := f.ReadDir(1)
	closeErr := f.Close()
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return readErr
	}
	if closeErr != nil {
		return closeErr
	}
	if len(items) != 0 {
		return errArchive
	}
	type directory struct {
		name  string
		mode  fs.FileMode
		mtime time.Time
	}
	var dirs []directory
	created := map[string]bool{}
	err = visitTar(ctx, src, l, func(h *tar.Header, data io.Reader) error {
		parts := strings.Split(h.Name, "/")
		n := len(parts) - 1
		if h.Typeflag == tar.TypeDir {
			n++
		}
		for i := 1; i <= n; i++ {
			p := filepath.FromSlash(strings.Join(parts[:i], "/"))
			if !created[p] {
				if err := r.Mkdir(p, 0700); err != nil {
					return err
				}
				created[p] = true
			}
		}
		local := filepath.FromSlash(h.Name)
		mode := fs.FileMode(h.Mode) & 0777
		if h.Typeflag == tar.TypeDir {
			dirs = append(dirs, directory{local, mode, h.ModTime})
			return nil
		}
		out, err := r.OpenFile(local, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		_, err = io.CopyN(out, data, h.Size)
		if err == nil {
			err = out.Chmod(mode)
		}
		err = errors.Join(err, out.Close())
		if err == nil && !h.ModTime.IsZero() {
			err = os.Chtimes(filepath.Join(root, local), h.ModTime, h.ModTime)
		}
		return err
	})
	if err != nil {
		return err
	}
	// Arbitrary input order is legal. Apply child directory permissions first.
	slices.SortFunc(dirs, func(a, b directory) int { return len(b.name) - len(a.name) })
	for _, d := range dirs {
		if err := ctx.Err(); err != nil {
			return err
		}
		dir, err := r.Open(d.name)
		if err != nil {
			return err
		}
		err = errors.Join(dir.Chmod(d.mode), dir.Close())
		if err != nil {
			return err
		}
		if !d.mtime.IsZero() {
			if err := os.Chtimes(filepath.Join(root, d.name), d.mtime, d.mtime); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}
