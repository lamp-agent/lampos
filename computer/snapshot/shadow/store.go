// Package shadow stores immutable, content-addressed snapshots outside the
// mounted workspace. Callers must serialize mutation and pin expected digests
// in canonical storage before permitting restore.
package shadow

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

const (
	MaxFileBytes = 25 << 20
	maxTreeBytes = 256 << 20
	maxEntries   = 8192
	maxManifest  = 8 << 20
)

var ErrIntegrity = errors.New("invalid shadow checkpoint or blob")
var ErrLimit = errors.New("shadow checkpoint exceeds limits")

type Entry struct {
	Path    string `json:"rel_path"`
	Mode    uint32 `json:"mode"`
	Size    int64  `json:"size"`
	MTimeNS int64  `json:"mtime_ns"`
	Digest  string `json:"sha256"`
}
type manifest struct {
	Version  int      `json:"version"`
	Files    []Entry  `json:"files"`
	Warnings []string `json:"warnings,omitempty"`
}
type Result struct {
	Digest        string   `json:"manifest_digest"`
	AddedPaths    []string `json:"added_paths,omitempty"`
	ModifiedPaths []string `json:"modified_paths,omitempty"`
	DeletedPaths  []string `json:"deleted_paths,omitempty"`
	LinesAdded    int      `json:"lines_added"`
	LinesDeleted  int      `json:"lines_deleted"`
	Warnings      []string `json:"warnings,omitempty"`
}

type fileOwner struct{ uid, gid int }
type Store struct {
	root    *os.Root
	owner   *fileOwner
	private []fs.FileInfo
}

// WithOwnership prepares restored and cloned files for the guest's unprivileged
// identity. The view and original share a single root handle.
func (s *Store) WithOwnership(uid, gid int) *Store {
	v := *s
	v.owner = &fileOwner{uid, gid}
	return &v
}

// WithProtectedFiles excludes local credentials by descriptor identity, even
// when a previously private file is moved into the workspace.
func (s *Store) WithProtectedFiles(files ...fs.FileInfo) (*Store, error) {
	for _, file := range files {
		if file == nil || !file.Mode().IsRegular() || !os.SameFile(file, file) {
			return nil, api.ErrInvalid
		}
	}
	v := *s
	v.private = append(slices.Clone(s.private), files...)
	return &v, nil
}
func (s *Store) isPrivate(st fs.FileInfo) bool {
	return slices.ContainsFunc(s.private, func(file fs.FileInfo) bool { return os.SameFile(file, st) })
}
func Open(privateDir string) (*Store, error) {
	// Refuse even configuration mistakes that point the private store into a
	// Git control directory. The final CAS component may not exist yet.
	parentName, err := filepath.EvalSymlinks(filepath.Dir(privateDir))
	if err != nil {
		return nil, err
	}
	parentName, err = filepath.Abs(parentName)
	if err != nil {
		return nil, err
	}
	if forbiddenRoot(filepath.Join(parentName, filepath.Base(privateDir)), false) {
		return nil, api.ErrForbidden
	}
	if err := os.Mkdir(privateDir, 0700); err == nil {
		parent, e := os.OpenRoot(filepath.Dir(privateDir))
		if e != nil {
			return nil, e
		}
		e = syncDirectory(parent)
		parent.Close()
		if e != nil {
			return nil, e
		}
	} else if !errors.Is(err, fs.ErrExist) {
		return nil, err
	}
	st, err := os.Lstat(privateDir)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() || runtime.GOOS != "windows" && st.Mode().Perm()&0077 != 0 {
		return nil, api.ErrForbidden
	}
	root, err := os.OpenRoot(privateDir)
	if err != nil {
		return nil, err
	}
	verified, err := root.Stat(".")
	if err != nil || !os.SameFile(st, verified) {
		root.Close()
		return nil, api.ErrForbidden
	}
	for _, name := range []string{"blobs", "manifests", "operations"} {
		if err = root.Mkdir(name, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
			root.Close()
			return nil, err
		}
		dir, e := openDir(root, name)
		if e != nil {
			root.Close()
			return nil, e
		}
		dir.Close()
	}
	if err = syncDirectory(root); err != nil {
		root.Close()
		return nil, err
	}
	return &Store{root: root}, nil
}
func (s *Store) Close() error { return s.root.Close() }

// Refuse a misconfigured mutable workspace containing the private CAS (or a
// mount inside the CAS). Check that the named locations still identify the
// retained handles before using their canonical names for this test.
func (s *Store) separate(work *os.Root) error {
	return s.checkRoots(work, false)
}

// CheckMutationRoot also checks host path components above the mounted root.
// Selecting a protected directory itself must not make its contents writable.
func (s *Store) CheckMutationRoot(work *os.Root) error {
	return s.checkRoots(work, true)
}

func (s *Store) checkRoots(work *os.Root, mutation bool) error {
	if work == nil {
		return api.ErrInvalid
	}
	var names [2]string
	for i, r := range []*os.Root{s.root, work} {
		name, err := filepath.EvalSymlinks(r.Name())
		if err != nil {
			return err
		}
		name, err = filepath.Abs(name)
		if err != nil {
			return err
		}
		at, err := os.Stat(name)
		if err != nil {
			return err
		}
		st, err := r.Stat(".")
		if err != nil || !os.SameFile(st, at) {
			return api.ErrConflict
		}
		names[i] = name
	}
	if forbiddenRoot(names[1], true) {
		return api.ErrForbidden
	}
	if mutation {
		local := strings.TrimPrefix(names[1], filepath.VolumeName(names[1]))
		for part := range strings.SplitSeq(filepath.ToSlash(local), "/") {
			if part != "" && !edge.ValidMutationPath(part) {
				return api.ErrForbidden
			}
		}
	}
	for i := range 2 {
		rel, err := filepath.Rel(names[i], names[1-i])
		if err == nil && (rel == "." || filepath.IsLocal(rel)) {
			return api.ErrForbidden
		}
	}
	return nil
}

func forbiddenRoot(name string, work bool) bool {
	for component := range strings.SplitSeq(filepath.ToSlash(name), "/") {
		if strings.EqualFold(component, ".git") || work && strings.EqualFold(component, ".lamp") {
			return true
		}
	}
	return false
}
func sum(data []byte) string { h := sha256.Sum256(data); return hex.EncodeToString(h[:]) }
func validDigest(s string) bool {
	if len(s) != 64 || strings.ToLower(s) != s {
		return false
	}
	_, e := hex.DecodeString(s)
	return e == nil
}
func openDir(root *os.Root, name string) (*os.Root, error) {
	st, e := root.Lstat(name)
	if e != nil {
		return nil, e
	}
	if !st.IsDir() {
		return nil, api.ErrForbidden
	}
	dir, e := root.OpenRoot(name)
	if e != nil {
		return nil, e
	}
	opened, e := dir.Stat(".")
	if e != nil || !os.SameFile(st, opened) {
		dir.Close()
		return nil, api.ErrConflict
	}
	return dir, nil
}
func regular(root *os.Root, name string) (*os.File, fs.FileInfo, error) {
	st, e := root.Lstat(name)
	if e != nil {
		return nil, nil, e
	}
	if !st.Mode().IsRegular() {
		return nil, nil, api.ErrForbidden
	}
	f, e := root.OpenFile(name, os.O_RDONLY|readFlags(), 0)
	if e != nil {
		return nil, nil, e
	}
	opened, e := f.Stat()
	if e != nil || !os.SameFile(st, opened) || !singleLink(f, opened) {
		f.Close()
		return nil, nil, api.ErrForbidden
	}
	return f, opened, nil
}
func contents(ctx context.Context, f *os.File, n int64) ([]byte, error) {
	if n < 0 || n > MaxFileBytes+(1<<20) {
		return nil, ErrLimit
	}
	b := make([]byte, n)
	for i := 0; i < len(b); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		k, e := io.ReadFull(f, b[i:min(i+64*1024, len(b))])
		if e != nil {
			return nil, api.ErrConflict
		}
		i += k
	}
	var end [1]byte
	if k, e := f.Read(end[:]); k != 0 || e != io.EOF {
		return nil, api.ErrConflict
	}
	return b, nil
}
func (s *Store) get(ctx context.Context, bucket, name string, limit int64) ([]byte, error) {
	d, e := openDir(s.root, bucket)
	if e != nil {
		return nil, e
	}
	defer d.Close()
	f, st, e := regular(d, name)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	if st.Size() > limit {
		return nil, ErrLimit
	}
	return contents(ctx, f, st.Size())
}

func tempName() (string, error) {
	var b [16]byte
	_, e := rand.Read(b[:])
	return ".lamp-shadow-" + hex.EncodeToString(b[:]), e
}

// Publish only complete, synced files. The destination parent is an open,
// verified directory, including on Windows. Never chmod an existing path.
func publish(dir *os.Root, name string, b []byte, mode fs.FileMode, mtime *time.Time, owner *fileOwner, beforeRename func() error) error {
	tmp, e := tempName()
	if e != nil {
		return e
	}
	f, e := dir.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if e != nil {
		return e
	}
	defer dir.Remove(tmp)
	_, e = f.Write(b)
	if e == nil && owner != nil {
		e = f.Chown(owner.uid, owner.gid)
	}
	if e == nil {
		e = f.Chmod(mode)
	}
	if e == nil && mtime != nil {
		e = setTime(f, *mtime)
	}
	if e == nil {
		e = f.Sync()
	}
	st, se := f.Stat()
	ce := f.Close()
	if err := errors.Join(e, se, ce); err != nil {
		return err
	}
	current, e := dir.Lstat(tmp)
	if e != nil || !os.SameFile(st, current) {
		return api.ErrConflict
	}
	if beforeRename != nil {
		if err := beforeRename(); err != nil {
			return err
		}
	}
	return renameIn(dir, tmp, name, false)
}
func (s *Store) put(bucket, name string, b []byte) error {
	d, e := openDir(s.root, bucket)
	if e != nil {
		return e
	}
	defer d.Close()
	return publish(d, name, b, 0600, nil, nil, nil)
}

func (s *Store) blob(ctx context.Context, id string) ([]byte, error) {
	if !validDigest(id) {
		return nil, ErrIntegrity
	}
	raw, e := s.get(ctx, "blobs", id, MaxFileBytes+(1<<20))
	if e != nil {
		return nil, e
	}
	z, e := gzip.NewReader(bytes.NewReader(raw))
	if e != nil {
		return nil, ErrIntegrity
	}
	out, e := io.ReadAll(io.LimitReader(z, MaxFileBytes+1))
	ce := z.Close()
	if e != nil || ce != nil || len(out) > MaxFileBytes || sum(out) != id {
		return nil, ErrIntegrity
	}
	return out, nil
}
func (s *Store) saveBlob(ctx context.Context, id string, b []byte) error {
	if _, e := s.blob(ctx, id); e == nil {
		return nil
	} else if !errors.Is(e, fs.ErrNotExist) {
		return e
	}
	var out bytes.Buffer
	z, _ := gzip.NewWriterLevel(&out, gzip.BestSpeed)
	if _, e := z.Write(b); e != nil {
		return e
	}
	if e := z.Close(); e != nil {
		return e
	}
	return s.put("blobs", id, out.Bytes())
}
func (s *Store) load(ctx context.Context, id string) (manifest, error) {
	var m manifest
	if !validDigest(id) {
		return m, ErrIntegrity
	}
	b, e := s.get(ctx, "manifests", id+".json", maxManifest)
	if e != nil {
		return m, e
	}
	if sum(b) != id || json.Unmarshal(b, &m) != nil || m.Version != 1 || len(m.Files) > maxEntries || len(m.Warnings) > maxEntries {
		return m, ErrIntegrity
	}
	prev := ""
	var total int64
	seen := make(map[string]bool)
	for _, v := range m.Files {
		if !portable(v.Path) || !validDigest(v.Digest) || v.Mode > 0777 || v.Size < 0 || v.Size > MaxFileBytes || prev >= v.Path {
			return m, ErrIntegrity
		}
		for p := path.Dir(v.Path); p != "."; p = path.Dir(p) {
			if seen[p] {
				return m, ErrIntegrity
			}
		}
		seen[v.Path] = true
		prev = v.Path
		total += v.Size
	}
	if total > maxTreeBytes {
		return m, ErrLimit
	}
	return m, nil
}
func portable(p string) bool {
	if p == "." || !edge.ValidPath(p) {
		return false
	}
	for tail := p; tail != ""; {
		name, rest, dir := strings.Cut(tail, "/")
		if heavy(name, dir) {
			return false
		}
		tail = rest
	}
	return true
}
func heavy(name string, dir bool) bool {
	if suffix, ok := strings.CutPrefix(name, ".lamp-shadow-"); ok && len(suffix) == 32 {
		if _, err := hex.DecodeString(suffix); err == nil {
			return true
		}
	}
	switch strings.ToLower(name) {
	case ".git", ".lamp":
		return true
	case "node_modules", ".venv", "vendor", "dist", "target", "__pycache__":
		return dir
	}
	return false
}
func indexed(m manifest) map[string]Entry {
	result := make(map[string]Entry, len(m.Files))
	for _, v := range m.Files {
		result[v.Path] = v
	}
	return result
}

func sortedKeys[T any](m map[string]T) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
