package shadow

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestShadowTopologyRecoveryAndPermissions(t *testing.T) {
	f := setup(t)
	c := t.Context()
	put(t, f.work, "shape", "file")
	put(t, f.work, "mode", "ro")
	if e := os.Chmod(filepath.Join(f.work, "mode"), 0444); e != nil {
		t.Fatal(e)
	}
	a := capAt(t, f, "file", "")
	if e := os.Remove(filepath.Join(f.work, "shape")); e != nil {
		t.Fatal(e)
	}
	if e := os.Chmod(filepath.Join(f.work, "mode"), 0644); e != nil {
		t.Fatal(e)
	}
	put(t, f.work, "shape/deep/nested", "tree")
	put(t, f.work, "mode", "rw")
	b := capAt(t, f, "tree", a.Digest)
	if e := f.s.Restore(c, f.r, a.Digest, b.Digest); e != nil {
		t.Fatal("tree to file", e)
	}
	if readString(t, f.work, "shape") != "file" {
		t.Fatal("bad file")
	}
	if e := f.s.Restore(c, f.r, b.Digest, a.Digest); e != nil {
		t.Fatal("file to tree", e)
	}
	if readString(t, f.work, "shape/deep/nested") != "tree" {
		t.Fatal("bad tree")
	}
	put(t, f.work, "shape/deep/unrelated", "local")
	if e := f.s.Restore(c, f.r, a.Digest, b.Digest); !errors.Is(e, api.ErrConflict) {
		t.Fatal("replaced unrelated file", e)
	}
}
func TestShadowProtectedIdentityAndSeparateRoot(t *testing.T) {
	f := setup(t)
	c := t.Context()
	put(t, f.work, "notes", "safe")
	a := capAt(t, f, "a", "")
	source := t.TempDir()
	put(t, source, "pairing.json", "fake-canary")
	from := filepath.Join(source, "pairing.json")
	fd, e := os.Open(from)
	if e != nil {
		t.Fatal(e)
	}
	private, e := fd.Stat()
	fd.Close()
	if e != nil {
		t.Fatal(e)
	}
	f.s, e = f.s.WithProtectedFiles(private)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.Remove(filepath.Join(f.work, "notes")); e != nil {
		t.Fatal(e)
	}
	if e = os.Rename(from, filepath.Join(f.work, "notes")); e != nil {
		t.Fatal(e)
	}
	b := capAt(t, f, "after", a.Digest)
	if len(b.AddedPaths) > 0 {
		t.Fatal("private file captured")
	}
	if _, e = os.Stat(filepath.Join(f.priv, "blobs", sum([]byte("fake-canary")))); !errors.Is(e, fs.ErrNotExist) {
		t.Fatal("credential blob persisted", e)
	}
	if e = f.s.Restore(c, f.r, a.Digest, b.Digest); !errors.Is(e, api.ErrConflict) || readString(t, f.work, "notes") != "fake-canary" {
		t.Fatal("credential overwrite", e)
	}
	store, e := Open(filepath.Join(f.work, "bad-cas"))
	if e != nil {
		t.Fatal(e)
	}
	defer store.Close()
	if _, e = store.Capture(c, f.r, "misconfigured", ""); !errors.Is(e, api.ErrForbidden) {
		t.Fatal("accepted CAS inside mutable root", e)
	}
}
func TestIgnoredRulesEscapesAndModes(t *testing.T) {
	f := setup(t)
	put(t, f.work, ".gitignore", "**/cache/*.tmp\n!x/cache/keep.tmp\n/foo\n\\#tag\nsecret[0-9]\n")
	for _, p := range []string{"root/cache/x.tmp", "x/cache/keep.tmp", "foo", "nested/foo", "#tag", "secret1", "target"} {
		put(t, f.work, p, "entry")
	}
	a := capAt(t, f, "rules", "")
	if len(a.AddedPaths) != 4 {
		t.Fatalf("ignored/negated rules %v", a.AddedPaths)
	}
	t0 := time.Now().Add(-3 * time.Hour)
	if e := os.Chtimes(filepath.Join(f.work, "target"), t0, t0); e != nil {
		t.Fatal(e)
	}
	b := capAt(t, f, "only-touch", a.Digest)
	if len(b.ModifiedPaths) != 0 || a.Digest == b.Digest {
		t.Fatal("mtime must be retained independently of content changes", b)
	}
}

func TestShadowRefusesGitAsSelectedWorkspaceOrStore(t *testing.T) {
	f := setup(t)
	put(t, f.work, ".git/HEAD", "preserve")
	gitDir := filepath.Join(f.work, ".git")
	r, e := os.OpenRoot(gitDir)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	if _, e = f.s.Capture(t.Context(), r, "git-root", ""); !errors.Is(e, api.ErrForbidden) {
		t.Fatal(e)
	}
	if _, e = Open(filepath.Join(gitDir, "shadow-cas")); !errors.Is(e, api.ErrForbidden) {
		t.Fatal(e)
	}
	items, e := os.ReadDir(gitDir)
	if e != nil || len(items) != 1 || items[0].Name() != "HEAD" {
		t.Fatal("git control directory changed", e)
	}
}
