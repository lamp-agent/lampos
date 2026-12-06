package shadow

import (
	"bytes"
	"context"
	"errors"
	"github.com/lamp-agent/lampos/api"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type example struct {
	s          *Store
	priv, work string
	r          *os.Root
}

func setup(t *testing.T) example {
	t.Helper()
	priv := filepath.Join(t.TempDir(), "cas")
	s, e := Open(priv)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { s.Close() })
	work := t.TempDir()
	r, e := os.OpenRoot(work)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { r.Close() })
	return example{s, priv, work, r}
}
func put(t *testing.T, base, n, text string) {
	t.Helper()
	p := filepath.Join(base, filepath.FromSlash(n))
	if e := os.MkdirAll(filepath.Dir(p), 0700); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(p, []byte(text), 0644); e != nil {
		t.Fatal(e)
	}
}
func readString(t *testing.T, root, name string) string {
	t.Helper()
	s, e := os.ReadFile(filepath.Join(root, name))
	if e != nil {
		t.Fatal(e)
	}
	return string(s)
}
func capAt(t *testing.T, f example, op, prev string) Result {
	t.Helper()
	res, e := f.s.Capture(t.Context(), f.r, op, prev)
	if e != nil {
		t.Fatal("capture", op, e)
	}
	return res
}
func TestShadowRestoreSafetyAndFork(t *testing.T) {
	f := setup(t)
	c := t.Context()
	if git, e := exec.LookPath("git"); e == nil {
		cmd := exec.CommandContext(c, git, "init", "--quiet")
		cmd.Dir = f.work
		if err := cmd.Run(); err != nil {
			t.Fatal(err)
		}
	} else {
		put(t, f.work, ".git/HEAD", "ref: refs/heads/main\n")
	}
	head := readString(t, f.work, ".git/HEAD")
	for k, v := range map[string]string{"main.go": "first\nrepeat\nrepeat\nlast\n", "old.txt": "old\n", ".gitignore": "*.log\n!public.log\nrootonly/\n", "nested/.gitignore": "*.tmp\n!keep.tmp\n", "nested/keep.tmp": "include", "nested/run.tmp": "skip", "public.log": "reinclude", "private.log": "private", "node_modules/heavy.js": "ignored", ".lamp/private": "private", "rootonly/x": "skip"} {
		put(t, f.work, k, v)
	}
	a := capAt(t, f, "cp1", "")
	expected := []string{".gitignore", "main.go", "nested/.gitignore", "nested/keep.tmp", "old.txt", "public.log"}
	if !reflect.DeepEqual(a.AddedPaths, expected) {
		t.Fatalf("added %v", a.AddedPaths)
	}
	put(t, f.work, "main.go", "first\nrepeat\nlast\nnext\n")
	put(t, f.work, "helper.go", "helper\n")
	if e := os.Remove(filepath.Join(f.work, "old.txt")); e != nil {
		t.Fatal(e)
	}
	b := capAt(t, f, "cp2", a.Digest)
	if !reflect.DeepEqual(b.ModifiedPaths, []string{"main.go"}) || !reflect.DeepEqual(b.AddedPaths, []string{"helper.go"}) || !reflect.DeepEqual(b.DeletedPaths, []string{"old.txt"}) || b.LinesAdded != 2 || b.LinesDeleted != 2 {
		t.Fatalf("diff %+v", b)
	}
	retry := capAt(t, f, "cp1", "")
	if !reflect.DeepEqual(a, retry) {
		t.Fatal("retry mutated initial checkpoint")
	}
	put(t, f.work, "uncommitted.txt", "local")
	safety := capAt(t, f, "pre-rewind", b.Digest)
	put(t, f.work, "unrelated-after-safety.txt", "new")
	if e := f.s.Restore(c, f.r, a.Digest, safety.Digest); e != nil {
		t.Fatal(e)
	}
	if e := f.s.Restore(c, f.r, a.Digest, safety.Digest); e != nil {
		t.Fatal("retry", e)
	}
	if readString(t, f.work, ".git/HEAD") != head || readString(t, f.work, "node_modules/heavy.js") != "ignored" || readString(t, f.work, "private.log") != "private" || readString(t, f.work, "unrelated-after-safety.txt") != "new" || readString(t, f.work, "old.txt") != "old\n" {
		t.Fatal("excluded or unrelated content changed")
	}
	if _, e := os.Stat(filepath.Join(f.work, "helper.go")); !errors.Is(e, fs.ErrNotExist) {
		t.Fatal("helper still present")
	}
	if e := f.s.Restore(c, f.r, safety.Digest, a.Digest); e != nil {
		t.Fatal("redo", e)
	}
	if readString(t, f.work, "uncommitted.txt") != "local" || readString(t, f.work, "main.go") != "first\nrepeat\nlast\nnext\n" {
		t.Fatal("safety state lost")
	}
	fork := t.TempDir()
	r, e := os.OpenRoot(fork)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	if e = f.s.Clone(c, r, a.Digest); e != nil {
		t.Fatal("clone", e)
	}
	if e = f.s.Clone(c, r, a.Digest); e != nil {
		t.Fatal("retry clone", e)
	}
	put(t, fork, "main.go", "different")
	if readString(t, f.work, "main.go") == "different" {
		t.Fatal("shared mutable file")
	}
	if e = f.s.Clone(c, r, a.Digest); !errors.Is(e, api.ErrConflict) {
		t.Fatal("overwrote divergent fork", e)
	}
}
func TestShadowPreflightAndUntrackedEdits(t *testing.T) {
	f := setup(t)
	c := t.Context()
	put(t, f.work, "a", "original-a")
	put(t, f.work, "z", "original-z")
	a := capAt(t, f, "a", "")
	put(t, f.work, "a", "new-a")
	put(t, f.work, "z", "new-z")
	b := capAt(t, f, "b", a.Digest)
	put(t, f.work, "z", "changed after safety")
	if e := f.s.Restore(c, f.r, a.Digest, b.Digest); !errors.Is(e, api.ErrConflict) || readString(t, f.work, "a") != "new-a" {
		t.Fatal("partial restore despite changed file", e)
	}
	if e := f.s.Restore(c, f.r, a.Digest, ""); e == nil {
		t.Fatal("missing safety")
	}
	put(t, f.priv, "blobs/"+sum([]byte("original-z")), "damaged")
	if e := f.s.Restore(c, f.r, a.Digest, b.Digest); !errors.Is(e, ErrIntegrity) || readString(t, f.work, "a") != "new-a" {
		t.Fatal("wrote before all blobs verified", e)
	}
	put(t, f.priv, "manifests/"+a.Digest+".json", `{"version":1,"files":[]}`)
	if e := f.s.Restore(c, f.r, a.Digest, b.Digest); !errors.Is(e, ErrIntegrity) {
		t.Fatal("tampered manifest", e)
	}
}
func TestShadowIgnoreConflictsAndCaps(t *testing.T) {
	f := setup(t)
	c := t.Context()
	put(t, f.work, "a/data.txt", "restore me")
	put(t, f.work, "small", "small")
	a := capAt(t, f, "a", "")
	put(t, f.work, ".gitignore", "a/\nother*.txt\n")
	put(t, f.work, "a/data.txt", "private")
	large := filepath.Join(f.work, "large")
	fd, e := os.Create(large)
	if e != nil {
		t.Fatal(e)
	}
	e = fd.Truncate(MaxFileBytes + 1)
	fd.Close()
	if e != nil {
		t.Fatal(e)
	}
	b := capAt(t, f, "b", a.Digest)
	if len(b.Warnings) != 1 || !strings.Contains(b.Warnings[0], "large") {
		t.Fatal(b.Warnings)
	}
	if e = f.s.Restore(c, f.r, a.Digest, b.Digest); !errors.Is(e, api.ErrConflict) || readString(t, f.work, "a/data.txt") != "private" {
		t.Fatal("ignored data touched", e)
	}
}
func TestShadowDigestDedupAndRecovery(t *testing.T) {
	f := setup(t)
	c := t.Context()
	put(t, f.work, "first", "shared\n")
	put(t, f.work, "sub/second", "shared\n")
	mtime := time.Now().Add(-24 * time.Hour).Truncate(time.Microsecond)
	if e := os.Chtimes(filepath.Join(f.work, "first"), mtime, mtime); e != nil {
		t.Fatal(e)
	}
	a := capAt(t, f, "init", "")
	entries, e := os.ReadDir(filepath.Join(f.priv, "blobs"))
	if e != nil || len(entries) != 1 {
		t.Fatal("dedup", entries, e)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			another, e := Open(f.priv)
			if e == nil {
				_, e = another.Capture(c, f.r, "same-op", a.Digest)
				another.Close()
			}
			errs <- e
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatal(e)
		}
	}
	dest := t.TempDir()
	dr, e := os.OpenRoot(dest)
	if e != nil {
		t.Fatal(e)
	}
	defer dr.Close()
	if e = f.s.Clone(c, dr, a.Digest); e != nil {
		t.Fatal(e)
	}
	if e = os.Remove(filepath.Join(dest, "sub", "second")); e != nil {
		t.Fatal(e)
	}
	if e = f.s.Clone(c, dr, a.Digest); e != nil {
		t.Fatal("partial clone", e)
	}
	info, e := os.Stat(filepath.Join(dest, "first"))
	if e != nil || !info.ModTime().Equal(mtime) {
		t.Fatal("mtime not restored", info, e)
	}
	entries, e = os.ReadDir(filepath.Join(f.priv, "operations"))
	if e != nil || len(entries) != 2 {
		t.Fatal("duplicate operations", e)
	}
}
func TestShadowSymlinksAndManifestPaths(t *testing.T) {
	f := setup(t)
	outside := t.TempDir()
	put(t, outside, "hidden", "private")
	if e := os.Symlink(outside, filepath.Join(f.work, "alias")); e != nil {
		if runtime.GOOS == "windows" {
			t.Skip("symlink needs local privilege")
		}
		t.Fatal(e)
	}
	put(t, f.work, "legit", "yes")
	a := capAt(t, f, "a", "")
	if slices.Contains(a.AddedPaths, "alias/hidden") || len(a.Warnings) != 1 {
		t.Fatal(a)
	}
	if e := os.Remove(filepath.Join(f.work, "legit")); e != nil {
		t.Fatal(e)
	}
	if e := os.Symlink(filepath.Join(outside, "hidden"), filepath.Join(f.work, "legit")); e != nil {
		t.Fatal(e)
	}
	b := capAt(t, f, "b", a.Digest)
	if e := f.s.Restore(t.Context(), f.r, a.Digest, b.Digest); !errors.Is(e, api.ErrConflict) || readString(t, outside, "hidden") != "private" {
		t.Fatal("unsafe restore", e)
	}
	if e := os.Rename(filepath.Join(f.priv, "blobs"), filepath.Join(f.priv, "back")); e != nil {
		t.Fatal(e)
	}
	if e := os.Symlink(outside, filepath.Join(f.priv, "blobs")); e != nil {
		t.Fatal(e)
	}
	if _, e := f.s.blob(t.Context(), sum([]byte("yes"))); !errors.Is(e, api.ErrForbidden) {
		t.Fatal("followed storage symlink", e)
	}
	for _, p := range []string{"../a", ".GIT/HEAD", "src/.lamp/x", "/absolute", "data:alt"} {
		if portable(p) {
			t.Fatal("bad path", p)
		}
	}
}
func TestBoundedLineDiff(t *testing.T) {
	for _, tt := range []struct {
		a, b     string
		add, del int
	}{{"a\nb\nc\n", "b\na\nc\n", 1, 1}, {"", "a\n", 1, 0}, {"a", "a\n", 1, 1}, {"a\nb\nb\n", "a\nb\n", 0, 1}, {"abc\x00", "foo", 0, 0}} {
		budget := 1000
		add, del, e := lineDelta(context.Background(), []byte(tt.a), []byte(tt.b), &budget)
		if e != nil || add != tt.add || del != tt.del {
			t.Fatalf("%v => %v/%v %v", tt, add, del, e)
		}
	}
	b := bytes.Repeat([]byte("a\n"), 10)
	budget := 0
	if _, _, err := lineDelta(context.Background(), b, append([]byte("b\n"), b[:len(b)-2]...), &budget); err != nil && !errors.Is(err, ErrLimit) {
		t.Fatal(err)
	}
}
