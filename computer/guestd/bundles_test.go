package guestd

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
)

func guestBundleFixture(t testing.TB, path, script string) (string, []byte) {
	t.Helper()
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	z.Name = "tiny-skill"
	w := tar.NewWriter(z)
	for _, f := range []struct{ name, data string }{{"SKILL.md", "Fixture guide\n"}, {path, script}} {
		if err := w.WriteHeader(&tar.Header{Name: f.name, Mode: skillbundle.Mode(f.name), Size: int64(len(f.data)),
			Format: tar.FormatUSTAR, ModTime: time.Unix(0, 0), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(w, f.data); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(w.Close(), z.Close()); err != nil {
		t.Fatal(err)
	}
	return skillbundle.Digest(b.Bytes()), b.Bytes()
}

func TestSkillBundleAtomicUploadAndReadyHit(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	cfg := Config{InstanceID: "guest", Token: strings.Repeat("a", 40), Workspace: filepath.Join(dir, "workspace"),
		StateDir: filepath.Join(dir, "state"), SkillDir: filepath.Join(dir, "skills")}
	_, c, _, _ := rpcGuest(t, cfg)
	t.Cleanup(func() {
		if err := removeStaging(cfg.SkillDir); err != nil {
			t.Error(err)
		}
	})
	const script = "echo 'verified'\n"
	digest, data := guestBundleFixture(t, "scripts/main.sh", script)
	if ok, err := c.SkillBundleReady(ctx, digest); ok || err != nil {
		t.Fatal(ok, err)
	}
	read, write := io.Pipe()
	installed := make(chan error, 1)
	go func() { installed <- c.UploadSkillBundle(ctx, digest, read) }()
	if _, err := write.Write(data[:len(data)-4]); err != nil {
		t.Fatal(err)
	}
	if ok, err := c.SkillBundleReady(ctx, digest); ok || err != nil {
		t.Fatal("partial archive became ready", ok, err)
	}
	if _, err := write.Write(data[len(data)-4:]); err != nil {
		t.Fatal(err)
	}
	if err := write.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-installed; err != nil {
		t.Fatal(err)
	}
	// No archive reader is required for a ready digest.
	if err := c.EnsureSkillBundle(ctx, digest, nil); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(cfg.SkillDir, digest[7:])
	for _, p := range []string{root, filepath.Join(root, ".ready"), filepath.Join(root, "scripts"), filepath.Join(root, "scripts", "main.sh")} {
		info, err := os.Lstat(p)
		if err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS != "windows" && info.Mode().Perm() != 0555 {
			t.Fatalf("%s mode %o", p, info.Mode().Perm())
		}
	}
	got, err := os.ReadFile(filepath.Join(root, "scripts", "main.sh"))
	if err != nil || string(got) != script {
		t.Fatal(string(got), err)
	}
	bad := skillbundle.Digest([]byte("other archive"))
	if err := c.UploadSkillBundle(ctx, bad, bytes.NewReader(data)); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("digest mismatch accepted", err)
	}
	invalid, invalidData := guestBundleFixture(t, "scripts/../other", "invalid")
	if err := c.UploadSkillBundle(ctx, invalid, bytes.NewReader(invalidData)); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("invalid path accepted", err)
	}
	entries, err := os.ReadDir(cfg.SkillDir)
	if err != nil || len(entries) != 1 || entries[0].Name() != digest[7:] {
		t.Fatal(entries, err)
	}
}

func TestSkillBundleCapacityCountsStagedFilesAndRecoversSpaceOnError(t *testing.T) {
	b, err := openBundleStore(filepath.Join(t.TempDir(), "skills"), false)
	if err != nil {
		t.Fatal(err)
	}
	b.used = bundleCapacity - bundleCharge(0)
	digest, data := guestBundleFixture(t, "scripts/test.sh", "true\n")
	if err := b.ensure(t.Context(), digest, bytes.NewReader(data)); !errors.Is(err, errQuota) {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(b.root)
	if err != nil || len(entries) != 0 || b.used != bundleCapacity-bundleCharge(0) {
		t.Fatal(entries, b.used, err)
	}
}

func TestGuestBundleStoreReopensPublishedFilesAndRemovesInterruptedStage(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "skills")
	b, err := openBundleStore(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := removeStaging(dir); err != nil {
			t.Error(err)
		}
	})
	digest, data := guestBundleFixture(t, "scripts/persist.sh", "true\n")
	if err := b.ensure(t.Context(), digest, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	stale := filepath.Join(dir, ".incoming-interrupted")
	if err := os.Mkdir(stale, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stale, "part"), []byte("unpublished"), 0555); err != nil {
		t.Fatal(err)
	}
	reopened, err := openBundleStore(dir, false)
	if err != nil || reopened.used != b.used {
		t.Fatal(reopened, b.used, err)
	}
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(stale, err)
	}
	if ok, err := reopened.ready(digest); err != nil || !ok {
		t.Fatal(ok, err)
	}
}

// Benchmark the installed-marker probe independently of host-to-guest network latency.
func BenchmarkGuestSkillBundleReady(b *testing.B) {
	dir := b.TempDir()
	store := &bundleStore{root: dir}
	digest := skillbundle.Digest([]byte("installed"))
	if err := os.Mkdir(store.directory(digest), 0755); err != nil {
		b.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(store.directory(digest), ".ready"), []byte("skill"), 0444); err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		if ok, err := store.ready(digest); !ok || err != nil {
			b.Fatal(ok, err)
		}
	}
}

func BenchmarkGuestSkillBundleReadyHTTP2(b *testing.B) {
	dir := b.TempDir()
	cfg := Config{InstanceID: "benchmark", Token: strings.Repeat("s", 40), Workspace: filepath.Join(dir, "workspace"),
		StateDir: filepath.Join(dir, "state"), SkillDir: filepath.Join(dir, "skills")}
	_, guest, _, h2 := rpcGuest(b, cfg)
	b.Cleanup(func() {
		if err := removeStaging(cfg.SkillDir); err != nil {
			b.Error(err)
		}
	})
	digest, data := guestBundleFixture(b, "scripts/main.sh", "true\n")
	if err := guest.EnsureSkillBundle(b.Context(), digest, bytes.NewReader(data)); err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		if ok, err := guest.SkillBundleReady(b.Context(), digest); !ok || err != nil {
			b.Fatal(ok, err)
		}
	}
	if h2.Load() < int32(b.N) {
		b.Fatal("missing HTTP/2 requests", h2.Load())
	}
}

func TestSkillBundleCannotUsePortableDisk(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{InstanceID: "guest", Token: strings.Repeat("a", 40), Workspace: filepath.Join(dir, "ws"), StateDir: filepath.Join(dir, "state")}
	for _, p := range []string{cfg.Workspace, filepath.Join(cfg.Workspace, "skills"), filepath.Join(cfg.StateDir, "skills"), dir} {
		cfg.SkillDir = p
		s, err := New(t.Context(), cfg)
		if !errors.Is(err, api.ErrInvalid) {
			if s != nil {
				s.Close()
			}
			t.Fatalf("overlapping dir %s: %v", p, err)
		}
	}
}

func TestGuestDirectoryAliasesRejectUntrustedSymlinkParents(t *testing.T) {
	dir := t.TempDir()
	real := filepath.Join(dir, "owned")
	if err := os.MkdirAll(filepath.Join(real, "nested"), 0700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "linked")
	if err := os.Symlink(real, link); err != nil {
		t.Skip("symlinks unavailable", err)
	}
	if _, err := canonicalGuestDir(filepath.Join(link, "nested")); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("untrusted symlink ancestor accepted", err)
	}
}
