package skills

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
)

type recordingBundleStore struct {
	*skillbundle.Memory
	puts        atomic.Int32
	unavailable atomic.Bool
}

func (s *recordingBundleStore) Put(ctx context.Context, key, mime string, body []byte) error {
	if s.unavailable.Load() {
		return io.ErrClosedPipe
	}
	s.puts.Add(1)
	return s.Memory.Put(ctx, key, mime, body)
}
func TestPublishReloadFailureAndRecoveryAtPinnedDigest(t *testing.T) {
	root := t.TempDir()
	write := func(p, body string) {
		t.Helper()
		p = filepath.Join(root, "render", filepath.FromSlash(p))
		if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("SKILL.md", guide)
	write("scripts/run.sh", "#!/bin/sh\r\necho old\r\n")
	write("README", "operator notes")
	write(".env", "ignored")
	write("scripts/.private/key", "ignored")
	write("references/.cache", "ignored")
	store := &recordingBundleStore{Memory: skillbundle.NewMemory()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r, err := NewFSWithStore(ctx, root, nil, store)
	if err != nil {
		t.Fatal(err)
	}
	original, ok := r.lookup("render")
	if !ok || len(original.files) != 2 || store.puts.Load() != 1 {
		t.Fatal("unexpected installed snapshot")
	}
	if err = r.Refresh(ctx); err != nil || store.puts.Load() != 1 {
		t.Fatal("republished unchanged skill", err)
	}
	write("scripts/run.sh", "#!/bin/sh\necho old\n")
	if err = r.Refresh(ctx); err != nil || store.puts.Load() != 1 {
		t.Fatal("republished equivalent LF script", err)
	}
	write("scripts/run.sh", "#!/bin/sh\necho new\n")
	store.unavailable.Store(true)
	if err = r.Refresh(ctx); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal("upload failure", err)
	}
	if s, _ := r.lookup("render"); s.digest != original.digest {
		t.Fatal("dispatched unpublished version")
	}
	store.unavailable.Store(false)
	var watchers sync.WaitGroup
	watchers.Add(1)
	go func() { defer watchers.Done(); r.Watch(ctx, 5*time.Millisecond) }()
	defer func() { cancel(); watchers.Wait() }()
	until := time.Now().Add(4 * time.Second)
	for {
		current, _ := r.lookup("render")
		if current.digest != original.digest {
			break
		}
		if time.Now().After(until) {
			t.Fatal("development watcher did not publish update")
		}
		_ = r.Catalog([]string{"render"})
		time.Sleep(time.Millisecond)
	}
	if store.puts.Load() != 2 {
		t.Fatal("unexpected uploads", store.puts.Load())
	}
	restarted, err := NewFSWithStore(ctx, root, nil, store)
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := restarted.lookupBundle(ctx, original.digest, "render")
	if err != nil || pinned.files["scripts/run.sh"] != "#!/bin/sh\necho old\n" {
		t.Fatal("pinned version after restart", err)
	}
	if _, err = restarted.lookupBundle(ctx, original.digest, "other"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("read digest under unrelated skill identity", err)
	}
}
func TestPackageRejectsIncludedSymlink(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "render")
	if err := os.MkdirAll(filepath.Join(dir, "scripts"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "SKILL.md"), []byte(guide), 0600); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(root, "private")
	if err := os.WriteFile(source, []byte("unrelated"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(source, filepath.Join(dir, "scripts", "read.sh")); err != nil {
		t.Skip("symlink creation unavailable")
	}
	if _, err := NewFS(root, nil); err == nil || strings.Contains(err.Error(), "unrelated") {
		t.Fatal("unexpected symlink scan result", err)
	}
}
