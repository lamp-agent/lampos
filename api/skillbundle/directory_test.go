package skillbundle

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestDirectoryConcurrentPublicationAndRepair(t *testing.T) {
	base := t.TempDir()
	pub, err := NewDirectory(base)
	if err != nil {
		t.Fatal(err)
	}
	node, err := NewDirectory(base)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("development bundle")
	digest := Digest(data)
	key, _ := ObjectKey(digest)
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := pub.Put(t.Context(), key, MediaType, data); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	check := func() {
		t.Helper()
		f, err := node.OpenBundle(t.Context(), digest)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		b, err := io.ReadAll(f)
		if err != nil || !bytes.Equal(b, data) {
			t.Fatal(string(b), err)
		}
	}
	check()
	path := filepath.Join(base, filepath.FromSlash(key))
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Put(t.Context(), key, MediaType, data); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil || !os.SameFile(before, after) {
		t.Fatalf("an identical publication replaced the object: %v", err)
	}
	entries, err := os.ReadDir(pub.dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("unexpected staged files: %d, %v", len(entries), err)
	}
	if err := os.WriteFile(path, bytes.Repeat([]byte("x"), len(data)), 0600); err != nil {
		t.Fatal(err)
	}
	if err := pub.Put(t.Context(), key, MediaType, data); err != nil {
		t.Fatal(err)
	}
	check()
	if err := pub.Put(t.Context(), "../outside", MediaType, data); err == nil {
		t.Fatal("unbound key")
	}
	if _, err := node.OpenBundle(t.Context(), "../outside"); err == nil {
		t.Fatal("invalid digest")
	}
}

func TestImmutableDirectoryPublisherLeavesConflictingBytesUntouched(t *testing.T) {
	base := t.TempDir()
	s, err := NewDirectory(base)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("bundle bytes")
	key, _ := ObjectKey(Digest(data))
	for range 2 {
		if err = s.PutImmutable(t.Context(), key, MediaType, data); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(base, filepath.FromSlash(key))
	if err = os.WriteFile(path, []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = s.PutImmutable(t.Context(), key, MediaType, data); err == nil {
		t.Fatal("accepted conflicting object")
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "corrupt" {
		t.Fatal("immutable path overwritten", err)
	}
}
