package skillbundle

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A reader that does not grant delete sharing pins the damaged object.
// A cancelled repair leaves both the old bytes and directory intact.
func TestWindowsBundleRepairBlockedByReader(t *testing.T) {
	root := filepath.Join(t.TempDir(), strings.Repeat("a", 120), strings.Repeat("b", 120))
	store, err := NewDirectory(root)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("repaired")
	digest := Digest(data)
	key, _ := ObjectKey(digest)
	path := filepath.Join(root, filepath.FromSlash(key))
	if err = os.WriteFile(path, []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	reader, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err = store.Put(ctx, key, MediaType, data); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pinned repair: %v", err)
	}
	if err = reader.Close(); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(path); err != nil || string(b) != "broken" {
		t.Fatalf("cancelled repair changed bytes: %q, %v", b, err)
	}
	if err = store.Put(t.Context(), key, MediaType, data); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(path); err != nil || string(b) != string(data) {
		t.Fatalf("repaired bytes: %q, %v", b, err)
	}
	entries, err := os.ReadDir(store.dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("staging after repair: %d, %v", len(entries), err)
	}
}
