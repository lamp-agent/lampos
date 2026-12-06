package snapshot

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestGuestProfileSkipsOnlyChromiumProcessLinks(t *testing.T) {
	root := t.TempDir()
	profile := filepath.Join(root, "workspace", "browser-profile")
	for _, d := range []string{filepath.Join(root, ".lamp-state"), profile} {
		if err := os.MkdirAll(d, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(profile, "Bookmarks"), []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"SingletonCookie", "SingletonLock", "SingletonSocket"} {
		if err := os.Symlink("guest-process-only", filepath.Join(profile, name)); err != nil {
			t.Skip("symlink unavailable", err)
		}
	}
	var archive bytes.Buffer
	if err := PackGuest(t.Context(), root, &archive, Limits{}); err != nil {
		t.Fatal(err)
	}
	restore := t.TempDir()
	if err := Unpack(t.Context(), &archive, restore, Limits{}); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(filepath.Join(restore, "workspace", "browser-profile"))
	if err != nil || len(files) != 1 || files[0].Name() != "Bookmarks" {
		t.Fatal(files, err)
	}
	if err = Pack(t.Context(), root, io.Discard, Limits{}); err == nil {
		t.Fatal("ordinary archive accepted links")
	}
	other := filepath.Join(root, "workspace", "SingletonLock")
	if err = os.Symlink("other", other); err != nil {
		t.Fatal(err)
	}
	if err = PackGuest(t.Context(), root, io.Discard, Limits{}); err == nil {
		t.Fatal("unrelated link accepted")
	}
}
