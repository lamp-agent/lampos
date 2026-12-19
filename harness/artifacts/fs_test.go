package artifacts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func directoryBlobs(t *testing.T, root string) *DirectoryBlobs {
	t.Helper()
	b, err := NewDirectoryBlobs(root)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDirectoryPersistentRepository(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	catalog := &testCatalog{memory: &memory{refs: make(map[scopedID]Record)}, owner: owner}
	root := filepath.Join(t.TempDir(), "artifacts")
	open := func() *Repository {
		t.Helper()
		repo, err := NewPersistent(directoryBlobs(t, root), catalog)
		if err != nil {
			t.Fatal(err)
		}
		return repo
	}
	repo := open()
	text := []byte("first\nsecond line\n")
	ref, err := repo.Put(ctx, owner, "s", "text/plain", text)
	if err != nil {
		t.Fatal(err)
	}
	media := []byte{0, 1, 2, 255}
	asset, err := repo.PutReader(ctx, owner, "s", "application/octet-stream", bytes.NewReader(media), 64)
	if err != nil {
		t.Fatal(err)
	}
	call := CallScope{Owner: owner, SessionID: "s", CallID: "call", TurnID: "turn", Role: api.User}
	audio, err := repo.PutCall(ctx, call, "audio/wav", media)
	if err != nil {
		t.Fatal(err)
	}

	repo = open()
	if again, err := repo.Put(ctx, owner, "s", "text/plain", text); err != nil || again != ref {
		t.Fatal("retry", again, err)
	}
	first, err := repo.Read(ctx, owner, "s", ReadRequest{URI: ref.URI, Limit: 6})
	if err != nil || first.Content != "first\n" || !first.More || first.NextOffset != 6 {
		t.Fatal(first, err)
	}
	last, err := repo.Read(ctx, owner, "s", ReadRequest{URI: ref.URI, Offset: first.NextOffset})
	if err != nil || last.Content != "second line\n" || last.More {
		t.Fatal(last, err)
	}
	page, err := repo.Read(ctx, owner, "s", ReadRequest{URI: ref.URI, GrepPattern: "second"})
	if err != nil || len(page.Matches) != 1 || page.Matches[0].Offset != 6 || page.Matches[0].Content != "second line" {
		t.Fatal(page, err)
	}
	if part, err := repo.BytesRange(ctx, owner, "s", ref.ID, 4, 4); err != nil || string(part) != "t\nse" {
		t.Fatal(part, err)
	}
	if _, err := repo.BytesRange(ctx, owner, "other", ref.ID, 0, 1); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("cross-session read", err)
	}
	got, stream, err := repo.OpenReference(ctx, owner, "s", asset.ID, asset.Size)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if body, err := io.ReadAll(stream); err != nil || got != asset || !bytes.Equal(body, media) {
		t.Fatal(got, body, err)
	}
	if got, body, err := repo.ReadCall(ctx, call, audio.URI); err != nil || got != audio || !bytes.Equal(body, media) {
		t.Fatal(got, body, err)
	}
	call.TurnID = "another"
	if _, _, err := repo.ReadCall(ctx, call, audio.URI); !errors.Is(err, ErrNotFound) {
		t.Fatal("cross-turn read", err)
	}
}

func TestDirectoryBlobsVerifyBeforePublishing(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	b := directoryBlobs(t, root)
	const key = "nested/object"
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte("abc")))
	put := func(text string) error {
		return b.PutStream(ctx, key, "text/plain", strings.NewReader(text), 3, digest)
	}
	for _, bad := range []string{"ab", "abcd", "xyz"} {
		if err := put(bad); !errors.Is(err, api.ErrConflict) {
			t.Fatal(bad, err)
		}
	}
	if files, err := os.ReadDir(filepath.Join(root, "nested")); err != nil || len(files) != 0 {
		t.Fatal("failed write left files", files, err)
	}
	if _, err := b.OpenStream(ctx, key, 3); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if _, err := b.GetRange(ctx, key, 0, 3); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	for range 2 {
		if err := put("abc"); err != nil {
			t.Fatal(err)
		}
	}
	if err := put("xyz"); !errors.Is(err, api.ErrConflict) {
		t.Fatal("accepted invalid retry", err)
	}
	if err := b.Put(ctx, key, "text/plain", []byte("xyz")); !errors.Is(err, api.ErrConflict) {
		t.Fatal("overwrote existing bytes", err)
	}
	if _, err := b.OpenStream(ctx, key, 2); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	for _, bounds := range [][2]int64{{-1, 1}, {4, 0}, {0, -1}, {2, 2}} {
		if _, err := b.GetRange(ctx, key, bounds[0], bounds[1]); !errors.Is(err, api.ErrInvalid) {
			t.Fatal(bounds, err)
		}
	}
	if data, err := b.GetRange(ctx, key, 3, 0); err != nil || len(data) != 0 {
		t.Fatal(data, err)
	}
	if data, err := b.GetRange(ctx, key, 0, 3); err != nil || string(data) != "abc" {
		t.Fatal(data, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := b.Put(canceled, "other", "text/plain", nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestDirectoryBlobsRejectTraversal(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	b := directoryBlobs(t, root)
	check := func(t *testing.T, key string) {
		t.Helper()
		if err := b.Put(ctx, key, "text/plain", []byte("x")); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("write %q: %v", key, err)
		}
		if _, err := b.GetRange(ctx, key, 0, 1); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("read %q: %v", key, err)
		}
	}
	for _, key := range []string{"", "/", "/a", "a/", "a//b", ".", "..", "../a", "a/.", "a/../b", "./a", "a/./b", "a\\b", "a\x00b", "C:/a"} {
		check(t, key)
	}
	t.Run("symlink", func(t *testing.T) {
		outside := t.TempDir()
		if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
			t.Skip(err)
		}
		check(t, "link/nested/object")
		if files, err := os.ReadDir(outside); err != nil || len(files) != 0 {
			t.Fatal(files, err)
		}
	})
}

func TestDirectoryBlobsConcurrentWriters(t *testing.T) {
	b := directoryBlobs(t, t.TempDir())
	ctx := t.Context()
	start := make(chan struct{})
	results := make(chan error, 8)
	for i := range cap(results) {
		go func() {
			<-start
			results <- b.Put(ctx, "shared/key", "text/plain", []byte{byte(i)})
		}()
	}
	close(start)
	winners := 0
	for range cap(results) {
		if err := <-results; err == nil {
			winners++
		} else if !errors.Is(err, api.ErrConflict) {
			t.Fatal(err)
		}
	}
	if winners != 1 {
		t.Fatalf("%d concurrent writers succeeded", winners)
	}
}
