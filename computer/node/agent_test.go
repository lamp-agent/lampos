package node

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers/mock"
	"github.com/lamp-agent/lampos/computer/snapshot"
)

func TestExistingGuestConnectionRevokedAtFenceChange(t *testing.T) {
	ctx := t.Context()
	key := bytes.Repeat([]byte{41}, 32)
	d, err := mock.New(t.TempDir(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	cfg := Config{ID: "west", StateDir: t.TempDir(), GuestKey: key, Personal: d, Workers: d, Archive: &snapshot.Archive{}}
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	spec, err := a.WorkerSpec("first")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Boot(ctx, spec, nil); err != nil {
		t.Fatal(err)
	}
	old, err := a.Guest(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	if err := old.Health(ctx); err != nil {
		t.Fatal(err)
	}
	next := spec
	next.Fence++
	if _, err := a.Token(ctx, next); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("read advanced a fence: %v", err)
	}
	if err := old.Health(ctx); err != nil {
		t.Fatal(err)
	}
	if err = a.Boot(ctx, next, nil); err != nil {
		t.Fatal(err)
	}
	// The HTTP/2 transport keeps its old connection. Both reuse of that
	// connection and its automatic reconnect must obey the new fence.
	if err = old.WriteFile(ctx, "stale.txt", bytes.NewBufferString("old")); err == nil {
		t.Fatal("a stale HTTP/2 client retained write access")
	}
	if _, err = a.Token(ctx, spec); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("stale token request: %v", err)
	}
	current, err := a.Guest(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	if err = current.Health(ctx); err != nil {
		t.Fatal(err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	if err = current.Health(ctx); err == nil {
		t.Fatal("connection outlived the node service")
	}
	// A mock backend can keep its own metadata and guest-owned JSON
	// under the configured root. Only node fence shards form the inventory.
	volumes := filepath.Join(cfg.StateDir, "mock-volumes", "workspace")
	if err = os.MkdirAll(volumes, 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(volumes, "state.json"), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	reopened, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if _, err = reopened.Token(ctx, spec); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("restart lost fence: %v", err)
	}
	n, err := reopened.ActiveSandboxes(ctx)
	if err != nil || n != 1 {
		t.Fatalf("active inventory after restart = %d, %v", n, err)
	}
}
