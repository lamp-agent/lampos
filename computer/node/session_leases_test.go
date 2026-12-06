package node

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/computer/drivers/mock"
	"github.com/lamp-agent/lampos/computer/lifecycle"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/snapshot"
)

func TestSharedSessionLeasesAndColdRestore(t *testing.T) {
	t.Run("in_process_objects", func(t *testing.T) { sharedColdRestore(t, snapshot.NewMemory(), "test-bucket") })
	t.Run("s3", func(t *testing.T) {
		if os.Getenv("LAMP_TEST_S3_ENDPOINT") == "" {
			t.Skip("set LAMP_TEST_S3_ENDPOINT for the S3 restore test")
		}
		cfg := s3.Config{Endpoint: os.Getenv("LAMP_TEST_S3_ENDPOINT"), Bucket: os.Getenv("LAMP_TEST_S3_BUCKET"), Region: os.Getenv("LAMP_TEST_S3_REGION"), AccessKey: os.Getenv("LAMP_TEST_S3_ACCESS_KEY"), SecretKey: os.Getenv("LAMP_TEST_S3_SECRET_KEY"), SessionToken: os.Getenv("LAMP_TEST_S3_SESSION_TOKEN")}
		client, err := s3.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		sharedColdRestore(t, client, cfg.Bucket)
	})
}

func sharedColdRestore(t *testing.T, objects snapshot.Objects, bucket string) {
	t.Helper()
	ctx := t.Context()
	key := bytes.Repeat([]byte{19}, 32)
	root := t.TempDir()
	driver, err := mock.New(root, key)
	if err != nil {
		t.Fatal(err)
	}
	defer driver.Close()
	archive, err := snapshot.New(objects, bucket, snapshot.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := New(Config{ID: "local", StateDir: t.TempDir(), GuestKey: key, Personal: driver, Workers: driver, Archive: archive})
	if err != nil {
		t.Fatal(err)
	}
	defer agent.Close()
	fleet, err := scheduler.NewMemory(scheduler.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err = fleet.Heartbeat(ctx, scheduler.Node{ID: "local", Capacity: scheduler.Resources{CPUMillis: 3000, MemoryBytes: 4 << 30, DiskBytes: 8 << 30}}); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	manager, err := lifecycle.New(lifecycle.Config{Repository: lifecycle.NewMemory(), Allocator: fleet, Nodes: agent, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	var salt [12]byte
	if _, err := rand.Read(salt[:]); err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "lease-test", UserID: hex.EncodeToString(salt[:])}
	use := func(action, id string) {
		t.Helper()
		if err := manager.SandboxLease(ctx, owner, action, wire.SandboxLeaseRequest{SessionID: id, RunID: "run-" + id, Epoch: 1}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(tier lifecycle.Tier, refs int) lifecycle.Record {
		t.Helper()
		r, err := manager.Get(ctx, owner)
		if err != nil || r.Tier != tier || r.ActiveLeaseCount != refs {
			t.Fatalf("wanted %s/%d, got %+v (%v)", tier, refs, r, err)
		}
		return r
	}
	use(wire.LeaseAcquire, "ses_A")
	use(wire.LeaseAcquire, "ses_B")
	check(lifecycle.Hot, 2)
	first, err := manager.Wake(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	firstGuest, err := agent.Guest(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	defer firstGuest.Close()
	for _, session := range []string{"ses_A", "ses_B"} {
		if err := firstGuest.EnsureSession(ctx, session, "TASK_SUBSESSION", session, "dot-default", 1); err != nil {
			t.Fatal(err)
		}
	}
	files := []string{"sessions/ses_A/result", "sessions/ses_B/result", "shared/report", "env/settings", "browser-profile/state"}
	for _, name := range files {
		if err := firstGuest.WriteFile(ctx, name, strings.NewReader(name)); err != nil {
			t.Fatal(err)
		}
	}
	use(wire.LeaseRelease, "ses_A")
	// Advance the idle controller beyond both thresholds with no guest RPC.
	// The independent lease clock still has a live B reference.
	now = now.Add(2 * time.Hour)
	if err := manager.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	check(lifecycle.Hot, 1)
	if err := manager.Evict(ctx, owner); !errors.Is(err, lifecycle.ErrBusy) {
		t.Fatal(err)
	}
	use(wire.LeaseRenew, "ses_B")
	use(wire.LeaseRelease, "ses_B")
	if err := manager.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	check(lifecycle.Hot, 0)
	now = now.Add(11 * time.Minute)
	if err := manager.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	check(lifecycle.Warm, 0)
	now = now.Add(61 * time.Minute)
	if err := manager.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	cold := check(lifecycle.Cold, 0)
	if cold.Snapshot == nil || cold.Current.NodeID != "" {
		t.Fatal("cold record still has compute or lacks a snapshot")
	}
	if _, err := os.Stat(filepath.Join(root, first.InstanceID(), first.InstanceID())); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("old compute disk still exists: %v", err)
	}
	if err := archive.Verify(ctx, owner, first.ArchiveID(), *cold.Snapshot); err != nil {
		t.Fatal(err)
	}
	use(wire.LeaseAcquire, "ses_C")
	last, err := manager.Wake(ctx, owner)
	if err != nil || last.Generation <= first.Generation || last.InstanceID() == first.InstanceID() || last.SandboxID != first.SandboxID {
		t.Fatal(last, err)
	}
	secondGuest, err := agent.Guest(ctx, last)
	if err != nil {
		t.Fatal(err)
	}
	defer secondGuest.Close()
	if err := secondGuest.EnsureSession(ctx, "ses_C", "TASK_SUBSESSION", "resumed", "dot-default", 1); err != nil {
		t.Fatal(err)
	}
	for _, name := range files {
		r, err := secondGuest.ReadFile(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(r)
		r.Close()
		if err != nil || string(data) != name {
			t.Fatalf("%s: %q (%v)", name, data, err)
		}
	}
	if err := secondGuest.WriteFile(ctx, "sessions/ses_C/result", strings.NewReader("new work")); err != nil {
		t.Fatal(err)
	}
	use(wire.LeaseRelease, "ses_C")
}
