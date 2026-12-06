package cluster

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/drivers/mock"
	"github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/computer/lifecycle"
	"github.com/lamp-agent/lampos/computer/node"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/snapshot"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestErasureThroughControllerAndNode(t *testing.T) {
	for _, tier := range []lifecycle.Tier{lifecycle.Hot, lifecycle.Warm, lifecycle.Cold} {
		t.Run(string(tier), func(t *testing.T) {
			ctx := t.Context()
			key := bytes.Repeat([]byte{41}, 32)
			root, inventory := t.TempDir(), t.TempDir()
			driver, err := mock.New(root, key)
			if err != nil {
				t.Fatal(err)
			}
			defer driver.Close()
			archive, err := snapshot.New(snapshot.NewMemory(), "sandbox-test", snapshot.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			nodeCfg := node.Config{ID: "sg", StateDir: inventory, GuestKey: key, Personal: driver, Workers: driver, Archive: archive}
			a, err := node.New(nodeCfg)
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			var offline atomic.Bool
			route := node.Handler(a, "fixture-key")
			nodeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if offline.Load() {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				route.ServeHTTP(w, r)
			}))
			defer nodeServer.Close()
			nodes, err := node.NewRemote(map[string]string{"sg": nodeServer.URL}, nil, "fixture-key")
			if err != nil {
				t.Fatal(err)
			}
			defer nodes.Close()
			fleet, err := scheduler.NewMemory(scheduler.Config{})
			if err != nil {
				t.Fatal(err)
			}
			if err = fleet.Heartbeat(ctx, scheduler.Node{ID: "sg", Capacity: scheduler.Resources{CPUMillis: 5000, MemoryBytes: 8 << 30, DiskBytes: 20 << 30}}); err != nil {
				t.Fatal(err)
			}
			manager, err := lifecycle.New(lifecycle.Config{Repository: lifecycle.NewMemory(), Allocator: fleet, Nodes: nodes})
			if err != nil {
				t.Fatal(err)
			}
			s, err := hands.New(ctx, hands.Config{HostID: "ctrl", JobDir: t.TempDir(), Cluster: &Hands{Manager: manager, Nodes: nodes}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			owner := api.Scope{TenantID: "unique-test-tenant", UserID: "unique-test-user"}
			spec, err := manager.Wake(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			guest, err := nodes.Guest(ctx, spec)
			if err != nil {
				t.Fatal(err)
			}
			if err := guest.WriteFile(ctx, "personal.txt", strings.NewReader("sensitive data")); err != nil {
				t.Fatal(err)
			}
			guest.Close()
			if tier == lifecycle.Warm {
				err = manager.Pause(ctx, owner)
			} else if tier == lifecycle.Cold {
				err = manager.Evict(ctx, owner)
			}
			if err != nil {
				t.Fatal(err)
			}
			before, err := manager.Get(ctx, owner)
			if err != nil || before.Tier != tier {
				t.Fatal(before.Tier, err)
			}
			keys, err := identity.NewDevelopmentAuthorities()
			if err != nil {
				t.Fatal(err)
			}
			handler, err := s.SignedHandler(keys[identity.Computerd], func(context.Context, api.Scope, identity.Actor) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(handler)
			defer server.Close()
			erase := func() error {
				token, err := keys[identity.Scheduler].MintWorkload(identity.Computerd)
				if err != nil {
					return err
				}
				return wire.EraseOwner(ctx, server.Client(), server.URL, token, owner, "erase-1")
			}
			offline.Store(true)
			if err := erase(); err == nil {
				t.Fatal("acknowledged offline node")
			}
			offline.Store(false)
			for range 2 {
				if err := erase(); err != nil {
					t.Fatal(err)
				}
			}
			after, err := manager.Get(ctx, owner)
			if err != nil || after.Tier != lifecycle.Cold || after.Snapshot != nil || len(after.Retired) > 0 || after.ArchiveEpoch != 1 {
				t.Fatalf("incomplete or repeated reset: %+v %v", after, err)
			}
			if before.Snapshot != nil && archive.Verify(ctx, owner, spec.ArchiveID(), *before.Snapshot) == nil {
				t.Fatal("archive survived erasure")
			}
			held, err := fleet.Nodes(ctx)
			if err != nil || held[0].Reservations != 0 {
				t.Fatal("capacity charge survived erasure", err)
			}
			if err := a.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := node.New(nodeCfg)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if err := reopened.Boot(ctx, spec, nil); !errors.Is(err, api.ErrConflict) {
				t.Fatalf("late boot recreated generation: %v", err)
			}
			for _, dir := range []string{root, inventory} {
				err := filepath.WalkDir(dir, func(name string, d fs.DirEntry, err error) error {
					if err != nil || d.IsDir() {
						return err
					}
					if d.Name() == "personal.txt" {
						t.Fatal("NVMe file survived")
					}
					if filepath.Ext(name) != ".json" {
						return nil
					}
					b, err := os.ReadFile(name)
					if bytes.Contains(b, []byte(owner.UserID)) || bytes.Contains(b, []byte(owner.TenantID)) || bytes.Contains(b, []byte("sensitive data")) {
						t.Errorf("residual node data in %s", d.Name())
					}
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
