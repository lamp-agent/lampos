package node

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/drivers/mock"
	"github.com/lamp-agent/lampos/computer/lifecycle"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/snapshot"
)

var errOfflineObjects = errors.New("test object service unavailable")

type repairObjects struct {
	*snapshot.Memory
	fault    string
	failPut  bool
	afterPut string
	puts     int
}

func (s *repairObjects) PutStream(ctx context.Context, key, mime string, data io.Reader, size int64, hash string) error {
	s.puts++
	if s.failPut {
		return errOfflineObjects
	}
	err := s.Memory.PutStream(ctx, key, mime, data, size, hash)
	if err == nil {
		s.fault = s.afterPut
	}
	return err
}

func (s *repairObjects) OpenStream(ctx context.Context, key string, size int64) (io.ReadCloser, error) {
	switch s.fault {
	case "missing":
		return nil, fs.ErrNotExist
	case "offline":
		return nil, errOfflineObjects
	case "corrupt":
		r, err := s.Memory.OpenStream(ctx, key, size)
		if err != nil {
			return nil, err
		}
		b, err := io.ReadAll(r)
		r.Close()
		if err != nil {
			return nil, err
		}
		b[0] ^= 1
		return io.NopCloser(bytes.NewReader(b)), nil
	}
	return s.Memory.OpenStream(ctx, key, size)
}

func TestEvictionRepairsOnlyVerifiedCachedArchive(t *testing.T) {
	for _, fault := range []string{"missing", "corrupt"} {
		t.Run(fault, func(t *testing.T) {
			ctx := t.Context()
			key := bytes.Repeat([]byte{21}, 32)
			d, err := mock.New(t.TempDir(), key)
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			objects := &repairObjects{Memory: snapshot.NewMemory()}
			archive, err := snapshot.New(objects, "test-bucket", snapshot.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			n, err := New(Config{ID: "local", StateDir: t.TempDir(), GuestKey: key, Personal: d, Workers: d, Archive: archive})
			if err != nil {
				t.Fatal(err)
			}
			defer n.Close()
			fleet, err := scheduler.NewMemory(scheduler.Config{})
			if err != nil {
				t.Fatal(err)
			}
			if err = fleet.Heartbeat(ctx, scheduler.Node{ID: n.NodeID(), Capacity: scheduler.Resources{CPUMillis: 3000, MemoryBytes: 4 << 30, DiskBytes: 4 << 30}}); err != nil {
				t.Fatal(err)
			}
			manager, err := lifecycle.New(lifecycle.Config{Repository: lifecycle.NewMemory(), Allocator: fleet, Nodes: n})
			if err != nil {
				t.Fatal(err)
			}
			owner := api.Scope{TenantID: "org", UserID: "user"}
			if err := manager.WithActive(ctx, owner, func(ctx context.Context, s drivers.Spec) error {
				g, err := n.Guest(ctx, s)
				if err != nil {
					return err
				}
				defer g.Close()
				return g.WriteFile(ctx, "file", strings.NewReader("only-copy"))
			}); err != nil {
				t.Fatal(err)
			}
			if err := manager.Pause(ctx, owner); err != nil {
				t.Fatal(err)
			}
			checkWarm := func() {
				t.Helper()
				row, err := manager.Get(ctx, owner)
				if err != nil || row.Tier != lifecycle.Warm || row.Current.NodeID != n.NodeID() || row.Snapshot == nil {
					t.Fatal("lost warm workspace", err, row)
				}
			}
			checkWarm()
			before := objects.puts
			objects.fault = "offline"
			if err := manager.Evict(ctx, owner); !errors.Is(err, errOfflineObjects) || objects.puts != before {
				t.Fatal("read outage initiated a new upload", err, objects.puts)
			}
			checkWarm()
			objects.fault, objects.failPut = fault, true
			if err := manager.Evict(ctx, owner); !errors.Is(err, errOfflineObjects) || objects.puts != before+1 {
				t.Fatal("unavailable repair", err, objects.puts)
			}
			checkWarm()
			objects.failPut, objects.afterPut = false, "offline"
			if err := manager.Evict(ctx, owner); !errors.Is(err, errOfflineObjects) || objects.puts != before+2 {
				t.Fatal("repair accepted without readback", err, objects.puts)
			}
			checkWarm()
			objects.fault, objects.afterPut = "", ""
			if err := manager.Evict(ctx, owner); err != nil || objects.puts != before+2 {
				t.Fatal("retry failed to use repaired object", err)
			}
			row, err := manager.Get(ctx, owner)
			if err != nil || row.Tier != lifecycle.Cold {
				t.Fatal(row, err)
			}
			if err := manager.WithActive(ctx, owner, func(ctx context.Context, s drivers.Spec) error {
				g, err := n.Guest(ctx, s)
				if err != nil {
					return err
				}
				defer g.Close()
				r, err := g.ReadFile(ctx, "file")
				if err != nil {
					return err
				}
				defer r.Close()
				b, err := io.ReadAll(r)
				if err == nil && string(b) != "only-copy" {
					return errors.New("repaired archive lost workspace")
				}
				return err
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
