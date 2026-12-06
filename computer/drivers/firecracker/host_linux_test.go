//go:build linux

package firecracker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/security"
)

func TestScopedRecordsAndHostLock(t *testing.T) {
	base := t.TempDir()
	for _, dir := range []string{"uids", "meta"} {
		if err := os.Mkdir(filepath.Join(base, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	d := &Driver{cfg: Config{JailDir: base, UIDBase: 200000, UIDCount: 1}}
	s := drivers.Spec{Owner: api.Scope{TenantID: "t", UserID: "a"}, SandboxID: "personal", NodeID: "node", Generation: 1, Fence: 3, Security: security.Default()}
	l := d.loc(s)
	if err := os.Mkdir(l.meta, 0700); err != nil {
		t.Fatal(err)
	}
	uid, err := d.reserve(s)
	if err != nil {
		t.Fatal(err)
	}
	if err = store(l, instance{Spec: s, UID: uid, Phase: "hot"}); err != nil {
		t.Fatal(err)
	}
	other := s
	other.Owner.UserID = "b"
	if _, err = d.reserve(other); err == nil {
		t.Fatal("second owner shared a jailed UID")
	}
	if _, err = d.record(other); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("foreign owner acquired record", err)
	}
	stale := s
	stale.Fence--
	if _, err = d.record(stale); !errors.Is(err, api.ErrConflict) {
		t.Fatal("old fence", err)
	}
	increased := s
	increased.Security.MemoryMB++
	if _, err = d.record(increased); !errors.Is(err, api.ErrConflict) {
		t.Fatal("resource profile swap", err)
	}
	filtered := s
	filtered.Security.EgressMode = security.EgressFiltered
	if _, err = d.record(filtered); err == nil {
		t.Fatal("changed egress mode admitted")
	}
	unlock, err := d.lock(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	another := &Driver{cfg: d.cfg}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer cancel()
	_, err = another.lock(ctx, s)
	unlock()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("independent adapter bypassed node lock", err)
	}
	s.Fence++
	if _, err = another.record(s); err != nil {
		t.Fatal(err)
	}
	s.Fence--
	if _, err = d.record(s); !errors.Is(err, api.ErrConflict) {
		t.Fatal("advanced fence was not durable", err)
	}
}
