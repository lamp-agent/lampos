package mock_test

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/drivers/mock"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/security"
)

func newNode(t *testing.T, dir string, key []byte) *mock.Driver {
	t.Helper()
	d, err := mock.New(dir, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	return d
}

func guest(t *testing.T, d *mock.Driver, s drivers.Spec, key []byte) *guestd.Client {
	t.Helper()
	token, err := drivers.GuestToken(key, s)
	if err != nil {
		t.Fatal(err)
	}
	c, err := guestd.NewClient(s.InstanceID(), token, func(ctx context.Context) (net.Conn, error) { return d.DialGuest(ctx, s) })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestMockColdRestoreAndStaleControl(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	rootA, rootB := t.TempDir(), t.TempDir()
	aKey, bKey := bytes.Repeat([]byte{11}, 32), bytes.Repeat([]byte{22}, 32)
	a, b := newNode(t, rootA, aKey), newNode(t, rootB, bKey)
	if dup, err := mock.New(rootA, aKey); err == nil {
		dup.Close()
		t.Fatal("duplicate controller")
	}
	s := drivers.Spec{Owner: api.Scope{TenantID: "tenant", UserID: "owner"}, SandboxID: "desk", NodeID: "a", Generation: 1, Fence: 1, Security: security.Default()}
	if err := a.Boot(ctx, s, nil); err != nil {
		t.Fatal(err)
	}
	first := guest(t, a, s, aKey)
	if err := first.EnsureSession(ctx, "ses_A", "TASK_SUBSESSION", "First task", "dot-default", 1); err != nil {
		t.Fatal(err)
	}
	if err := first.WriteFile(ctx, "state.txt", strings.NewReader("preserved")); err != nil {
		t.Fatal(err)
	}
	if _, err := first.AttachOrStartJob(ctx, guestd.ExecRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Key: "no-host", Argv: []string{"echo", "test"}}); err == nil {
		t.Fatal("mock accepted host command")
	}
	if err := a.ExportWorkspace(ctx, s, io.Discard); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	fenced := s
	fenced.Fence++
	if err := a.Pause(ctx, fenced); err != nil {
		t.Fatal(err)
	}
	if err := first.Health(ctx); err == nil {
		t.Fatal("old live connection remained usable")
	}
	if err := a.Resume(ctx, s); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale resume", err)
	}
	if _, err := a.DialGuest(ctx, fenced); !errors.Is(err, api.ErrConflict) {
		t.Fatal("dialed paused guest", err)
	}
	if err := a.Resume(ctx, fenced); err != nil {
		t.Fatal(err)
	}
	if err := guest(t, a, fenced, aKey).Health(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Pause(ctx, fenced); err != nil {
		t.Fatal(err)
	}
	sourceSkills := filepath.Join(rootA, s.InstanceID(), s.InstanceID(), "skills")
	bundleDir := filepath.Join(sourceSkills, "cached-bundle")
	if err := os.Mkdir(bundleDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bundleDir, ".ready"), nil, 0444); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(bundleDir, 0555); err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	if err := a.ExportWorkspace(ctx, fenced, &archive); err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(bytes.NewReader(archive.Bytes()))
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(h.Name, "cached-bundle") || strings.HasPrefix(h.Name, "skills") {
			t.Fatalf("exported per-generation bundle member %q", h.Name)
		}
	}
	if err := a.Destroy(ctx, fenced); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(sourceSkills); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("old compute retained its bundle store: %v", err)
	}
	if err := a.Destroy(ctx, fenced); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := newNode(t, rootA, aKey)
	if err := reopened.Boot(ctx, s, nil); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale boot after restart", err)
	}
	if err := reopened.Boot(ctx, fenced, nil); !errors.Is(err, api.ErrConflict) {
		t.Fatal("resurrected tombstone", err)
	}

	dst := fenced
	dst.NodeID = "b"
	dst.Fence++
	dst.Generation++
	other := dst
	other.Owner.UserID = "another"
	if err := b.Boot(ctx, other, bytes.NewReader(archive.Bytes())); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("restored another owner's archive", err)
	}
	if _, err := b.DialGuest(ctx, other); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("failed restore exposed guest", err)
	}
	if err := b.Boot(ctx, dst, bytes.NewReader(archive.Bytes())); err != nil {
		t.Fatal(err)
	}
	stable := dst
	stable.Generation = 1
	nextSkills := filepath.Join(rootB, stable.InstanceID(), dst.InstanceID(), "skills")
	entries, err := os.ReadDir(nextSkills)
	if err != nil || len(entries) != 0 {
		t.Fatalf("fresh compute bundle store = %v, %v", entries, err)
	}
	if err := b.Boot(ctx, dst, strings.NewReader("unused duplicate restore")); err != nil {
		t.Fatal(err)
	}
	second := guest(t, b, dst, bKey)
	index, err := second.ReadFile(ctx, "sessions/index.json")
	if err != nil {
		t.Fatal(err)
	}
	var sessions []struct {
		ID    string `json:"session_id"`
		Title string `json:"title"`
	}
	err = json.NewDecoder(index).Decode(&sessions)
	index.Close()
	if err != nil || len(sessions) != 1 || sessions[0].ID != "ses_A" || sessions[0].Title != "First task" {
		t.Fatalf("restored session manifest = %+v, %v", sessions, err)
	}
	file, err := second.ReadFile(ctx, "state.txt")
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(file)
	file.Close()
	if err != nil || string(data) != "preserved" {
		t.Fatal(string(data), err)
	}
	st, err := second.Stat(ctx, "state.txt")
	if err != nil || st.Size != int64(len("preserved")) {
		t.Fatal(st, err)
	}
}
