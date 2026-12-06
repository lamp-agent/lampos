package node

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/computer/snapshot"
)

type observedBoot struct {
	drivers.HypervisorDriver
	calls int
	text  string
}

func (d *observedBoot) Boot(_ context.Context, _ drivers.Spec, src io.Reader) error {
	d.calls++
	r := tar.NewReader(src)
	if _, err := r.Next(); err != nil {
		return err
	}
	b, err := io.ReadAll(r)
	d.text = string(b)
	return err
}

type replacementObjects struct {
	*snapshot.Memory
	key string
}

func (s *replacementObjects) OpenStream(ctx context.Context, key string, size int64) (io.ReadCloser, error) {
	return s.Memory.OpenStream(ctx, s.key, size)
}

func TestBootWaitsForVerifiedArchive(t *testing.T) {
	objects := &replacementObjects{Memory: snapshot.NewMemory()}
	a, err := snapshot.New(objects, "test-bucket", snapshot.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	s := drivers.Spec{Owner: api.Scope{TenantID: "tenant", UserID: "user"}, SandboxID: "sandbox", NodeID: "node", Generation: 1, Fence: 1, Security: security.Default()}
	var raw bytes.Buffer
	w := tar.NewWriter(&raw)
	if err := w.WriteHeader(&tar.Header{Name: "workspace/data", Typeflag: tar.TypeReg, Size: 4, Mode: 0600}); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(w, "data"); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	ref, err := a.Save(t.Context(), s.Owner, s.SandboxID, &raw)
	if err != nil {
		t.Fatal(err)
	}
	objects.key = strings.TrimPrefix(ref.URI, "s3://test-bucket/")
	d := &observedBoot{}
	n, err := New(Config{ID: s.NodeID, StateDir: t.TempDir(), GuestKey: make([]byte, 32), Personal: d, Workers: d, Archive: a})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	forged := ref
	forged.SHA256 = strings.Repeat("0", 64)
	forged.URI = strings.Replace(ref.URI, ref.SHA256, forged.SHA256, 1)
	if err := n.Boot(t.Context(), s, &forged); !errors.Is(err, api.ErrInvalid) || d.calls != 0 {
		t.Fatal("invalid digest reached driver boot", err, d.calls)
	}
	if err := n.Boot(t.Context(), s, &ref); err != nil || d.calls != 1 || d.text != "data" {
		t.Fatal("verified retry failed", err, d.calls, d.text)
	}
}
