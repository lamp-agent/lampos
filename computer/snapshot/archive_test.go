package snapshot

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/s3"
)

func TestWorkspaceRoundTrip(t *testing.T) { testWorkspace(t, NewMemory(), "test-bucket") }

func TestMinIOWorkspaceRoundTrip(t *testing.T) {
	endpoint := os.Getenv("LAMP_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("set LAMP_TEST_S3_ENDPOINT for a real S3-compatible object store")
	}
	c := s3.Config{Endpoint: endpoint, Bucket: os.Getenv("LAMP_TEST_S3_BUCKET"), Region: os.Getenv("LAMP_TEST_S3_REGION"), AccessKey: os.Getenv("LAMP_TEST_S3_ACCESS_KEY"), SecretKey: os.Getenv("LAMP_TEST_S3_SECRET_KEY"), SessionToken: os.Getenv("LAMP_TEST_S3_SESSION_TOKEN")}
	client, err := s3.New(c)
	if err != nil {
		t.Fatal(err)
	}
	testWorkspace(t, client, c.Bucket)
	t.Run("published_object_verification", func(t *testing.T) {
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			t.Fatal(err)
		}
		owner := api.Scope{TenantID: "snapshot-test", UserID: fmt.Sprintf("%x", nonce)}
		a, err := New(client, c.Bucket, Limits{})
		if err != nil {
			t.Fatal(err)
		}
		const id = "verification"
		raw := sampleTar(t, tar.Header{Name: "workspace/file", Typeflag: tar.TypeReg, Size: 1024})
		ref, err := a.Save(t.Context(), owner, id, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Verify(t.Context(), owner, id, ref); err != nil {
			t.Fatal(err)
		}
		missing := ref
		missing.SHA256 = strings.Repeat("0", 64)
		missing.URI = strings.Replace(ref.URI, ref.SHA256, missing.SHA256, 1)
		if err := a.Verify(t.Context(), owner, id, missing); !errors.Is(err, ErrObjectMismatch) {
			t.Fatal("missing S3 object", err)
		}
		key, err := a.key(owner, id, ref)
		if err != nil {
			t.Fatal(err)
		}
		for _, size := range []int64{ref.Size, ref.Size + 1} {
			if err := client.Put(t.Context(), key, "application/zstd", bytes.Repeat([]byte{7}, int(size))); err != nil {
				t.Fatal(err)
			}
			if err := a.Verify(t.Context(), owner, id, ref); !errors.Is(err, ErrObjectMismatch) {
				t.Fatal("corrupt S3 object", err)
			}
		}
		again, err := a.Save(t.Context(), owner, id, bytes.NewReader(raw))
		if err != nil || again != ref {
			t.Fatal(again, err)
		}
		if err := a.Verify(t.Context(), owner, id, ref); err != nil {
			t.Fatal("repaired S3 object", err)
		}
	})
}

func testWorkspace(t *testing.T, objects Objects, bucket string) {
	t.Helper()
	ctx := t.Context()
	node1, err := New(objects, bucket, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	node2, err := New(objects, bucket, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "snapshot-test", UserID: t.Name()}
	root := t.TempDir()
	for _, dir := range []string{"workspace/nested/empty", ".lamp-state/jobs"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	data := bytes.Repeat([]byte("portable workspace\x00"), 28000)
	if err := os.WriteFile(filepath.Join(root, "workspace/nested/state"), data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ".lamp-state/jobs/receipt"), []byte("done"), 0600); err != nil {
		t.Fatal(err)
	}
	r, w := io.Pipe()
	go func() { w.CloseWithError(Pack(ctx, root, w, Limits{})) }()
	ref, err := node1.Save(ctx, owner, "sandbox-A", r)
	r.Close()
	if err != nil {
		t.Fatal(err)
	}
	if ref.Size >= int64(len(data)) || !strings.HasSuffix(ref.URI, ref.SHA256+".tar.zst") {
		t.Fatalf("invalid archive statistics %+v", ref)
	}
	if err := ref.Validate(owner, "sandbox-A"); err != nil {
		t.Fatal(err)
	}
	if err := ref.Validate(api.Scope{TenantID: owner.TenantID, UserID: "different"}, "sandbox-A"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted another user's snapshot receipt", err)
	}
	for _, uri := range []string{strings.Replace(ref.URI, "s3://", "https://", 1), strings.Replace(ref.URI, bucket+"/", "bucket..name/", 1), ref.URI + "?other=1", ref.URI + "#fragment"} {
		bad := ref
		bad.URI = uri
		if err := bad.Validate(owner, "sandbox-A"); err == nil {
			t.Fatal("accepted non-canonical snapshot reference")
		}
	}
	var raw bytes.Buffer
	if err := node2.Restore(ctx, api.Scope{TenantID: "another", UserID: owner.UserID}, "sandbox-A", ref, &raw); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("cross tenant restore", err)
	}
	if err := node2.Restore(ctx, owner, "sandbox-B", ref, &raw); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("cross sandbox restore", err)
	}
	if raw.Len() != 0 {
		t.Fatal("wrote forbidden workspace")
	}
	if err := node2.Restore(ctx, owner, "sandbox-A", ref, &raw); err != nil {
		t.Fatal(err)
	}
	retry, err := node2.Save(ctx, owner, "sandbox-A", bytes.NewReader(raw.Bytes()))
	if err != nil || retry != ref {
		t.Fatalf("immutable workspace retry: %+v %v", retry, err)
	}
	dest := t.TempDir()
	if err := Unpack(ctx, bytes.NewReader(raw.Bytes()), dest, Limits{}); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(dest, "workspace/nested/state"))
	if err != nil || !bytes.Equal(data, got) {
		t.Fatal("restored content mismatch", err)
	}
	got, err = os.ReadFile(filepath.Join(dest, ".lamp-state/jobs/receipt"))
	if err != nil || string(got) != "done" {
		t.Fatal("lost private state", err)
	}
	s, err := os.Stat(filepath.Join(dest, "workspace/nested/empty"))
	if err != nil || !s.IsDir() {
		t.Fatal("missing empty directory", err)
	}
	if err := Unpack(ctx, bytes.NewReader(raw.Bytes()), dest, Limits{}); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("accepted populated restore root", err)
	}
}

func sampleTar(t *testing.T, headers ...tar.Header) []byte {
	t.Helper()
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	for _, h := range headers {
		if err := w.WriteHeader(&h); err != nil {
			t.Fatal(err)
		}
		if h.Size > 0 {
			if _, err := io.CopyN(w, strings.NewReader(strings.Repeat("x", int(h.Size))), h.Size); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func TestArchiveValidationBeforePublication(t *testing.T) {
	m := NewMemory()
	a, err := New(m, "snapshot-test", Limits{MaxBytes: 32, MaxEntries: 2, MaxCompressedBytes: 8192})
	if err != nil {
		t.Fatal(err)
	}
	o := api.Scope{TenantID: "t", UserID: "u"}
	file := tar.Header{Name: "state", Typeflag: tar.TypeReg, Size: 1, Mode: 0600}
	good := sampleTar(t, file)
	pax := sampleTar(t, tar.Header{Name: strings.Repeat("n", 120), Format: tar.FormatPAX, Typeflag: tar.TypeReg})
	if pax[156] != tar.TypeXHeader {
		t.Fatal("expected an extended header in test tar")
	}
	for n, raw := range map[string][]byte{
		"short-trailer": good[:len(good)-512], "garbage": append(bytes.Clone(good), 'x'),
		"parent":        sampleTar(t, tar.Header{Name: "../outside", Typeflag: tar.TypeReg}),
		"absolute":      sampleTar(t, tar.Header{Name: "/", Typeflag: tar.TypeDir}),
		"file_limit":    sampleTar(t, tar.Header{Name: "big", Size: 33, Typeflag: tar.TypeReg}),
		"implicit_dirs": sampleTar(t, tar.Header{Name: "deep/tree/leaf", Typeflag: tar.TypeReg}),
		"link":          sampleTar(t, tar.Header{Name: "link", Typeflag: tar.TypeSymlink, Linkname: "state"}),
		"hardlink":      sampleTar(t, tar.Header{Name: "link", Typeflag: tar.TypeLink, Linkname: "state"}),
		"duplicate":     sampleTar(t, file, file), "collision": sampleTar(t, file, tar.Header{Name: "STATE", Typeflag: tar.TypeReg}),
		"device":        sampleTar(t, tar.Header{Name: "device", Typeflag: tar.TypeChar}),
		"truncated_pax": append(bytes.Clone(pax[:1024]), make([]byte, 512)...),
	} {
		t.Run(n, func(t *testing.T) {
			ref, err := a.Save(t.Context(), o, "one", bytes.NewReader(raw))
			if err == nil || ref != (Ref{}) || len(m.data) != 0 {
				t.Fatalf("published invalid input %+v, %v", ref, err)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := a.Save(ctx, o, "one", bytes.NewReader(good)); !errors.Is(err, context.Canceled) || len(m.data) != 0 {
		t.Fatal(err)
	}
	ref, err := a.Save(t.Context(), o, "one", bytes.NewReader(good))
	if err != nil {
		t.Fatal(err)
	}
	key, err := a.key(o, "one", ref)
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.Save(t.Context(), o, "one", io.MultiReader(bytes.NewReader(good[:600]), errorReader{}))
	if err == nil || len(m.data) != 1 {
		t.Fatal("incomplete source published")
	}
	m.data[key][len(m.data[key])/2] ^= 0x40
	var output bytes.Buffer
	if err := a.Restore(t.Context(), o, "one", ref, &output); err == nil || output.Len() != 0 {
		t.Fatal("emitted bytes from a corrupt object", err)
	}
}

type errorReader struct{}

func (errorReader) Read([]byte) (int, error) { return 0, errors.New("source unavailable") }

func TestPackOmitsNoUnsupportedEntries(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "base")
	if err := os.WriteFile(path, []byte("receipt"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"hard", "symbolic"} {
		t.Run(kind, func(t *testing.T) {
			dest := filepath.Join(root, kind)
			var err error
			if kind == "hard" {
				err = os.Link(path, dest)
			} else {
				err = os.Symlink(path, dest)
			}
			if err != nil {
				t.Skipf("%s links unavailable on test filesystem", kind)
			}
			defer os.Remove(dest)
			if err := Pack(t.Context(), root, io.Discard, Limits{}); err == nil {
				t.Fatal(fmt.Sprintf("accepted %s link", kind))
			}
		})
	}
}

func TestPackGuestRequiresBothManagedDirectories(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"workspace", ".lamp-state", "lost+found"} {
		if err := os.Mkdir(filepath.Join(root, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"node-private", ".lamp-state/instance", "workspace/file"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	if err := PackGuest(t.Context(), root, &buf, Limits{MaxEntries: 4}); err != nil {
		t.Fatal(err)
	}
	target := t.TempDir()
	if err := Unpack(t.Context(), &buf, target, Limits{}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"lost+found", "node-private"} {
		if _, err := os.Lstat(filepath.Join(target, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected node-owned entry %q (%v)", name, err)
		}
	}
	for _, name := range []string{".lamp-state/instance", "workspace/file"} {
		b, err := os.ReadFile(filepath.Join(target, name))
		if err != nil || string(b) != name {
			t.Fatalf("missing managed entry %q (%v)", name, err)
		}
	}
	if err := os.Rename(filepath.Join(root, "workspace"), filepath.Join(root, "previous")); err != nil {
		t.Fatal(err)
	}
	if err := PackGuest(t.Context(), root, io.Discard, Limits{}); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("expected missing workspace", err)
	}
	if err := os.WriteFile(filepath.Join(root, "workspace"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := PackGuest(t.Context(), root, io.Discard, Limits{}); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("accepted a file at a managed directory path", err)
	}
}

func TestRestoreVerifiesDigestAndLogicalQuotaBeforeWriting(t *testing.T) {
	m := NewMemory()
	a, err := New(m, "test-bucket", Limits{MaxBytes: 1024})
	if err != nil {
		t.Fatal(err)
	}
	o := api.Scope{TenantID: "t", UserID: "u"}
	save := func(n int64) (Ref, string) {
		raw := sampleTar(t, tar.Header{Name: "a", Typeflag: tar.TypeReg, Size: n})
		ref, err := a.Save(t.Context(), o, "disk", bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		key, err := a.key(o, "disk", ref)
		if err != nil {
			t.Fatal(err)
		}
		return ref, key
	}
	r1, k1 := save(1)
	r2, k2 := save(1024)
	m.data[k1] = bytes.Clone(m.data[k2])
	r1.Size = r2.Size
	var out bytes.Buffer
	if err := a.Restore(t.Context(), o, "disk", r1, &out); !errors.Is(err, api.ErrInvalid) || out.Len() != 0 {
		t.Fatal("accepted a valid replacement blob with the wrong digest", err)
	}
	small, err := New(m, "test-bucket", Limits{MaxBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	if err := small.Restore(t.Context(), o, "disk", r2, &out); !errors.Is(err, errLimit) || out.Len() != 0 {
		t.Fatal("restored a workspace in excess of destination quota", err)
	}
}
