package skillbundle

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"testing"
	"time"
)

func rawTar(t *testing.T, headers ...tar.Header) []byte {
	t.Helper()
	var plain bytes.Buffer
	tw := tar.NewWriter(&plain)
	for _, h := range headers {
		if err := tw.WriteHeader(&h); err != nil {
			t.Fatal(err)
		}
		if h.Size > 0 {
			if _, err := tw.Write(bytes.Repeat([]byte{'x'}, int(h.Size))); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return plain.Bytes()
}
func compressTar(t *testing.T, name string, tarBytes []byte) []byte {
	t.Helper()
	var result bytes.Buffer
	z := gzip.NewWriter(&result)
	z.Name = name
	if _, err := z.Write(tarBytes); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	return result.Bytes()
}
func TestReadRejectsInvalidArchivesAndIncompleteConsumers(t *testing.T) {
	ctx := context.Background()
	guide := tar.Header{Name: "SKILL.md", Typeflag: tar.TypeReg, Size: 5, Mode: 0444, Format: tar.FormatUSTAR, ModTime: time.Unix(0, 0)}
	script := tar.Header{Name: "scripts/demo", Typeflag: tar.TypeReg, Size: 1, Mode: 0555, Format: tar.FormatUSTAR, ModTime: time.Unix(0, 0)}
	plain := rawTar(t, guide, script)
	valid := compressTar(t, "demo", plain)
	if err := Read(ctx, Digest(valid), bytes.NewReader(valid), nil); err != nil {
		t.Fatal(err)
	}
	otherDigest := Digest(nil)
	if err := Read(ctx, otherDigest, bytes.NewReader(valid), nil); err == nil {
		t.Fatal("accepted digest mismatch")
	}
	if err := Read(ctx, Digest(valid), bytes.NewReader(valid), func(string, int64, io.Reader) error { return nil }); err == nil {
		t.Fatal("accepted short consumer")
	}
	if err := Read(ctx, Digest(valid), bytes.NewReader(valid), func(string, int64, io.Reader) error { return io.ErrClosedPipe }); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal("consumer failure not propagated", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := Read(canceled, Digest(valid), bytes.NewReader(valid), nil); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation", err)
	}
	pax := script
	pax.Format = tar.FormatPAX
	pax.PAXRecords = map[string]string{"VENDOR.optional": "unsupported"}
	wrongMode := script
	wrongMode.Mode = 0777
	traversal := script
	traversal.Name = "scripts/../x"
	link := script
	link.Typeflag = tar.TypeSymlink
	link.Linkname = "../../etc"
	link.Size = 0
	overlarge := script
	overlarge.Size = MaxFile + 1
	padded := bytes.Clone(plain)
	padded[512+int(guide.Size)] = 'x'
	checksum := bytes.Clone(valid)
	checksum[len(checksum)-5] ^= 1
	for label, archive := range map[string][]byte{
		"extra-pax-field": compressTar(t, "demo", rawTar(t, guide, pax)),
		"wrong-mode":      compressTar(t, "demo", rawTar(t, guide, wrongMode)),
		"traversal":       compressTar(t, "demo", rawTar(t, guide, traversal)),
		"link":            compressTar(t, "demo", rawTar(t, guide, link)),
		"oversize-entry":  compressTar(t, "demo", rawTar(t, guide, overlarge)),
		"unbound-name":    compressTar(t, "../demo", plain),
		"no-guide":        compressTar(t, "demo", rawTar(t, script)),
		"duplicate":       compressTar(t, "demo", rawTar(t, guide, guide)),
		"missing-end":     compressTar(t, "demo", plain[:len(plain)-512]),
		"extra-tar":       compressTar(t, "demo", append(bytes.Clone(plain), 'x')),
		"padding":         compressTar(t, "demo", padded),
		"truncated-gzip":  valid[:len(valid)-1],
		"gzip-member":     append(bytes.Clone(valid), valid...),
		"trailing-data":   append(bytes.Clone(valid), 'x'),
		"gzip-checksum":   checksum,
	} {
		if err := Read(ctx, Digest(archive), bytes.NewReader(archive), nil); err == nil {
			t.Errorf("accepted %s", label)
		}
	}
}

func TestEnvAndDigestValidation(t *testing.T) {
	if !ValidEnv(map[string]string{"LAMP_SKILL_FMT2": "json"}) || !ValidEnv(nil) {
		t.Fatal("valid environment rejected")
	}
	for _, env := range []map[string]string{{"PATH": "x"}, {"LD_PRELOAD": "x"}, {"LAMP_SKILL_TEMP_DIR": "x"}, {"LAMP_SKILL_lower": ""}, {"LAMP_SKILL_": ""}, {"LAMP_SKILL_X": "x\x00z"}} {
		if ValidEnv(env) {
			t.Errorf("accepted %v", env)
		}
	}
	for _, bad := range []string{"", "sha256:../x", Digest(nil) + "\n", "sha256:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz01234567890A"} {
		if _, err := ObjectKey(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}
