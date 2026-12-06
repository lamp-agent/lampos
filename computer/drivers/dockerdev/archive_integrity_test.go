package dockerdev

import (
	"archive/tar"
	"bytes"
	"io"
	"testing"
)

func TestDockerArchiveNeedsCompleteSourceTrailer(t *testing.T) {
	var raw bytes.Buffer
	w := tar.NewWriter(&raw)
	const binding = "stable-disk-id"
	for _, entry := range []struct{ name, data string }{{".lamp-state/instance", binding}, {"workspace/last-file", "last-file-data"}} {
		if err := w.WriteHeader(&tar.Header{Name: entry.name, Mode: 0600, Typeflag: tar.TypeReg, Size: int64(len(entry.data))}); err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(w, entry.data); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := workspaceTar(t.Context(), io.Discard, bytes.NewReader(raw.Bytes()), 1024, true, binding, "none"); err != nil {
		t.Fatal(err)
	}
	for _, length := range []int{1024, raw.Len() - 1024, raw.Len() - 512} {
		if err := workspaceTar(t.Context(), io.Discard, bytes.NewReader(raw.Bytes()[:length]), 1024, true, binding, "none"); err == nil {
			t.Fatalf("accepted %d bytes of a %d-byte source", length, raw.Len())
		}
	}
}

func TestSkippedUploadBytesCannotCompleteDockerTar(t *testing.T) {
	var raw bytes.Buffer
	w := tar.NewWriter(&raw)
	const binding = "owner"
	for _, entry := range []struct {
		name    string
		payload []byte
	}{
		{".lamp-state/instance", []byte(binding)},
		{".lamp-state/upload-incomplete", make([]byte, 4096)},
	} {
		if err := w.WriteHeader(&tar.Header{Name: entry.name, Typeflag: tar.TypeReg, Mode: 0600, Size: int64(len(entry.payload))}); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(entry.payload); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := workspaceTar(t.Context(), io.Discard, bytes.NewReader(raw.Bytes()), 1<<20, true, binding, "none"); err != nil {
		t.Fatal(err)
	}
	if err := workspaceTar(t.Context(), io.Discard, bytes.NewReader(raw.Bytes()[:raw.Len()-1024]), 1<<20, true, binding, "none"); err == nil {
		t.Fatal("interpreted skipped zero-filled data as tar terminator")
	}
}
