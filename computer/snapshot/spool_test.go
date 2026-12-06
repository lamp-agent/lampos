package snapshot

import (
	"archive/tar"
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"runtime"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func openTestSpool(t *testing.T) io.ReadCloser {
	t.Helper()
	a, err := New(NewMemory(), "spool-test", Limits{})
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "t", UserID: "u"}
	data := sampleTar(t, tar.Header{Name: "workspace/file", Typeflag: tar.TypeReg, Size: 1024, Mode: 0600})
	ref, err := a.Save(t.Context(), owner, "sandbox", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	r, err := a.Open(t.Context(), owner, "sandbox", ref)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestVerifiedTarSpoolCleanup(t *testing.T) {
	if os.Getenv("LAMP_TEST_SNAPSHOT_EXIT_WITH_OPEN_SPOOL") == "1" {
		r := openTestSpool(t)
		if _, err := io.CopyN(io.Discard, r, 10); err != nil {
			t.Fatal(err)
		}
		os.Exit(37)
	}
	dir := t.TempDir()
	for _, key := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(key, dir)
	}
	want, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	actual, err := os.Stat(os.TempDir())
	if err != nil || !os.SameFile(want, actual) {
		t.Fatal("spool test requires a private temporary directory", err)
	}
	r := openTestSpool(t)
	list := func() int {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		return len(entries)
	}
	if runtime.GOOS == "linux" && list() != 0 {
		t.Fatal("verified plaintext has a directory entry on Linux")
	}
	if _, err := io.Copy(io.Discard, r); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if list() != 0 {
		t.Fatal("verified spool left a file after close")
	}
	if runtime.GOOS == "linux" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestVerifiedTarSpoolCleanup$")
		cmd.Env = append(os.Environ(), "LAMP_TEST_SNAPSHOT_EXIT_WITH_OPEN_SPOOL=1")
		output, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 37 {
			t.Fatalf("spool crash helper: %v, %s", err, output)
		}
		if list() != 0 {
			t.Fatal("verified spool survived abrupt process exit")
		}
	}
}
