package edgeexec

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

const childFlag = "--edge-exec-test-child"

func TestMain(m *testing.M) {
	if len(os.Args) > 2 && os.Args[1] == childFlag {
		os.Exit(testChild(os.Args[2:]))
	}
	os.Exit(m.Run())
}

func testChild(args []string) int {
	switch args[0] {
	case "inspect":
		p, err := os.ReadFile("marker")
		if err != nil {
			return 71
		}
		fmt.Printf("%s|%s|%s", p, os.Getenv("LAMP_EDGE_TEST_SECRET"), strings.Join(args[1:], "|"))
		return 42
	case "flood":
		p := bytes.Repeat([]byte("x"), edge.MaxExecOutputBytes+10)
		os.Stdout.Write(p)
		os.Stderr.Write(p)
	case "group":
		cmd := exec.Command(os.Args[0], childFlag, "listen")
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if cmd.Run() != nil {
			return 72
		}
	case "listen":
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			return 73
		}
		defer l.Close()
		// Publish a complete listener address atomically.
		if os.WriteFile("address.pending", []byte(l.Addr().String()), 0600) != nil ||
			os.Rename("address.pending", "address") != nil {
			return 74
		}
		time.Sleep(time.Minute)
	case "delay":
		time.Sleep(time.Minute)
	}
	return 0
}

func fixture(t *testing.T) (*os.Root, string, string) {
	t.Helper()
	path := t.TempDir()
	root, err := os.OpenRoot(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return root, path, exe
}

func TestRunExactArgvEnvironmentAndCwd(t *testing.T) {
	root, dir, exe := fixture(t)
	t.Setenv("LAMP_EDGE_TEST_SECRET", "parent only")
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sub", "marker"), []byte("inside"), 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{exe, childFlag, "inspect", "one arg", "", "x&y", "$(literal)", "quote\"end"}
	result, err := Run(t.Context(), root, args, "sub", 0)
	if err != nil || result.ExitCode != 42 || string(result.Stdout) != "inside||one arg||x&y|$(literal)|quote\"end" {
		t.Fatalf("result %+v, err %v", result, err)
	}
}

func TestRunBounds(t *testing.T) {
	root, _, exe := fixture(t)
	result, err := Run(t.Context(), root, []string{exe, childFlag, "flood"}, ".", 0)
	if err != nil || result.ExitCode != 0 || !result.StdoutTruncated || !result.StderrTruncated ||
		len(result.Stdout) != edge.MaxExecOutputBytes || len(result.Stderr) != edge.MaxExecOutputBytes {
		t.Fatalf("stdout=%d stderr=%d exit=%d err=%v", len(result.Stdout), len(result.Stderr), result.ExitCode, err)
	}
	if _, err := Run(t.Context(), root, []string{exe, childFlag, "delay"}, ".", 25*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("timeout", err)
	}
	for _, duration := range []time.Duration{-1, 5*time.Minute + 1} {
		if _, err := Run(t.Context(), root, []string{exe}, ".", duration); !errors.Is(err, api.ErrInvalid) {
			t.Fatal("invalid timeout", duration, err)
		}
	}
}

func TestRunCancellationReleasesDescendant(t *testing.T) {
	root, dir, exe := fixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := Run(ctx, root, []string{exe, childFlag, "group"}, ".", 0)
		done <- err
	}()
	var address []byte
	var err error
	for {
		if address, err = os.ReadFile(filepath.Join(dir, "address")); err == nil {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("group never opened listener: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("tcp4", string(address), 100*time.Millisecond)
	if err == nil {
		conn.Close()
		t.Fatal("listener survived process-group cancellation")
	}
}

func TestRunRefusesUnsafeInputs(t *testing.T) {
	root, dir, exe := fixture(t)
	for _, cwd := range []string{"../outside", "/absolute", ".git", ".git/objects"} {
		if _, err := Run(t.Context(), root, []string{exe}, cwd, 0); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("cwd %q: %v", cwd, err)
		}
	}
	for _, argv := range [][]string{nil, {""}, {exe, "null\x00"}, {"./local"}, {"a/b"}} {
		if _, err := Run(t.Context(), root, argv, ".", 0); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("argv %q: %v", argv, err)
		}
	}
	name := "sh"
	if runtime.GOOS == "windows" {
		name = "cmd.exe"
	}
	if _, err := Run(t.Context(), root, []string{name}, ".", 0); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("shell %q: %v", name, err)
	}
	if err := os.Symlink(t.TempDir(), filepath.Join(dir, "link")); err == nil {
		if _, err := Run(t.Context(), root, []string{exe}, "link", 0); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("escaping cwd symlink: %v", err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(".git", filepath.Join(dir, "alias")); err == nil {
		if _, err := Run(t.Context(), root, []string{exe}, "alias", 0); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("protected cwd symlink: %v", err)
		}
	}
}
