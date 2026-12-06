//go:build linux

// Package e2e exercises production entry points against disposable local services.
package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestGoldenPaths(t *testing.T) {
	prepareStorage(t)
	bin := t.TempDir()
	args := []string{"build"}
	if raceBuild {
		args = append(args, "-race")
	}
	args = append(args, "-o", bin+string(os.PathSeparator),
		"./cmd/lamp-app", "./cmd/lamp-gateway", "./cmd/lamp-runtime", "./cmd/lamp-scheduler",
		"./cmd/lamp-edge", "./cmd/lamp-realtime")
	runCommand(t, "go", args...)
	t.Setenv("LAMP_GOLDEN_BIN_DIR", bin)
	t.Run("business", func(t *testing.T) { goldenPython(t, "deploy/tests/architecture_golden.py") })
	t.Run("cognition", func(t *testing.T) { goldenPython(t, "deploy/tests/golden_cognition.py") })
	t.Run("timeline", func(t *testing.T) { goldenGo(t, "./gateway", "TestGoldenTimelineWorkflow") })
	t.Run("swarm", func(t *testing.T) { goldenGo(t, "./gateway", "TestPhase28MuseumComposition") })
	t.Run("perimeter", func(t *testing.T) { goldenGo(t, "./gateway", "TestPostgresIFCBFFApproval") })
	t.Run("continuity", func(t *testing.T) { goldenPython(t, "deploy/tests/golden_continuity.py") })
}

func projectRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatal(err)
	}
	return root
}

func python(t *testing.T) string {
	t.Helper()
	for _, name := range []string{"python3", "python"} {
		if path, err := exec.LookPath(name); err == nil {
			return path
		}
	}
	t.Fatal("golden services require Python 3")
	return ""
}

var storageKeys = []string{
	"LAMP_TEST_POSTGRES_DSN", "LAMP_TEST_VALKEY_ADDR", "LAMP_TEST_S3_ENDPOINT",
	"LAMP_TEST_S3_BUCKET", "LAMP_TEST_S3_ACCESS_KEY", "LAMP_TEST_S3_SECRET_KEY",
}

func prepareStorage(t *testing.T) {
	t.Helper()
	complete := true
	for _, key := range storageKeys {
		complete = complete && os.Getenv(key) != ""
	}
	if complete {
		if os.Getenv("LAMP_TEST_S3_REGION") == "" {
			t.Setenv("LAMP_TEST_S3_REGION", "us-east-1")
		}
		return
	}
	// Bindings travel only on the private pipe. EOF releases this suite's containers.
	cleanupDeadline := time.Now().Add(20 * time.Minute)
	if deadline, ok := t.Deadline(); ok {
		cleanupDeadline = deadline.Add(-20 * time.Second)
	}
	lease, release := context.WithDeadline(context.Background(), cleanupDeadline)
	t.Cleanup(release)
	cmd := exec.CommandContext(lease, python(t), "deploy/tests/golden_services.py", "--lease")
	cmd.Dir = projectRoot(t)
	var diagnostics bytes.Buffer
	cmd.Stderr = &diagnostics
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	// Closing stdin requests an orderly shutdown even if the parent times out.
	cmd.Cancel = in.Close
	cmd.WaitDelay = 10 * time.Second
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = in.Close()
		if err := cmd.Wait(); err != nil {
			t.Errorf("storage fixture: %v\n%s", err, safeOutput(diagnostics.String()))
		}
	})
	var bindings map[string]string
	if err := json.NewDecoder(out).Decode(&bindings); err != nil {
		t.Fatalf("storage fixture did not return its bindings: %v", err)
	}
	for _, key := range storageKeys {
		if bindings[key] == "" {
			t.Fatalf("storage fixture omitted %s", key)
		}
	}
	for key, value := range bindings {
		t.Setenv(key, value)
	}
}

func command(t *testing.T, name string, args ...string) *exec.Cmd {
	t.Helper()
	deadline, ok := t.Deadline()
	if !ok {
		deadline = time.Now().Add(30 * time.Minute)
	}
	// Leave the scenario time to retire its processes and database on timeout.
	ctx, cancel := context.WithDeadline(t.Context(), deadline.Add(-15*time.Second))
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = projectRoot(t)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGINT) }
	cmd.WaitDelay = 10 * time.Second
	return cmd
}

func safeOutput(output string) string {
	for _, key := range []string{"LAMP_TEST_POSTGRES_DSN", "LAMP_TEST_S3_SECRET_KEY"} {
		if value := os.Getenv(key); value != "" {
			output = strings.ReplaceAll(output, value, "[redacted]")
		}
	}
	return output
}

func runCommand(t *testing.T, name string, args ...string) []byte {
	t.Helper()
	out, err := command(t, name, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s: %v\n%s", filepath.Base(name), err, safeOutput(string(out)))
	}
	return out
}

func goldenPython(t *testing.T, script string) {
	t.Helper()
	out := runCommand(t, python(t), script)
	t.Log(strings.TrimSpace(safeOutput(string(out))))
}

func goldenGo(t *testing.T, pkg, test string) {
	t.Helper()
	args := []string{"test", "-json", "-count=1", "-timeout=8m", "-run", "^" + regexp.QuoteMeta(test) + "$"}
	if raceBuild {
		args = append(args, "-race")
	}
	out := runCommand(t, "go", append(args, pkg)...)
	lines := bufio.NewScanner(bytes.NewReader(out))
	lines.Buffer(make([]byte, 4096), 4<<20)
	passed := false
	for lines.Scan() {
		var event struct{ Action, Test string }
		if err := json.Unmarshal(lines.Bytes(), &event); err != nil {
			t.Fatalf("invalid go test event: %v", err)
		}
		if event.Action == "skip" {
			t.Fatalf("golden evidence skipped: %s", event.Test)
		}
		if event.Action == "pass" && event.Test == test {
			passed = true
		}
	}
	if err := lines.Err(); err != nil {
		t.Fatal(err)
	}
	if !passed {
		t.Fatalf("%s did not execute %s", pkg, test)
	}
}
