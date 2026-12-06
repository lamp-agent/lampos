//go:build linux

package guestd

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestBundleTimeoutStopsChildAndRetainsReceipt(t *testing.T) {
	state, workspace := guestJobDirs(t)
	cfg := Config{InstanceID: "timeout-1", DiskID: "timeout-disk", Token: strings.Repeat("t", 40),
		EnableExec: true, Workspace: workspace, StateDir: state, SkillDir: filepath.Join(filepath.Dir(state), "skills")}
	server, client, _, _ := rpcGuest(t, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()

	const script = `set -eu
echo started >> starts
mkfifo gate
(
    exec 3<>gate
    echo child-ready
    read -r line <&3
    echo "$line" > late-write
) &
wait
`
	const scriptPath = "scripts/wait.sh"
	digest, archive := guestBundleFixture(t, scriptPath, script)
	if err := client.EnsureSkillBundle(ctx, digest, bytes.NewReader(archive)); err != nil {
		t.Fatal(err)
	}
	request := ExecRequest{SessionID: "test", AgentID: "dot-default", AgentVersion: 1, Key: "bounded-bundle",
		TimeoutMS: 500, Skill: &BundleCommand{Name: "tiny-skill", Path: scriptPath, Digest: digest}}
	var stdout bytes.Buffer
	receipt, err := client.ExecCommand(ctx, request, func(e Event) error {
		if e.Stream == "stdout" {
			stdout.Write(e.Data)
		}
		return nil
	})
	if err != nil || stdout.String() != "child-ready\n" || receipt.Status != "FAILED" || receipt.ExitCode == nil ||
		*receipt.ExitCode == 0 {
		t.Fatalf("timeout receipt %+v, stdout %q, error %v", receipt, stdout.String(), err)
	}
	// The child opened the FIFO before acknowledging readiness. A live reader
	// would let this writer open it and let the child modify the workspace.
	session := filepath.Join(workspace, "sessions", request.SessionID)
	gate, err := os.OpenFile(filepath.Join(session, "gate"), os.O_WRONLY|syscall.O_NONBLOCK, 0)
	if err == nil {
		_, _ = gate.WriteString("released\n")
		_ = gate.Close()
		t.Fatal("child still had the gate open after the timeout receipt")
	}
	if !errors.Is(err, syscall.ENXIO) {
		t.Fatal("expected FIFO with no reader", err)
	}
	if _, err := os.Stat(filepath.Join(session, "late-write")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected post-timeout mutation: %v", err)
	}

	server.Close()
	client.Close()
	cfg.InstanceID = "timeout-2"
	cfg.Token = strings.Repeat("n", 40)
	_, reopened, _, _ := rpcGuest(t, cfg)
	replay, err := reopened.AttachOrStartJob(ctx, request)
	if err != nil || !reflect.DeepEqual(replay, receipt) {
		t.Fatalf("reattach after guest restart got %+v, want %+v, error %v", replay, receipt, err)
	}
	persisted, err := reopened.GetJob(ctx, receipt.ID)
	if err != nil || persisted.RequestHash != JobRequestHash(request) {
		t.Fatalf("restored job lost the typed CAS request fingerprint: %+v, error %v", persisted, err)
	}
	starts, err := os.ReadFile(filepath.Join(session, "starts"))
	if err != nil || string(starts) != "started\n" {
		t.Fatalf("unexpected script executions %q, error %v", starts, err)
	}
}
