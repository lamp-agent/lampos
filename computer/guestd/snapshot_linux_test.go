//go:build linux

package guestd

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

func TestCloudSnapshotWithLiveJobsAndBranch(t *testing.T) {
	state, work := guestJobDirs(t)
	_, c, _, _ := rpcGuest(t, Config{InstanceID: "snap-guest", Token: strings.Repeat("s", 40), StateDir: state, Workspace: work, EnableExec: true})
	ctx := t.Context()
	cmd := func(session, key, script string) {
		t.Helper()
		_, r, err := runSessionJob(ctx, c, ExecRequest{Key: key, SessionID: session, SessionKind: "TASK_SUBSESSION", AgentID: "dot-default", AgentVersion: 1, Argv: []string{"sh", "-c", script}, TimeoutMS: 4000})
		if err != nil || r.Status != "SUCCEEDED" {
			t.Fatalf("job %s %s %v", key, r.Status, err)
		}
	}
	cmd("source", "init", "mkdir -p .git node_modules; echo secret >.git/HEAD; echo 'node_modules/' >.gitignore; echo cache >node_modules/tool; echo first >main.go; echo old >old.txt")
	capture := func(id, operation, previous string) string {
		t.Helper()
		r, err := c.WorkspaceSnapshot(ctx, wire.SnapshotRequest{Action: "capture", OperationID: operation, SessionID: id, AgentID: "dot-default", AgentVersion: 1, PreviousDigest: previous})
		if err != nil || len(r.Digest) != 64 {
			t.Fatal(r, err)
		}
		return r.Digest
	}
	v1 := capture("source", "base", "")
	cmd("source", "edit", "echo second >main.go; echo helper >helper.go; rm old.txt")
	v2 := capture("source", "before-restore", v1)
	waitJob, err := c.AttachOrStartJob(ctx, ExecRequest{Key: "busy", SessionID: "other", SessionKind: "TASK_SUBSESSION", AgentID: "dot-default", AgentVersion: 1, Argv: []string{"sleep", "0.4"}, TimeoutMS: 4000})
	if err != nil {
		t.Fatal(err)
	}
	restore := wire.SnapshotRequest{Action: "restore", OperationID: "rollback", SessionID: "source", AgentID: "dot-default", AgentVersion: 1, TargetDigest: v1, SafetyDigest: v2}
	if _, err = c.WorkspaceSnapshot(ctx, restore); !errors.Is(err, api.ErrConflict) {
		t.Fatal("restored during another session job", err)
	}
	for waitJob.Status == "RUNNING" {
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(10 * time.Millisecond)
		waitJob, err = c.GetJob(ctx, waitJob.ID)
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err = c.WorkspaceSnapshot(ctx, restore); err != nil {
		t.Fatal(err)
	}
	cmd("source", "check", "test \"$(cat main.go)\" = first && test -w main.go && test \"$(cat old.txt)\" = old && test ! -e helper.go && test \"$(cat .git/HEAD)\" = secret && test \"$(cat node_modules/tool)\" = cache")
	clone := wire.SnapshotRequest{Action: "clone", OperationID: "fork", SessionID: "branch", SourceSessionID: "source", TargetDigest: v1, AgentID: "dot-default", AgentVersion: 1}
	if _, err = c.WorkspaceSnapshot(ctx, clone); err != nil {
		t.Fatal(err)
	}
	cmd("branch", "branch-edit", "test \"$(cat main.go)\" = first && test ! -e .git && echo independent >main.go")
	if _, err = c.WorkspaceSnapshot(ctx, clone); err != nil {
		t.Fatal("retried clone overwrote or rejected existing branch", err)
	}
	if b, err := os.ReadFile(filepath.Join(work, "sessions", "branch", "main.go")); err != nil || string(b) != "independent\n" {
		t.Fatal(err, string(b))
	}
	restore.OperationID, restore.TargetDigest, restore.SafetyDigest = "undo", v2, v1
	if _, err = c.WorkspaceSnapshot(ctx, restore); err != nil {
		t.Fatal(err)
	}
	cmd("source", "undo-check", "test \"$(cat main.go)\" = second && test -e helper.go && test ! -e old.txt")
	clone.OperationID, clone.SourceSessionID, clone.SessionID = "steal", "other", "unrelated"
	if _, err = c.WorkspaceSnapshot(ctx, clone); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("cross-session manifest accepted", err)
	}
	if err = c.PurgeSession(ctx, "source"); err != nil {
		t.Fatal(err)
	}
	clone.OperationID, clone.SourceSessionID = "after-purge", "source"
	if _, err = c.WorkspaceSnapshot(ctx, clone); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("purged source manifest accepted", err)
	}
}

func TestSnapshotQuiescesDetachedGuestUser(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("guest user fixture requires UID 1000")
	}
	// Scope this fixture to its own child; the production enumerator runs only
	// as PID 1 in a private guest PID namespace.
	p := exec.Command("sleep", "30")
	p.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Credential: &syscall.Credential{Uid: 1000, Gid: 1000}}
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Process.Kill(); _ = p.Wait() })
	list := func() ([]int, error) { return []int{p.Process.Pid}, nil }
	status := filepath.Join("/proc", strconv.Itoa(p.Process.Pid), "status")
	resume, err := suspendWorkspaceWriters(t.Context(), list)
	if err != nil {
		t.Fatal(err)
	}
	if _, stopped, err := procStatus(status); err != nil || !stopped {
		resume()
		t.Fatalf("detached task not quiescent: %v", err)
	}
	resume()
	waitRunning := func() {
		t.Helper()
		for until := time.Now().Add(time.Second); time.Now().Before(until); {
			_, stopped, err := procStatus(status)
			if err == nil && !stopped {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatal("detached task left suspended")
	}
	waitRunning()
	ctx, cancel := context.WithCancel(t.Context())
	scans := 0
	_, err = suspendWorkspaceWriters(ctx, func() ([]int, error) {
		scans++
		if scans == 2 {
			cancel()
		}
		return list()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled fence: %v", err)
	}
	waitRunning()
}
