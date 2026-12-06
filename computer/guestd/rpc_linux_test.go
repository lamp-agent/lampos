//go:build linux

package guestd

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestRecoverStaleUnixListenerWithoutDisplacingActivePeer(t *testing.T) {
	p := filepath.Join(t.TempDir(), "guest.sock")
	addr := "unix:" + p
	first, err := Listen(addr, false)
	if err != nil {
		t.Fatal(err)
	}
	first.(*net.UnixListener).SetUnlinkOnClose(false)
	if second, err := Listen(addr, false); err == nil {
		second.Close()
		t.Fatal("displaced live listener")
	}
	if err = first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := Listen(addr, false)
	if err != nil {
		t.Fatal("cannot bind stale guest socket", err)
	}
	defer second.Close()
}

func TestRPCReconnectRestoresJobAndOutput(t *testing.T) {
	state, work := guestJobDirs(t)
	cfg := Config{InstanceID: "generation-1", DiskID: "rpc-disk", Token: strings.Repeat("q", 40), StateDir: state, Workspace: work, EnableExec: true}
	s, c, _, h2 := rpcGuest(t, cfg)
	ctx := t.Context()
	q := ExecRequest{SessionID: "test", AgentID: "dot-default", AgentVersion: 1, Key: "persisted", Argv: []string{"/bin/sh", "-c", "printf 1 >> effect; printf ready; while [ ! -e go ]; do sleep .02; done; cat; printf done >&2"}, Stdin: []byte("input\n"), TimeoutMS: 6000}
	job, err := c.AttachOrStartJob(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	waiting := make(chan struct{})
	done := make(chan error, 1)
	var stdout, stderr bytes.Buffer
	go func() {
		notified := false
		done <- c.StreamJob(ctx, job.ID, 0, func(e Event) error {
			switch e.Stream {
			case "stdout":
				stdout.Write(e.Data)
				if !notified && strings.Contains(stdout.String(), "ready") {
					notified = true
					close(waiting)
				}
			case "stderr":
				stderr.Write(e.Data)
			}
			return nil
		})
	}()
	select {
	case <-waiting:
	case err = <-done:
		t.Fatal("stream closed before release", err)
	case <-time.After(4 * time.Second):
		t.Fatal("no live output")
	}
	if err = c.Quiesce(ctx); !errors.Is(err, api.ErrConflict) {
		t.Fatal("froze active command", err)
	}
	if err = c.WriteFile(ctx, "sessions/test/go", strings.NewReader("")); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil || stdout.String() != "readyinput\n" || stderr.String() != "done" {
		t.Fatal(stdout.String(), stderr.String(), err)
	}
	if h2.Load() < 3 {
		t.Fatal("RPC did not multiplex HTTP/2")
	}
	s.Close()
	c.Close()
	cfg.InstanceID = "generation-2"
	cfg.Token = strings.Repeat("m", 40)
	_, next, _, _ := rpcGuest(t, cfg)
	relinked, err := next.AttachOrStartJob(ctx, q)
	if err != nil || relinked.Status != "SUCCEEDED" || relinked.ID != job.ID || relinked.ExitCode == nil || *relinked.ExitCode != 0 {
		t.Fatal(relinked, err)
	}
	result, err := next.ReadFile(ctx, "sessions/test/effect")
	if err != nil {
		t.Fatal(err)
	}
	defer result.Close()
	b, err := io.ReadAll(result)
	if err != nil || string(b) != "1" {
		t.Fatal("duplicate execution", err)
	}
	if err = os.Link(filepath.Join(state, "instance"), filepath.Join(work, "link")); err != nil {
		t.Fatal(err)
	}
	if _, err = next.ReadFile(ctx, "link"); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("private inode accessible: %v", err)
	}
}
