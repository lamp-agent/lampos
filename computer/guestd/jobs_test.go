//go:build linux

package guestd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func guestJobDirs(t *testing.T) (string, string) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("executing guest commands requires the dedicated Linux guest daemon UID")
	}
	// Keep the root-owned journal private while allowing UID 1000 to traverse
	// the parent and work only inside its own temporary workspace.
	base, err := os.MkdirTemp("", "lamp-guest-jobs-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	if err := os.Chmod(base, 0711); err != nil {
		t.Fatal(err)
	}
	work := filepath.Join(base, "workspace")
	if err := os.Mkdir(work, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(work, 1000, 1000); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(base, "state"), work
}

func openTestJobs(t *testing.T, state, work string) *jobStore {
	t.Helper()
	s, err := newJobs(context.Background(), state, work, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.sessions, err = newSessionWorkspace(work, state, true)
	if err != nil {
		s.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { s.sessions.close() })
	t.Cleanup(s.Close)
	return s
}

func TestGuestJobsConcurrentAttachStreamAndReopen(t *testing.T) {
	state, work := guestJobDirs(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	s := openTestJobs(t, state, work)
	if other, err := newJobs(ctx, state, work, nil); err == nil {
		other.Close()
		t.Fatal("second writer acquired the job store")
	}
	t.Setenv("LAMP_GUEST_TEST_PRIVATE", "synthetic-private")
	q := ExecRequest{SessionID: "test", AgentID: "dot-default", AgentVersion: 1, Key: "operation", Argv: []string{"/bin/sh", "-c",
		`printf x >> effect; printf ready; while [ ! -f release ]; do sleep .02; done; cat; printf '%s|%s' "$(id -u)" "${LAMP_GUEST_TEST_PRIVATE:-unset}" >&2; exit 7`}, Stdin: []byte("input")}
	var wg sync.WaitGroup
	results := make(chan JobReceipt, 16)
	for range cap(results) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := s.Start(ctx, q)
			if err != nil {
				t.Errorf("start: %v", err)
				return
			}
			results <- r
		}()
	}
	wg.Wait()
	close(results)
	id := ""
	for r := range results {
		if id != "" && r.ID != id || r.Status != "RUNNING" {
			t.Fatal(r)
		}
		id = r.ID
	}
	changed := q
	changed.Stdin = []byte("different")
	if _, err := s.Start(ctx, changed); !errors.Is(err, api.ErrConflict) {
		t.Fatal("key reused with different input", err)
	}
	var out, diagnostic bytes.Buffer
	var receipt *JobReceipt
	err := s.Stream(ctx, id, 0, func(e Event) error {
		switch e.Stream {
		case "stdout":
			out.Write(e.Data)
			if strings.HasSuffix(out.String(), "ready") {
				r, err := s.Get(id)
				if err != nil || r.Status != "RUNNING" {
					t.Errorf("stdout was not delivered live: %+v, %v", r, err)
				}
				return os.WriteFile(filepath.Join(work, "sessions", "test", "release"), nil, 0644)
			}
		case "stderr":
			diagnostic.Write(e.Data)
		case "exit":
			receipt = e.Receipt
		}
		return nil
	})
	if err != nil || out.String() != "readyinput" || diagnostic.String() != "1000|unset" || receipt == nil || receipt.Status != "FAILED" || receipt.ExitCode == nil || *receipt.ExitCode != 7 {
		t.Fatalf("stdout %q, stderr %q, final %+v, error %v", out.String(), diagnostic.String(), receipt, err)
	}
	s.Close()
	next := openTestJobs(t, state, work)
	r, err := next.Start(ctx, q)
	if err != nil || r.ID != id || r.ExitCode == nil || *r.ExitCode != 7 {
		t.Fatal(r, err)
	}
	var replay []Event
	if err := next.Stream(ctx, id, 1, func(e Event) error { replay = append(replay, e); return nil }); err != nil || len(replay) == 0 || replay[0].Seq != 2 || replay[len(replay)-1].Stream != "exit" {
		t.Fatal(replay, err)
	}
	if raw, err := os.ReadFile(filepath.Join(work, "sessions", "test", "effect")); err != nil || string(raw) != "x" {
		t.Fatalf("expected one effect: %q, %v", raw, err)
	}
	persisted, err := os.ReadFile(filepath.Join(state, "jobs", id+".jsonl"))
	if err != nil || bytes.Contains(persisted, []byte("LAMP_GUEST_TEST_PRIVATE")) || bytes.Contains(persisted, []byte("synthetic-private")) {
		t.Fatal("journal included command or private daemon environment", err)
	}
}

func crashRequest() ExecRequest {
	return ExecRequest{SessionID: "test", AgentID: "dot-default", AgentVersion: 1, Key: "interrupted", Argv: []string{"sh", "-c", "printf x >> effect; printf started; exec sleep 20"}}
}

func TestCancelTargetsOneGuestProcessGroupAndFencesLateStarts(t *testing.T) {
	state, work := guestJobDirs(t)
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	s := openTestJobs(t, state, work)
	task := func(key, script string) ExecRequest {
		return ExecRequest{SessionID: "concurrent", AgentID: api.DefaultAgentID, AgentVersion: 1,
			Key: key, Argv: []string{"/bin/sh", "-c", script}}
	}
	victim := task("victim", "(while [ ! -f release ]; do sleep .01; done; touch leaked) & touch victim-ready; wait")
	peer := task("peer", "touch peer-ready; while [ ! -f release ]; do sleep .01; done; touch completed")
	file := func(name string) string { return filepath.Join(work, "sessions", "concurrent", name) }
	for _, q := range []ExecRequest{victim, peer} {
		if _, err := s.Start(ctx, q); err != nil {
			t.Fatal(err)
		}
		for {
			if _, err := os.Stat(file(q.Key + "-ready")); err == nil {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(5 * time.Millisecond):
			}
		}
	}
	kill := CancelJobRequest{ID: JobID(victim.Key), RequestHash: JobRequestHash(victim)}
	if _, err := s.Cancel(ctx, CancelJobRequest{ID: kill.ID, RequestHash: JobRequestHash(peer)}); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("unrelated fingerprint canceled command: %v", err)
	}
	ack, err := s.Cancel(ctx, kill)
	if err != nil || ack.Status != "CANCELED" || ack.ExitCode != nil || ack.RequestHash != kill.RequestHash {
		t.Fatal(ack, err)
	}
	if err := os.WriteFile(file("release"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	if err := s.Stream(ctx, JobID(peer.Key), 0, func(Event) error { return nil }); err != nil {
		t.Fatal(err)
	}
	ack, err = s.Get(JobID(peer.Key))
	if err != nil || ack.Status != "SUCCEEDED" {
		t.Fatal(ack, err)
	}
	if _, err := os.Stat(file("completed")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(file("leaked")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("descendant survived: %v", err)
	}
	late := task("late", "touch replayed")
	ack, err = s.Cancel(ctx, CancelJobRequest{ID: JobID(late.Key), RequestHash: JobRequestHash(late)})
	if err != nil || ack.Status != "CANCELED" {
		t.Fatal(ack, err)
	}
	s.Close()
	reopened := openTestJobs(t, state, work)
	for _, q := range []ExecRequest{victim, late} {
		got, err := reopened.Start(ctx, q)
		if err != nil || got.Status != "CANCELED" {
			t.Fatalf("replay %s: %+v, %v", q.Key, got, err)
		}
	}
	if _, err := os.Stat(file("replayed")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("late start fired: %v", err)
	}
}

func TestGuestJobAbruptRestart(t *testing.T) {
	if os.Getenv("LAMP_TEST_GUEST_HELPER") == "receipt-crash" {
		s := openTestJobs(t, os.Getenv("LAMP_TEST_GUEST_STATE"), os.Getenv("LAMP_TEST_GUEST_WORK"))
		r, err := s.Start(context.Background(), crashRequest())
		if err != nil {
			t.Fatal(err)
		}
		if err = s.Stream(t.Context(), r.ID, 0, func(e Event) error {
			if e.Stream == "stdout" {
				return os.WriteFile(filepath.Join(s.dir, "started"), nil, 0600)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return
	}
	state, work := guestJobDirs(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestGuestJobAbruptRestart$")
	child.Env = append(os.Environ(), "LAMP_TEST_GUEST_HELPER=receipt-crash", "LAMP_TEST_GUEST_STATE="+state, "LAMP_TEST_GUEST_WORK="+work)
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if child.ProcessState == nil {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	}()
	for {
		if _, err := os.Stat(filepath.Join(state, "jobs", "started")); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("child did not dispatch")
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := child.Wait(); err == nil {
		t.Fatal("expected abrupt exit")
	}
	next := openTestJobs(t, state, work)
	r, err := next.Start(ctx, crashRequest())
	if err != nil || r.Status != "UNKNOWN" || r.ExitCode != nil {
		t.Fatal(r, err)
	}
	var output bytes.Buffer
	if err := next.Stream(ctx, r.ID, 0, func(e Event) error { output.Write(e.Data); return nil }); err != nil || output.String() != "started" {
		t.Fatalf("recovered stream %q, %v", output.String(), err)
	}
	if raw, err := os.ReadFile(filepath.Join(work, "sessions", "test", "effect")); err != nil || string(raw) != "x" {
		t.Fatal(string(raw), err)
	}
}

func TestGuestJobOutputAndTimeLimits(t *testing.T) {
	state, work := guestJobDirs(t)
	s := openTestJobs(t, state, work)
	for _, tc := range []struct {
		q         ExecRequest
		status    string
		truncated bool
	}{
		{ExecRequest{SessionID: "test", AgentID: "dot-default", AgentVersion: 1, Key: "bounded", Argv: []string{"head", "-c", "700000", "/dev/zero"}}, "SUCCEEDED", true},
		{ExecRequest{SessionID: "test", AgentID: "dot-default", AgentVersion: 1, Key: "deadline", Argv: []string{"sh", "-c", "sleep 20 & wait"}, TimeoutMS: 100}, "FAILED", false},
	} {
		r, err := s.Start(t.Context(), tc.q)
		if err != nil {
			t.Fatal(err)
		}
		size := 0
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		err = s.Stream(ctx, r.ID, 0, func(e Event) error {
			size += len(e.Data)
			if e.Receipt != nil && (e.Receipt.Status != tc.status || e.Receipt.Truncated != tc.truncated) {
				t.Errorf("bad receipt %+v", e.Receipt)
			}
			return nil
		})
		cancel()
		if err != nil || size > maxJobOutput || tc.truncated && size != maxJobOutput {
			t.Fatal(size, err)
		}
	}
}

func TestGuestSilentJobAnnouncesSubscriptionBeforeOutput(t *testing.T) {
	state, work := guestJobDirs(t)
	_, c, _, _ := rpcGuest(t, Config{InstanceID: "quiet", Token: strings.Repeat("q", 40), Workspace: work, StateDir: state, EnableExec: true})
	c.http.Transport.(*http.Transport).ResponseHeaderTimeout = 500 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	r, err := c.AttachOrStartJob(ctx, ExecRequest{SessionID: "test", AgentID: "dot-default", AgentVersion: 1, Key: "quiet", Argv: []string{"/bin/sh", "-c", "while [ ! -e finish ]; do sleep .02; done; printf done"}})
	if err != nil {
		t.Fatal(err)
	}
	// The command produces no output until the HTTP subscription has opened.
	res, err := c.do(ctx, http.MethodGet, "/v1/jobs/stream?id="+r.ID, nil)
	if err != nil {
		t.Fatal("timed out waiting for silent job headers", err)
	}
	defer res.Body.Close()
	if err = c.WriteFile(ctx, "sessions/test/finish", strings.NewReader("")); err != nil {
		t.Fatal(err)
	}
	d := json.NewDecoder(res.Body)
	var first, exit Event
	if err = d.Decode(&first); err != nil || string(first.Data) != "done" {
		t.Fatal(first, err)
	}
	if err = d.Decode(&exit); err != nil || exit.Receipt == nil || exit.Receipt.Status != "SUCCEEDED" {
		t.Fatal(exit, err)
	}
	if _, err = c.do(ctx, http.MethodGet, "/v1/jobs/stream?id="+r.ID+"&after=999", nil); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("future cursor accepted", err)
	}
}
