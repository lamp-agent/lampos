package hands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type gatedJobDriver struct {
	*Mock
	started chan struct{}
	finish  chan struct{}
	mu      sync.Mutex
	calls   int
}

func newGatedDriver() *gatedJobDriver {
	return &gatedJobDriver{Mock: NewMock(), started: make(chan struct{}, 1), finish: make(chan struct{})}
}

func (d *gatedJobDriver) waitForCompletion(ctx context.Context) (wire.Result, error) {
	d.mu.Lock()
	d.calls++
	d.mu.Unlock()
	select {
	case d.started <- struct{}{}:
	default:
	}
	select {
	case <-ctx.Done():
		return wire.Result{}, ctx.Err()
	case <-d.finish:
		return wire.Result{Stdout: `{"done":true}`}, nil
	}
}

func (d *gatedJobDriver) Operate(ctx context.Context, ref Resource, q wire.DesktopRequest) (wire.DesktopResult, error) {
	if !wire.IsBrowserJob(q.Action) {
		return d.Mock.Operate(ctx, ref, q)
	}
	_, err := d.waitForCompletion(ctx)
	return wire.DesktopResult{Data: json.RawMessage(`{"clicked":true}`)}, err
}

func (d *gatedJobDriver) RunBundle(ctx context.Context, ref Resource, q wire.RunRequest, src BundleSource) (wire.Result, error) {
	if _, err := verifiedArchive(ctx, q, src); err != nil {
		return wire.Result{}, BeforeDispatch(err)
	}
	return d.waitForCompletion(ctx)
}

func jobFixture(t *testing.T) (BundleSource, wire.StartJobRequest) {
	t.Helper()
	src, run := bundleFixture(t)
	return src, wire.StartJobRequest{SessionID: run.SessionID, OperationID: "turn-step-call", Run: run}
}

func TestTerminalJobUsesPersonalLaneAndBindsRun(t *testing.T) {
	s := fixture(t, NewMock(), Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ctx = withJobRun(ctx, "leased-run")
	run := wire.StartJobRequest{SessionID: "s", OperationID: "c", Desktop: &wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "exec", Command: "pwd"}}
	r, err := s.AttachOrStartJob(ctx, alice, run)
	if err != nil || r.Action != "exec" || r.Lane != wire.PersonalLane {
		t.Fatal(r, err)
	}
	get := wire.GetJobRequest{SessionID: "s", JobID: r.ID}
	if _, err := s.GetJob(withJobRun(ctx, "other-run"), alice, get); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("different run: %v", err)
	}
	for r.Status == wire.JobRunning {
		r, err = s.GetJob(ctx, alice, get)
		if err != nil {
			t.Fatal(err)
		}
		if r.Status == wire.JobRunning {
			time.Sleep(time.Millisecond)
		}
	}
	if r.Status != wire.JobSucceeded || r.Result == nil {
		t.Fatal(r)
	}
	_, valid := bundleFixture(t)
	for _, q := range []wire.StartJobRequest{
		{SessionID: "s", OperationID: "k", Run: valid, Desktop: run.Desktop},
		{SessionID: "s", OperationID: "k", Desktop: &wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "takeover"}},
		{SessionID: "s", OperationID: "k", Run: wire.RunRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Path: "scripts/missing.py"}},
	} {
		if _, err := s.AttachOrStartJob(ctx, alice, q); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("unexpected job admitted: %v", err)
		}
	}
}

func TestRPCJobReattachesAcrossClientsAndRestart(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	p, err := telemetry.Init(t.Context(), "hands-test", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())
	if runtime.GOOS != "windows" && runtime.GOOS != "linux" {
		t.Skip("requires a durable journal")
	}
	src, q := jobFixture(t)
	cfg := Config{JobDir: t.TempDir(), BundleSource: src}
	driver := newGatedDriver()
	s := fixture(t, driver, cfg)
	handler, err := s.Handler("job-test")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(handler)
	defer srv.Close()
	instrumented := srv.Client()
	instrumented.Transport = telemetry.Transport(instrumented.Transport)
	first, err := wire.NewClient(srv.URL, "job-test", instrumented)
	if err != nil {
		t.Fatal(err)
	}
	second, err := wire.NewClient(srv.URL, "job-test", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	rootCtx, root := telemetry.Start(ctx, "runtime")
	submit, endSubmit := context.WithCancel(rootCtx)
	r, err := first.AttachOrStartJob(submit, alice, q)
	endSubmit()
	root.End()
	if err != nil || r.Status != wire.JobRunning || r.ID == "" {
		t.Fatalf("start %+v: %v", r, err)
	}
	select {
	case <-driver.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	get := wire.GetJobRequest{SessionID: q.SessionID, JobID: r.ID}
	errs := make(chan error, 8)
	for range 8 {
		go func() {
			dup, err := second.AttachOrStartJob(ctx, alice, q)
			if err == nil && dup.ID != r.ID {
				err = fmt.Errorf("different job %s", dup.ID)
			}
			errs <- err
		}()
	}
	for range 8 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	change := q
	change.Run.Args = []string{"different"}
	if _, err := second.AttachOrStartJob(ctx, alice, change); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("changed request: %v", err)
	}
	if _, err := second.GetJob(ctx, bob, get); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("different owner: %v", err)
	}
	if _, err := second.GetJob(ctx, alice, wire.GetJobRequest{SessionID: "other", JobID: r.ID}); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("different session: %v", err)
	}
	close(driver.finish)
	for {
		r, err = second.GetJob(ctx, alice, get)
		if err != nil {
			t.Fatal(err)
		}
		if r.Status != wire.JobRunning {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if r.Status != wire.JobSucceeded || r.Result == nil || r.Result.Stdout != `{"done":true}` {
		t.Fatal(r)
	}
	s.Close()
	executions := 0
	for _, span := range p.Recorder.Ended() {
		if span.Name() == "computerd.job.execute" {
			executions++
			if span.SpanContext().TraceID() != root.SpanContext().TraceID() || !span.Parent().IsValid() {
				t.Fatal("detached job dropped its original submission trace")
			}
		}
	}
	if executions != 1 {
		t.Fatalf("recorded %d job executions after reattach", executions)
	}
	restarted := fixture(t, driver, cfg)
	for _, f := range []func() (wire.JobReceipt, error){
		func() (wire.JobReceipt, error) { return restarted.GetJob(ctx, alice, get) },
		func() (wire.JobReceipt, error) { return restarted.AttachOrStartJob(ctx, alice, q) },
	} {
		dup, err := f()
		if err != nil || dup.ID != r.ID || dup.Status != wire.JobSucceeded || dup.Result == nil || *dup.Result != *r.Result {
			t.Fatal(dup, err)
		}
	}
	driver.mu.Lock()
	defer driver.mu.Unlock()
	if driver.calls != 1 {
		t.Fatalf("executed %d times", driver.calls)
	}
}

func TestHandsJobSurvivesComputerCrash(t *testing.T) {
	src, q := jobFixture(t)
	testCrashJob(t, q, src)
}

func TestBrowserClickIsNotReplayedAfterComputerCrash(t *testing.T) {
	testCrashJob(t, wire.StartJobRequest{SessionID: "s", OperationID: "submit", Desktop: &wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "click", Selector: "#submit"}}, nil)
}

func testCrashJob(t *testing.T, q wire.StartJobRequest, src BundleSource) {
	t.Helper()
	if runtime.GOOS != "windows" && runtime.GOOS != "linux" {
		t.Skip("requires a durable journal")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if dir := os.Getenv("LAMP_HANDS_JOB_CRASH_TEST_DIR"); dir != "" {
		driver := newGatedDriver()
		s := fixture(t, driver, Config{JobDir: dir, BundleSource: src})
		r, err := s.AttachOrStartJob(ctx, alice, q)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-driver.started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		fmt.Println(r.ID)
		<-ctx.Done()
		t.Fatal("test parent did not terminate controller")
	}
	dir := t.TempDir()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), "LAMP_HANDS_JOB_CRASH_TEST_DIR="+dir)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	var id string
	if _, err := fmt.Fscanln(out, &id); err != nil {
		t.Fatal(err)
	}
	if _, err := New(ctx, Config{HostID: "fixture", JobDir: dir}, NewMock()); err == nil {
		t.Fatal("second controller admitted to a live journal")
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	driver := newGatedDriver()
	s := fixture(t, driver, Config{JobDir: dir, BundleSource: src})
	r, err := s.GetJob(ctx, alice, wire.GetJobRequest{SessionID: q.SessionID, JobID: id})
	if err != nil || r.Status != wire.JobInterrupted {
		t.Fatal(r, err)
	}
	dup, err := s.AttachOrStartJob(ctx, alice, q)
	if err != nil || dup.ID != id || dup.Status != wire.JobInterrupted {
		t.Fatal(dup, err)
	}
	driver.mu.Lock()
	defer driver.mu.Unlock()
	if driver.calls != 0 {
		t.Fatal("interrupted command executed again")
	}
}

func TestJobJournalRejectsIncompleteSkillReceipt(t *testing.T) {
	if runtime.GOOS != "windows" && runtime.GOOS != "linux" {
		t.Skip("requires a durable journal")
	}
	src, q := jobFixture(t)
	s := fixture(t, NewMock(), Config{JobDir: t.TempDir(), BundleSource: src})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	receipt, err := s.AttachOrStartJob(ctx, alice, q)
	if err != nil {
		t.Fatal(err)
	}
	get := wire.GetJobRequest{SessionID: q.SessionID, JobID: receipt.ID}
	for receipt.Status == wire.JobRunning {
		receipt, err = s.GetJob(ctx, alice, get)
		if err != nil {
			t.Fatal(err)
		}
		if receipt.Status == wire.JobRunning {
			time.Sleep(time.Millisecond)
		}
	}
	record, ok, err := s.jobs.load(wire.OwnerKey(alice), receipt.ID)
	if !ok || err != nil {
		t.Fatal(ok, err)
	}
	for _, tt := range []struct {
		name   string
		change func(*wire.JobReceipt)
		want   error
	}{
		{"missing agent", func(r *wire.JobReceipt) { r.AgentID = "" }, api.ErrForbidden},
		{"missing skill", func(r *wire.JobReceipt) { r.Skill = "" }, api.ErrConflict},
		{"missing lane", func(r *wire.JobReceipt) { r.Lane = "" }, api.ErrConflict},
		{"missing bundle digest", func(r *wire.JobReceipt) { r.BundleDigest = "" }, api.ErrConflict},
		{"wrong script fingerprint", func(r *wire.JobReceipt) { r.SourceHash = "" }, api.ErrConflict},
	} {
		t.Run(tt.name, func(t *testing.T) {
			damaged := record
			tt.change(&damaged.Receipt)
			if err := s.jobs.save(damaged); err != nil {
				t.Fatal(err)
			}
			if _, err := s.GetJob(ctx, alice, get); !errors.Is(err, tt.want) {
				t.Fatal("get", err)
			}
			if _, err := s.AttachOrStartJob(ctx, alice, q); !errors.Is(err, tt.want) {
				t.Fatal("attach", err)
			}
		})
	}
}
