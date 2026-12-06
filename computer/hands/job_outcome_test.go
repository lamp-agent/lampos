package hands

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

type outcomeDriver struct {
	*Mock
	err                     error
	result                  wire.Result
	failBefore, failRefresh bool
	calls                   atomic.Int32
}

func (d *outcomeDriver) State(ctx context.Context, ref Resource) (string, error) {
	if d.failBefore || (d.failRefresh && d.calls.Load() != 0) {
		return "", ErrUnavailable
	}
	return d.Mock.State(ctx, ref)
}

func (d *outcomeDriver) RunBundle(ctx context.Context, ref Resource, q wire.RunRequest, src BundleSource) (wire.Result, error) {
	if _, err := verifiedArchive(ctx, q, src); err != nil {
		return wire.Result{}, BeforeDispatch(err)
	}
	d.calls.Add(1)
	return d.result, d.err
}
func (d *outcomeDriver) Operate(context.Context, Resource, wire.DesktopRequest) (wire.DesktopResult, error) {
	d.calls.Add(1)
	return wire.DesktopResult{Result: &d.result}, d.err
}

func TestJobExecutionOutcomeSurvivesTransportFailure(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		err                     error
		exitCode                int
		failBefore, failRefresh bool
		want                    string
	}{
		{name: "confirmed output, refresh offline", failRefresh: true, want: wire.JobSucceeded},
		{name: "confirmed exit 1, refresh offline", exitCode: 1, failRefresh: true, want: wire.JobFailed},
		{name: "driver disconnected during execution", err: io.ErrUnexpectedEOF, want: wire.JobInterrupted},
		{name: "driver timed out during execution", err: context.DeadlineExceeded, want: wire.JobInterrupted},
		{name: "driver could not dispatch", err: errors.Join(errNotDispatched, ErrUnavailable), want: wire.JobFailed},
		{name: "driver denied execution", err: api.ErrForbidden, want: wire.JobFailed},
		{name: "desktop unavailable before dispatch", failBefore: true, want: wire.JobFailed},
	} {
		for _, operation := range []string{"exec", "install", "personal-script", "worker-script"} {
			if operation == "worker-script" && tc.failBefore {
				continue
			}
			t.Run(tc.name+"/"+operation, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				d := &outcomeDriver{Mock: NewMock(), err: tc.err, result: wire.Result{Stdout: "actual output", ExitCode: tc.exitCode}, failBefore: tc.failBefore, failRefresh: tc.failRefresh}
				src, run := bundleFixture(t)
				s := fixture(t, d, Config{BundleSource: src})
				q := wire.StartJobRequest{SessionID: run.SessionID, OperationID: "same"}
				switch operation {
				case "exec":
					q.Desktop = &wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "exec", Command: "pwd"}
				case "install":
					q.Desktop = &wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "install", Args: []string{"example"}}
				default:
					q.Run = run
					if operation == "personal-script" {
						q.Run.Lane = wire.PersonalLane
					}
				}
				r, err := s.AttachOrStartJob(ctx, alice, q)
				for err == nil && r.Status == wire.JobRunning {
					time.Sleep(time.Millisecond)
					r, err = s.GetJob(ctx, alice, wire.GetJobRequest{SessionID: q.SessionID, JobID: r.ID})
				}
				if err != nil || r.Status != tc.want {
					t.Fatalf("status %q, want %q: %v", r.Status, tc.want, err)
				}
				if tc.err == nil && !tc.failBefore {
					if r.Result == nil || *r.Result != d.result {
						t.Fatal("lost confirmed process outcome", r)
					}
				} else if r.Result != nil {
					t.Fatal("published unconfirmed output")
				}
				dup, err := s.AttachOrStartJob(ctx, alice, q)
				if err != nil || dup.ID != r.ID || dup.Status != r.Status {
					t.Fatal(dup, err)
				}
				calls := int32(1)
				if tc.failBefore {
					calls = 0
				}
				if got := d.calls.Load(); got != calls {
					t.Fatalf("driver called %d times, want %d", got, calls)
				}
			})
		}
	}
}

func TestDockerExitReceiptSeparatesCLIAndProcessStatus(t *testing.T) {
	const limit = 5
	for _, tc := range []struct {
		name, text, marker, want string
		cli, code                int
		clipped, bad             bool
	}{
		{"success", "hello", completionPrefix + "000\n", "hello", 0, 0, false, false},
		{"process exit 1", "diagnostic info", completionPrefix + "001\n", "diagn", 0, 1, true, false},
		{"transport exit 1", "hello", completionPrefix + "000\n", "", 1, 0, false, true},
		{"truncated transport", "hello", "", "", 0, 0, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, size := range []int{1, 3, 100} {
				d := &execDiagnostic{prefix: sink{limit: limit + completionSize}}
				b := []byte(tc.text + tc.marker)
				for len(b) > 0 {
					n := min(len(b), size)
					_, _ = d.Write(b[:n])
					b = b[n:]
				}
				got, err := d.result(&sink{limit: limit}, tc.cli)
				if (err != nil) != tc.bad || got.ExitCode != tc.code || got.Stderr != tc.want || got.Truncated != tc.clipped {
					t.Fatal(got, err)
				}
			}
		})
	}
}
