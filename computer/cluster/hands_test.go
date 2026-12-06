package cluster

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/computer/lifecycle"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/snapshot"
)

// The real HTTP/2 client sees a lost output stream, then a terminal receipt.
// This fixture records the forwarded request without executing host commands.
type testGuests struct {
	t                        *testing.T
	addr                     string
	mu                       sync.Mutex
	requests                 []guestd.ExecRequest
	workerOwner              api.Scope
	workerKey                string
	retired                  int
	claims                   int
	holdFirst, allowFirst    chan struct{}
	queueStarted, allowQueue chan struct{}
	receiptKnown             bool
	lostAck                  bool
}

func (n *testGuests) Boot(context.Context, drivers.Spec, *snapshot.Ref) error { return nil }
func (n *testGuests) Resume(context.Context, drivers.Spec) error              { return nil }
func (n *testGuests) Pause(context.Context, drivers.Spec) error               { return nil }
func (n *testGuests) Destroy(context.Context, drivers.Spec) error             { return nil }
func (n *testGuests) Activity(context.Context, drivers.Spec) (drivers.Activity, error) {
	return drivers.Activity{}, nil
}
func (n *testGuests) Backup(ctx context.Context, spec drivers.Spec) (snapshot.Ref, error) {
	archive, err := snapshot.New(snapshot.NewMemory(), "test-bucket", snapshot.Limits{})
	if err != nil {
		return snapshot.Ref{}, err
	}
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	if err = w.WriteHeader(&tar.Header{Name: "note", Typeflag: tar.TypeReg, Mode: 0600}); err != nil {
		return snapshot.Ref{}, err
	}
	if err = w.Close(); err != nil {
		return snapshot.Ref{}, err
	}
	return archive.Save(ctx, spec.Owner, spec.SandboxID, &b)
}
func (n *testGuests) client(id string) (*guestd.Client, error) {
	return guestd.NewClient(id, strings.Repeat("z", 40), func(ctx context.Context) (net.Conn, error) { return (&net.Dialer{}).DialContext(ctx, "tcp", n.addr) })
}
func (n *testGuests) Guest(_ context.Context, s drivers.Spec) (*guestd.Client, error) {
	return n.client(s.InstanceID())
}
func (n *testGuests) WorkerGuest(_ context.Context, w scheduler.Worker) (*guestd.Client, error) {
	return n.client(w.ID)
}
func (n *testGuests) Acquire(_ context.Context, owner api.Scope, key string) (scheduler.Worker, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.workerOwner, n.workerKey = owner, key
	n.claims++
	return scheduler.Worker{ID: "single-use", NodeID: "a", OperationID: key, Replayed: n.claims > 1}, nil
}
func (n *testGuests) RenewalInterval() time.Duration                         { return time.Second }
func (n *testGuests) Renew(context.Context, api.Scope, string, string) error { return nil }

func (n *testGuests) Finish(context.Context, api.Scope, string) error {
	return errors.New("synchronous disposal called with a retirement queue available")
}

func (n *testGuests) QueueRetirement(ctx context.Context, owner api.Scope, key string) error {
	if n.queueStarted != nil {
		close(n.queueStarted)
		select {
		case <-n.allowQueue:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if owner != n.workerOwner || key != n.workerKey {
		return api.ErrForbidden
	}
	n.retired++
	return nil
}

func TestCompletedWorkerReceiptIsVisibleBeforeRetirement(t *testing.T) {
	n := &bundleTestNodes{testGuests: &testGuests{t: t, queueStarted: make(chan struct{}), allowQueue: make(chan struct{})}}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n.addr = listener.Addr().String()
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	server := &http.Server{Protocols: protocols, Handler: http.HandlerFunc(n.serve)}
	go server.Serve(listener)
	defer server.Close()
	s, err := hands.New(t.Context(), hands.Config{HostID: "ctrl", JobDir: t.TempDir(), Cluster: &Hands{Pool: n, Nodes: n}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	defer close(n.allowQueue)
	owner := api.Scope{TenantID: "test", UserID: "worker-user"}
	request := wire.StartJobRequest{OperationID: "worker", SessionID: "session", Run: wire.RunRequest{AgentID: "dot-default", AgentVersion: 1, Lane: wire.WorkerLane, Skill: "test", Path: "scripts/test.py", BundleDigest: "sha256:" + strings.Repeat("a", 64)}}
	job, err := s.AttachOrStartJob(t.Context(), owner, request)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	select {
	case <-n.queueStarted:
	case <-ctx.Done():
		t.Fatal("worker retirement never started")
	}
	observed := make(chan error, 1)
	go func() {
		got, err := s.GetJob(ctx, owner, wire.GetJobRequest{SessionID: request.SessionID, JobID: job.ID})
		if err == nil && (got.Status != wire.JobSucceeded || got.Result == nil || got.Result.Stdout != "first") {
			err = errors.New("completed worker result was not persisted")
		}
		observed <- err
	}()
	select {
	case err := <-observed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("slow retirement blocked the job receipt")
	}
}
func (n *testGuests) serve(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor != 2 || r.Header.Get("X-Lamp-Instance") == "" || r.Header.Get("Authorization") != "Bearer "+strings.Repeat("z", 40) {
		n.t.Error("missing bound guest transport")
		w.WriteHeader(403)
		return
	}
	switch r.URL.Path {
	case "/v1/jobs":
		if r.Method == http.MethodGet {
			n.mu.Lock()
			known, key := n.receiptKnown, n.workerKey
			var hash string
			if len(n.requests) > 0 {
				hash = guestd.JobRequestHash(n.requests[len(n.requests)-1])
			}
			n.mu.Unlock()
			if !known || r.URL.Query().Get("id") != guestd.JobID(key) {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(guestd.JobReceipt{ID: guestd.JobID(key), Status: "RUNNING", RequestHash: hash})
			return
		}
		var q guestd.ExecRequest
		if json.NewDecoder(r.Body).Decode(&q) != nil {
			w.WriteHeader(400)
			return
		}
		n.mu.Lock()
		n.requests = append(n.requests, q)
		n.mu.Unlock()
		if n.holdFirst != nil {
			close(n.holdFirst)
			select {
			case <-n.allowFirst:
			case <-r.Context().Done():
				return
			}
		}
		n.mu.Lock()
		n.receiptKnown = true
		n.mu.Unlock()
		if n.lostAck {
			w.WriteHeader(503)
			return
		}
		_ = json.NewEncoder(w).Encode(guestd.JobReceipt{ID: guestd.JobID(q.Key), Status: "RUNNING"})
	case "/v1/jobs/stream":
		enc := json.NewEncoder(w)
		switch r.URL.Query().Get("after") {
		case "0":
			_ = enc.Encode(guestd.Event{Seq: 1, Stream: "stdout", Data: []byte("first")})
		case "1":
			_ = enc.Encode(guestd.Event{Seq: 2, Stream: "stderr", Data: []byte("finally")})
			rc := 0
			_ = enc.Encode(guestd.Event{Seq: 3, Stream: "exit", Receipt: &guestd.JobReceipt{ID: r.URL.Query().Get("id"), Status: "SUCCEEDED", ExitCode: &rc}})
		default:
			n.t.Error("incorrect stream cursor")
		}
	case "/v1/desktop/control":
		_, _ = io.WriteString(w, "RFB")
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
	default:
		n.t.Error("unexpected guest path", r.URL.Path)
		w.WriteHeader(404)
	}
}

func TestWorkerReattachDoesNotRetireOriginalOrRepeatDispatch(t *testing.T) {
	n := &bundleTestNodes{testGuests: &testGuests{t: t, holdFirst: make(chan struct{}), allowFirst: make(chan struct{}), lostAck: true}}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n.addr = l.Addr().String()
	p := new(http.Protocols)
	p.SetUnencryptedHTTP2(true)
	h := &http.Server{Protocols: p, Handler: http.HandlerFunc(n.serve)}
	go h.Serve(l)
	defer h.Close()
	backend := &Hands{Pool: n, Nodes: n}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	o := api.Scope{TenantID: "test", UserID: "a"}
	q := wire.RunRequest{SessionID: "job-test", AgentID: "dot-default", AgentVersion: 1, Skill: "test", Lane: wire.WorkerLane, Path: "scripts/t.py", BundleDigest: "sha256:" + strings.Repeat("a", 64)}
	finished := make(chan error, 1)
	go func() {
		out, err := backend.Run(ctx, o, "persistent-key", q)
		if err == nil && out.Stdout != "first" {
			err = errors.New("missing result after acknowledgment loss")
		}
		finished <- err
	}()
	select {
	case <-n.holdFirst:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err = backend.Run(ctx, o, "persistent-key", q); err == nil {
		t.Fatal("invented a receipt before the guest accepted the job")
	}
	n.mu.Lock()
	posts, retired := len(n.requests), n.retired
	n.mu.Unlock()
	if posts != 1 || retired != 0 {
		t.Fatal("observer altered original dispatch", posts, retired)
	}
	close(n.allowFirst)
	if err = <-finished; err != nil {
		t.Fatal(err)
	}
	q.BundleDigest = "sha256:" + strings.Repeat("b", 64)
	if _, err = backend.Run(ctx, o, "persistent-key", q); err == nil {
		t.Fatal("worker returned another invocation's output after its input changed")
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.requests) != 1 || n.retired != 1 {
		t.Fatal("worker was dispatched or retired twice")
	}
}

func TestHandsRoutesScopedJobsAndLeasesToScheduledGuests(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	n := &bundleTestNodes{testGuests: &testGuests{t: t}}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n.addr = l.Addr().String()
	p := new(http.Protocols)
	p.SetUnencryptedHTTP2(true)
	guest := &http.Server{Protocols: p, Handler: http.HandlerFunc(n.serve)}
	go guest.Serve(l)
	defer guest.Close()
	fleet, err := scheduler.NewMemory(scheduler.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err = fleet.Heartbeat(ctx, scheduler.Node{ID: "a", Capacity: scheduler.Resources{CPUMillis: 5000, MemoryBytes: 8 << 30, DiskBytes: 20 << 30}}); err != nil {
		t.Fatal(err)
	}
	manager, err := lifecycle.New(lifecycle.Config{Nodes: n, Repository: lifecycle.NewMemory(), Allocator: fleet})
	if err != nil {
		t.Fatal(err)
	}
	service, err := hands.New(ctx, hands.Config{HostID: "ctrl", Cluster: &Hands{Manager: manager, Pool: n, Nodes: n}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	owner := api.Scope{TenantID: "test", UserID: "a"}
	other := api.Scope{TenantID: "test", UserID: "b"}
	status := func(want string) {
		t.Helper()
		v, e := service.Desktop(ctx, owner, wire.DesktopRequest{AgentID: "dot-default", AgentVersion: 1, Action: "status"})
		if e != nil || v.State != want {
			t.Fatal(v, e)
		}
	}
	status(hands.Stopped)
	q := wire.StartJobRequest{OperationID: "same-key", SessionID: "s", Desktop: &wire.DesktopRequest{AgentID: "dot-default", AgentVersion: 1, Action: "exec", Command: "echo", Args: []string{"first"}}}
	first, err := service.AttachOrStartJob(ctx, owner, q)
	if err != nil {
		t.Fatal(err)
	}
	repeat, err := service.AttachOrStartJob(ctx, owner, q)
	if err != nil || repeat.ID != first.ID {
		t.Fatal(repeat, err)
	}
	get := wire.GetJobRequest{SessionID: "s", JobID: first.ID}
	for {
		out, e := service.GetJob(ctx, owner, get)
		if e != nil {
			t.Fatal(e)
		}
		if out.Status != "RUNNING" {
			if out.Result == nil || out.Result.Stdout != "first" || out.Result.Stderr != "finally" || out.Status != "SUCCEEDED" {
				t.Fatal(out)
			}
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(time.Millisecond)
	}
	if _, err = service.GetJob(ctx, other, get); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	q.Run = wire.RunRequest{SessionID: "job-test", AgentID: "dot-default", AgentVersion: 1, Lane: wire.WorkerLane, Skill: "fixture", Path: "scripts/task.py", BundleDigest: "sha256:" + strings.Repeat("b", 64)}
	worker, err := service.Run(ctx, other, q.Run)
	if err != nil || worker.Stdout != "first" {
		t.Fatal(worker, err)
	}
	n.mu.Lock()
	requests := append([]guestd.ExecRequest(nil), n.requests...)
	retired, usedOwner, usedKey := n.retired, n.workerOwner, n.workerKey
	n.mu.Unlock()
	if len(requests) != 2 || requests[0].Key != first.ID || requests[0].Argv[0] != "echo" || requests[1].Key != usedKey || usedOwner != other || retired != 1 {
		t.Fatal(requests, retired)
	}
	cmd := requests[1]
	if cmd.Skill == nil || cmd.Skill.Digest != q.Run.BundleDigest || cmd.Skill.Name != "fixture" || cmd.Skill.Path != q.Run.Path || len(cmd.Argv) != 0 || len(cmd.Stdin) != 0 {
		t.Fatal("guest did not receive the declared bundle entrypoint")
	}
	status(hands.Running)
	view, err := service.Desktop(ctx, owner, wire.DesktopRequest{SessionID: "s", AgentID: "dot-default", AgentVersion: 1, Action: "takeover"})
	if err != nil || view.LeaseID == "" {
		t.Fatal(view, err)
	}
	if _, err = service.OpenStream(ctx, other, "s", view.LeaseID); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	s, err := service.OpenStream(ctx, owner, "s", view.LeaseID)
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 3)
	if _, err = io.ReadFull(s, b); err != nil || string(b) != "RFB" {
		t.Fatal(string(b), err)
	}
	if _, err = service.OpenStream(ctx, owner, "s", view.LeaseID); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("lease attached twice", err)
	}
	s.Close()
	for {
		_, err = service.Desktop(ctx, owner, wire.DesktopRequest{AgentID: "dot-default", AgentVersion: 1, Action: "pause"})
		if err == nil {
			break
		}
		if !errors.Is(err, api.ErrConflict) || ctx.Err() != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	status(hands.Paused)
	if _, err = service.Desktop(ctx, owner, wire.DesktopRequest{AgentID: "dot-default", AgentVersion: 1, Action: "stop"}); err != nil {
		t.Fatal(err)
	}
	status(hands.Stopped)
}
