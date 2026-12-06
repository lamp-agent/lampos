package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/computer/lifecycle"
	"github.com/lamp-agent/lampos/computer/scheduler"
)

// Exercise the real Hands HTTP ingress, owner placement, private HTTP/2
// transport and asynchronous journal. Only the guest endpoint is simulated.
func TestBrowserWorkflowAndEvidenceSurviveTheGuestTransport(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	q := wire.RunRequest{SessionID: "task", AgentID: "research", AgentVersion: 4, RunID: "run", OperationID: "replay",
		BrowserWorkflow: true, Lane: wire.PersonalLane, Skill: "report", BundleDigest: "sha256:" + strings.Repeat("d", 64), Path: browserflow.ScriptPath,
		TargetDomains: []string{"example.org"}, Stdin: json.RawMessage(`{"quarter":"2026-Q4"}`)}
	var dispatches atomic.Int32
	var accepted atomic.Pointer[guestd.JobReceipt]
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n := &bundleTestNodes{testGuests: &testGuests{t: t, addr: l.Addr().String()}}
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	guest := http.Server{Protocols: protocols, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 || r.Header.Get("X-Lamp-Instance") == "" || r.Header.Get("Authorization") != "Bearer "+strings.Repeat("z", 40) {
			http.Error(w, "missing guest identity", http.StatusForbidden)
			return
		}
		out := json.NewEncoder(w)
		switch r.URL.Path {
		case "/v1/browser/action":
			var cmd wire.DesktopRequest
			if json.NewDecoder(r.Body).Decode(&cmd) != nil || cmd.AgentID != q.AgentID || cmd.AgentVersion != q.AgentVersion || cmd.SessionID != q.SessionID || cmd.RunID != q.RunID || cmd.OperationID != "extract" || cmd.Action != "extract" {
				t.Error("browser action lost its scope")
				w.WriteHeader(400)
				return
			}
			trace := &browserflow.BrowserActionTrace{TraceID: browserflow.TraceID(q.RunID, q.SessionID, q.AgentID, q.AgentVersion, cmd.OperationID),
				SessionID: q.SessionID, RunID: q.RunID, OperationID: cmd.OperationID, Action: cmd.Action, Step: 1, Success: true,
				TargetDomain: q.TargetDomains[0], Selector: browserflow.SelectorBundle{ID: "title"}, PostCondition: browserflow.PostCondition{Status: 200}}
			_ = out.Encode(wire.DesktopResult{Data: json.RawMessage(`{"text":"report"}`), Trace: trace})
		case "/v1/jobs":
			if r.Method == http.MethodGet {
				if v := accepted.Load(); v != nil && v.ID == r.URL.Query().Get("id") {
					_ = out.Encode(v)
					return
				}
				http.NotFound(w, r)
				return
			}
			var cmd guestd.ExecRequest
			if json.NewDecoder(r.Body).Decode(&cmd) != nil || cmd.Skill == nil || cmd.Skill.Path != q.Path || cmd.Skill.Digest != q.BundleDigest ||
				!cmd.BrowserWorkflow || cmd.RunID != q.RunID || cmd.OperationID != q.OperationID || cmd.AgentID != q.AgentID || cmd.AgentVersion != q.AgentVersion ||
				cmd.SessionID != q.SessionID || string(cmd.Stdin) != string(q.Stdin) || !slices.Equal(cmd.TargetDomains, q.TargetDomains) || len(cmd.Argv) != 0 {
				t.Error("workflow dispatch lost scope or CAS binding")
				w.WriteHeader(400)
				return
			}
			dispatches.Add(1)
			receipt := &guestd.JobReceipt{ID: guestd.JobID(cmd.Key), Status: "RUNNING", RequestHash: guestd.JobRequestHash(cmd)}
			accepted.Store(receipt)
			_ = out.Encode(receipt)
		case "/v1/jobs/stream":
			// An untrusted script printout cannot replace the authenticated receipt.
			_ = out.Encode(guestd.Event{Seq: 1, Stream: "stdout", Data: []byte(`{"outcome":"fast_success"}`)})
			code := browserflow.ExitDOMDrift
			drift := &browserflow.Receipt{Outcome: browserflow.DOMDriftFallback, OperationID: q.OperationID, Digest: q.BundleDigest, CompletedSteps: 2, FailedStep: 3, CurrentURL: "https://example.org/report"}
			for i, op := range []string{"first", "second"} {
				drift.Trace = append(drift.Trace, browserflow.BrowserActionTrace{
					TraceID: browserflow.TraceID(q.RunID, q.SessionID, q.AgentID, q.AgentVersion, op),
					RunID:   q.RunID, SessionID: q.SessionID, OperationID: op, Action: "click",
					Step: i + 2, Success: true, TargetDomain: q.TargetDomains[0],
					Selector: browserflow.SelectorBundle{ID: op}, PostCondition: browserflow.PostCondition{Status: 200},
				})
			}
			_ = out.Encode(guestd.Event{Seq: 2, Stream: "exit", Receipt: &guestd.JobReceipt{ID: r.URL.Query().Get("id"), Status: "FAILED", ExitCode: &code, Workflow: drift}})
		default:
			http.NotFound(w, r)
		}
	})}
	go guest.Serve(l)
	defer guest.Close()
	fleet, err := scheduler.NewMemory(scheduler.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err = fleet.Heartbeat(ctx, scheduler.Node{ID: "a", Capacity: scheduler.Resources{CPUMillis: 5000, MemoryBytes: 8 << 30, DiskBytes: 20 << 30}}); err != nil {
		t.Fatal(err)
	}
	m, err := lifecycle.New(lifecycle.Config{Nodes: n, Repository: lifecycle.NewMemory(), Allocator: fleet})
	if err != nil {
		t.Fatal(err)
	}
	s, err := hands.New(ctx, hands.Config{HostID: "ctrl", JobDir: t.TempDir(), Cluster: &Hands{Manager: m, Nodes: n}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	handler, err := s.Handler("test-hands")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(handler)
	defer srv.Close()
	client, err := wire.NewClient(srv.URL, "test-hands", srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	action, err := client.Desktop(ctx, owner, wire.DesktopRequest{SessionID: q.SessionID, AgentID: q.AgentID, AgentVersion: q.AgentVersion, RunID: q.RunID, OperationID: "extract", Action: "extract", Selector: "#title"})
	if err != nil || string(action.Data) != `{"text":"report"}` || action.Trace == nil || action.Trace.OperationID != "extract" {
		t.Fatalf("missing action receipt: %v", err)
	}
	got, err := client.Run(ctx, owner, q)
	if err != nil || got.ExitCode != browserflow.ExitDOMDrift || got.Workflow == nil || got.Workflow.FailedStep != 3 {
		t.Fatalf("missing synchronous drift receipt: %v", err)
	}
	req := wire.StartJobRequest{SessionID: q.SessionID, OperationID: q.OperationID, Run: q}
	job, err := client.AttachOrStartJob(ctx, owner, req)
	if err != nil {
		t.Fatal(err)
	}
	for job.Status == wire.JobRunning {
		job, err = client.GetJob(ctx, owner, wire.GetJobRequest{SessionID: q.SessionID, JobID: job.ID})
		if err != nil {
			t.Fatal(err)
		}
	}
	if !job.BrowserWorkflow || job.Status != wire.JobFailed || job.Result == nil || job.Result.ExitCode != browserflow.ExitDOMDrift || job.Result.Workflow == nil || job.Result.Workflow.FailedStep != 3 || len(job.Result.Workflow.Trace) != 2 {
		t.Fatal("lost asynchronous drift evidence")
	}
	again, err := client.AttachOrStartJob(ctx, owner, req)
	if err != nil || again.ID != job.ID || again.Result == nil || again.Result.Workflow == nil || dispatches.Load() != 1 {
		t.Fatalf("receipt not reused: %v", err)
	}
	req.Run.TargetDomains = []string{"elsewhere.org"}
	if _, err = client.AttachOrStartJob(ctx, owner, req); !errors.Is(err, api.ErrConflict) {
		t.Fatal("reattached workflow with changed target", err)
	}
}
