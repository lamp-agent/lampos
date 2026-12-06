// Command phase7_client drives only the isolated two-node acceptance fixture.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/identity"
)

const (
	dot          = "phase7-fixture-dot"
	skill        = "phase7-proof"
	writeScript  = "from pathlib import Path\nimport sys\nPath('state.txt').write_bytes(sys.argv[1].encode())\nwith open('phase7-executions','ab') as f: f.write(b'1\\n')\nprint('stored')"
	readScript   = "from pathlib import Path\nimport hashlib,json\np=Path('state.txt').read_bytes()\nc=Path('phase7-executions').read_bytes()\nprint(json.dumps(dict(sha256=hashlib.sha256(p).hexdigest(),size=len(p),once=(c==b'1\\n'))))"
	workerScript = "import hashlib,sys\nprint(hashlib.sha256(sys.argv[1].encode()).hexdigest())"
)

type lease struct {
	AgentID      string    `json:"agent_id"`
	AgentVersion int       `json:"agent_version"`
	Owner        api.Scope `json:"owner"`
	Session      string    `json:"session_id"`
	Run          string    `json:"run_id"`
	Epoch        uint64    `json:"lease_epoch"`
}

type state struct {
	Node    string `json:"host_id"`
	Sandbox string `json:"sandbox_id"`
	Job     string `json:"job_id"`
}

type fixture struct {
	lease
	origin, dir, payload string
	auth                 *identity.Authority
}

func env(name string) string { return os.Getenv("LAMP_PHASE7_" + name) }

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "expected seed, read, reattach, reattach-fresh, wrong-owner, marker, worker or serve-lease")
		os.Exit(2)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, action string) error {
	f := fixture{lease: lease{AgentID: api.DefaultAgentID, AgentVersion: 1, Owner: api.Scope{TenantID: env("TENANT"), UserID: env("USER")}, Session: env("SESSION"), Run: env("RUN"), Epoch: 1}, origin: env("HANDS_URL"), dir: env("DIR"), payload: env("PAYLOAD")}
	if f.Owner.Validate() != nil || f.Session == "" || f.Run == "" {
		return errors.New("missing fixture owner/session/run")
	}
	var err error
	f.auth, err = identity.LoadAuthority(identity.Runtime)
	if err != nil {
		return err
	}
	if action == "serve-lease" {
		return f.serve(ctx)
	}
	u, err := url.Parse(f.origin)
	if err != nil || u.Scheme != "https" || !net.ParseIP(u.Hostname()).IsLoopback() || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" {
		return errors.New("Hands fixture requires an HTTPS numeric loopback origin")
	}
	if !filepath.IsAbs(f.dir) || f.payload == "" || len(f.payload) > 8192 {
		return errors.New("missing private fixture directory or invalid payload")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if action == "publish" || strings.HasPrefix(action, "phase8-") {
		evidence, err := f.phase8(ctx, action)
		if err != nil {
			return fmt.Errorf("%s: %w", action, err)
		}
		return json.NewEncoder(os.Stdout).Encode(evidence)
	}
	var scopes []string
	switch action {
	case "seed", "read", "reattach", "reattach-fresh", "marker", "wrong-owner":
		scopes = []string{"computer:personal:wake", "computer:personal:exec", "tool:computer_exec"}
	case "worker":
		scopes = []string{"computer:ephemeral:exec", "tool:run_skill_script", "skill:" + skill, wire.SkillBundlePermission(wire.WorkerLane, skill, env("BUNDLE"))}
	default:
		return errors.New("unknown acceptance action")
	}
	c, err := f.client(scopes)
	if err != nil {
		return err
	}
	evidence, err := f.exercise(ctx, c, action)
	if err != nil {
		return fmt.Errorf("%s: %w", action, err)
	}
	return json.NewEncoder(os.Stdout).Encode(evidence)
}

func (f fixture) client(scopes []string) (*wire.Client, error) {
	parent, err := identity.AgentRootGrant(f.Owner, dot, f.Session, f.AgentID, f.AgentVersion, scopes, 0)
	if err != nil {
		return nil, err
	}
	spec := identity.DelegationSpec{AgentID: api.DefaultAgentID, AgentVersion: 1, DotID: dot, SessionID: f.Session, RunID: f.Run, LeaseEpoch: 1, Scopes: scopes}
	return wire.NewSignedClient(f.origin, func(ctx context.Context, _ api.Scope, _ string, h http.Header) error {
		ticket, _, err := f.auth.MintAgentPassport(ctx, parent, spec, func(_ context.Context, o api.Scope, a identity.Actor) error {
			if (lease{a.AgentID, a.AgentVersion, o, a.SessionID, a.RunID, a.LeaseEpoch}) != f.lease || a.DotID != dot {
				return api.ErrForbidden
			}
			return nil
		})
		if err != nil {
			return err
		}
		token, err := f.auth.MintWorkload(identity.Computerd)
		if err != nil {
			return err
		}
		h.Set("Authorization", "Bearer "+token)
		h.Set(identity.PassportHeader, ticket)
		h.Set(wire.SessionHeader, base64.RawURLEncoding.EncodeToString([]byte(f.Session)))
		return nil
	}, nil)
}

func (f fixture) leaseHandler() http.Handler {
	leases := map[lease]bool{f.lease: true}
	for _, suffix := range []string{"B", "C"} {
		session, run := env("SESSION_"+suffix), env("RUN_"+suffix)
		if session != "" && run != "" {
			leases[lease{f.AgentID, f.AgentVersion, f.Owner, session, run, f.Epoch}] = true
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/lamp/runtime/v1/CheckLease", func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if _, err := f.auth.VerifyWorkload(token, identity.Computerd); !ok || err != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		dec.DisallowUnknownFields()
		var probe identity.LeaseProbe
		if dec.Decode(&probe) != nil || dec.Decode(new(json.RawMessage)) != io.EOF {
			http.Error(w, "invalid probe", http.StatusBadRequest)
			return
		}
		allowed := leases[lease{probe.AgentID, probe.AgentVersion, probe.Owner, probe.SessionID, probe.RunID, probe.Epoch}]
		if probe.ControlScope != "" {
			allowed = probe.Owner == f.Owner && probe.AgentID == f.AgentID && probe.AgentVersion == f.AgentVersion &&
				probe.RunID == "" && probe.Epoch == 0 && !probe.ReleaseOnly &&
				(probe.ControlScope == wire.PurgeWorkspaceScope && probe.SessionID == f.Session ||
					probe.ControlScope == wire.ResetComputerScope && probe.SessionID != "" && probe.SessionID == env("SESSION_C"))
		}
		if !allowed {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, "{}")
	})
	return mux
}

func (f fixture) serve(ctx context.Context) error {
	addr := env("LEASE_LISTEN")
	host, _, err := net.SplitHostPort(addr)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		return errors.New("lease fixture must bind to a numeric loopback address")
	}
	server := http.Server{Addr: addr, Handler: f.leaseHandler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer ln.Close()
	stop := context.AfterFunc(ctx, func() { _ = server.Close() })
	defer stop()
	err = server.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) && ctx.Err() != nil {
		return nil
	}
	return err
}

func sha(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }

func (f fixture) exercise(ctx context.Context, c *wire.Client, action string) (any, error) {
	owner := f.Owner
	session := f.Session
	key := sha("fixture/" + f.Run + "/append-once")
	write := wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: f.Session, SessionKind: "TASK_SUBSESSION", Action: "exec", Command: "python3", Args: []string{"-I", "-c", writeScript, f.payload}}
	q := wire.StartJobRequest{SessionID: session, OperationID: key, Desktop: &write}
	path := filepath.Join(f.dir, "phase7-client.json")
	if action == "worker" {
		workerKey := "fixture/" + f.Run + "/worker"
		switch trial := env("WORKER_TRIAL"); trial {
		case "", "1": // The first trial retains its existing receipt key.
		case "2", "3":
			workerKey += "/" + trial
		default:
			return nil, errors.New("worker trial must be 1, 2 or 3")
		}
		q = wire.StartJobRequest{SessionID: session, OperationID: sha(workerKey), Run: wire.RunRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Lane: wire.WorkerLane, Skill: skill, Path: "scripts/proof.py", BundleDigest: env("BUNDLE"), SessionID: session, SessionKind: "TASK_SUBSESSION", Args: []string{f.payload}}}
		start := time.Now()
		job, err := f.finish(ctx, c, q)
		submitToReceipt := time.Since(start)
		if err != nil {
			return nil, err
		}
		if job.Action != "script" || job.Skill != skill || job.Path != q.Run.Path || job.BundleDigest != q.Run.BundleDigest || job.SourceHash != wire.BundleScriptFingerprint(q.Run.BundleDigest, q.Run.Path) || job.Lane != wire.WorkerLane || job.Result.Stdout != sha(f.payload)+"\n" {
			return nil, errors.New("unexpected worker result or provenance")
		}
		return map[string]any{"job_id": job.ID, "lane": job.Lane, "sha256": sha(f.payload), "submit_to_receipt_ms": float64(submitToReceipt) / float64(time.Millisecond)}, nil
	}
	if action == "seed" {
		current, err := c.Desktop(ctx, owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: f.Session, SessionKind: "TASK_SUBSESSION", Action: "start"})
		if err != nil {
			return nil, err
		}
		if current.HostID == "" || current.SandboxID != wire.OwnerKey(owner) {
			return nil, errors.New("invalid initial placement")
		}
		job, err := f.finish(ctx, c, q)
		if err != nil {
			return nil, err
		}
		if job.Result.Stdout != "stored\n" || job.CommandHash != wire.DesktopJobFingerprint(write) {
			return nil, errors.New("unexpected seed command receipt")
		}
		if err = f.checkMarker(ctx, c); err != nil {
			return nil, err
		}
		s := state{current.HostID, current.SandboxID, job.ID}
		raw, err := json.Marshal(s)
		if err != nil {
			return nil, err
		}
		if err = os.WriteFile(path, raw, 0600); err != nil {
			return nil, err
		}
		return s, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var old state
	if json.Unmarshal(raw, &old) != nil || old.Node == "" || old.Job == "" || old.Sandbox != wire.OwnerKey(owner) {
		return nil, errors.New("invalid saved seed evidence")
	}
	switch action {
	case "read":
		now, err := c.Desktop(ctx, owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: f.Session, SessionKind: "TASK_SUBSESSION", Action: "start"})
		if err != nil {
			return nil, err
		}
		if now.SandboxID != old.Sandbox || now.HostID == "" || now.HostID == old.Node {
			return nil, errors.New("same sandbox was not restored to another node")
		}
		if err = f.checkMarker(ctx, c); err != nil {
			return nil, err
		}
		return state{now.HostID, now.SandboxID, old.Job}, nil
	case "marker":
		if err = f.checkMarker(ctx, c); err != nil {
			return nil, err
		}
		return map[string]any{"executions": 1, "bytes": len(f.payload), "sha256": sha(f.payload)}, nil
	case "reattach", "reattach-fresh":
		get := wire.GetJobRequest{SessionID: session, JobID: old.Job}
		job, err := c.GetJob(ctx, owner, get)
		fresh := action == "reattach-fresh"
		if fresh {
			if !errors.Is(err, api.ErrForbidden) {
				return nil, errors.New("expected the new controller to have no job receipt")
			}
		} else if err != nil {
			return nil, err
		}
		again, err := f.finish(ctx, c, q)
		if err != nil {
			return nil, err
		}
		if fresh {
			job, err = c.GetJob(ctx, owner, get)
			if err != nil {
				return nil, err
			}
		}
		if job.Status != wire.JobSucceeded || job.ID != again.ID || again.ID != old.Job || job.Result == nil || *job.Result != *again.Result || again.Result.Stdout != "stored\n" || again.CommandHash != wire.DesktopJobFingerprint(write) {
			return nil, errors.New("reattachment did not recover original completed effect")
		}
		if err = f.checkMarker(ctx, c); err != nil {
			return nil, err
		}
		return map[string]any{"job_id": again.ID, "executions": 1, "status": again.Status, "initial_controller_receipt_absent": fresh}, nil
	case "wrong-owner":
		get := wire.GetJobRequest{SessionID: session, JobID: old.Job}
		// Each request uses the legitimate fixture passport and varies its wire owner.
		for _, other := range []api.Scope{{TenantID: owner.TenantID, UserID: owner.UserID + "-other"}, {TenantID: owner.TenantID + "-other", UserID: owner.UserID}} {
			if _, err = c.GetJob(ctx, other, get); !errors.Is(err, api.ErrForbidden) {
				return nil, errors.New("receipt owner binding was not enforced")
			}
		}
		get.SessionID += "-other"
		if _, err = c.GetJob(ctx, owner, get); !errors.Is(err, api.ErrForbidden) {
			return nil, errors.New("receipt session binding was not enforced")
		}
		if _, err = c.GetJob(ctx, owner, wire.GetJobRequest{SessionID: session, JobID: old.Job}); err != nil {
			return nil, err
		}
		return map[string]bool{"wrong_user_denied": true, "wrong_tenant_denied": true, "wrong_session_denied": true, "owner_read": true}, nil
	}
	return nil, errors.New("unknown acceptance action")
}

func (f fixture) finish(ctx context.Context, c *wire.Client, q wire.StartJobRequest) (wire.JobReceipt, error) {
	job, err := c.AttachOrStartJob(ctx, f.Owner, q)
	if err != nil {
		return job, err
	}
	if job.ID == "" {
		return job, errors.New("missing job receipt")
	}
	id := job.ID
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for job.Status == wire.JobRunning {
		select {
		case <-ctx.Done():
			return job, ctx.Err()
		case <-tick.C:
		}
		job, err = c.GetJob(ctx, f.Owner, wire.GetJobRequest{SessionID: f.Session, JobID: id})
		if err != nil {
			return job, err
		}
	}
	if job.ID != id || job.Status != wire.JobSucceeded || job.Result == nil || job.Result.ExitCode != 0 || job.Result.Truncated {
		return job, fmt.Errorf("job did not complete successfully: status %q", job.Status)
	}
	return job, nil
}

func (f fixture) checkMarker(ctx context.Context, c *wire.Client) error {
	out, err := c.Desktop(ctx, f.Owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: f.Session, SessionKind: "TASK_SUBSESSION", Action: "exec", Command: "python3", Args: []string{"-I", "-c", readScript}})
	if err != nil {
		return err
	}
	if out.SandboxID != wire.OwnerKey(f.Owner) || out.Result == nil || out.Result.ExitCode != 0 || out.Result.Truncated {
		return errors.New("cannot read restored guest evidence")
	}
	var evidence struct {
		SHA256 string
		Size   int
		Once   bool
	}
	if json.Unmarshal([]byte(out.Result.Stdout), &evidence) != nil || evidence.SHA256 != sha(f.payload) || evidence.Size != len(f.payload) || !evidence.Once {
		return errors.New("restored byte hash, size or execution count differs")
	}
	return nil
}
