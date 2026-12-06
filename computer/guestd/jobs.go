package guestd

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type ExecRequest struct {
	RunID           string         `json:"run_id,omitempty"`
	OperationID     string         `json:"operation_id,omitempty"`
	BrowserWorkflow bool           `json:"browser_workflow,omitempty"`
	TargetDomains   []string       `json:"target_domains,omitempty"`
	AgentID         string         `json:"agent_id,omitempty"`
	AgentVersion    int            `json:"agent_version,omitempty"`
	SessionID       string         `json:"session_id,omitempty"`
	SessionKind     string         `json:"session_kind,omitempty"`
	SessionTitle    string         `json:"session_title,omitempty"`
	Key             string         `json:"idempotency_key"`
	Argv            []string       `json:"argv"`
	Stdin           []byte         `json:"stdin,omitempty"`
	TimeoutMS       int            `json:"timeout_ms,omitempty"`
	Skill           *BundleCommand `json:"skill,omitempty"`
}

type JobReceipt struct {
	Workflow    *browserflow.Receipt `json:"workflow,omitempty"`
	ID          string               `json:"id"`
	Status      string               `json:"status"`
	ExitCode    *int                 `json:"exit_code,omitempty"`
	Truncated   bool                 `json:"truncated,omitempty"`
	RequestHash string               `json:"request_hash,omitempty"`
}

// Seq is one-based. Pass the last consumed sequence to Stream to reconnect.
type Event struct {
	Seq     int64       `json:"seq"`
	Stream  string      `json:"stream"`
	Data    []byte      `json:"data,omitempty"`
	Receipt *JobReceipt `json:"receipt,omitempty"`
}

const (
	maxJobInput   = 2 << 20
	maxJobOutput  = 256 << 10
	maxJobEvents  = 2048
	maxJobRecords = 4096
	maxActiveJobs = 8
)

var ErrJobCapacity = errors.New("guest job capacity reached")

type jobStore struct {
	mu                    sync.Mutex
	dir, workspace        string
	sessions              *sessionWorkspace
	bundles               *bundleStore
	replay                func(context.Context, *exec.Cmd, ExecRequest, *replayPlan) (*browserflow.Receipt, error)
	allowLoopbackWorkflow bool
	lock                  *os.File
	records               int
	active                map[string]*guestJob
	ctx                   context.Context
	cancel                context.CancelFunc
	wg                    sync.WaitGroup
	begin                 func() func()
}

type guestJob struct {
	workflow *replayPlan
	mu       sync.Mutex
	cancel   context.CancelCauseFunc
	done     chan struct{}
	hash     string
	receipt  JobReceipt
	events   []Event
	total    int
	changed  chan struct{}
	log      *os.File
	writeErr error
}

func newJobs(ctx context.Context, stateDir, workspace string, begin func() func()) (*jobStore, error) {
	if stateDir == "" || workspace == "" {
		return nil, api.ErrInvalid
	}
	workspace, err := filepath.EvalSymlinks(workspace)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(stateDir, 0700); err != nil {
		return nil, err
	}
	stateDir, err = filepath.EvalSymlinks(stateDir)
	if err != nil {
		return nil, err
	}
	rel, err := filepath.Rel(workspace, stateDir)
	if err != nil || !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && rel != ".." {
		return nil, fmt.Errorf("%w: guest job state must be outside workspace", api.ErrInvalid)
	}
	dir := filepath.Join(stateDir, "jobs")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	if err := checkJobDirectory(dir); err != nil {
		return nil, err
	}
	lock, err := lockJobStore(filepath.Join(dir, ".lock"))
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		lock.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	s := &jobStore{dir: dir, workspace: workspace, lock: lock, active: make(map[string]*guestJob), ctx: ctx, cancel: cancel, begin: begin}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".jsonl") {
			s.records++
		}
	}
	return s, nil
}

func (s *jobStore) Close() {
	s.mu.Lock()
	s.cancel()
	s.mu.Unlock()
	s.wg.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lock != nil {
		s.lock.Close()
		s.lock = nil
	}
}

func validateExec(q ExecRequest) error {
	if q.BrowserWorkflow {
		if q.Skill == nil || q.Skill.Path != browserflow.ScriptPath || len(q.Skill.Args) != 0 || len(q.Skill.Env) != 0 ||
			!validSessionID(q.RunID) || !validID.MatchString(q.OperationID) || len(q.TargetDomains) != 1 || !browserflow.ValidDomain(q.TargetDomains[0]) {
			return api.ErrInvalid
		}
	} else if q.RunID != "" || q.OperationID != "" || len(q.TargetDomains) != 0 || q.Skill != nil && q.Skill.Path == browserflow.ScriptPath {
		return api.ErrInvalid
	}
	if !api.ValidAgentID(q.AgentID) || q.AgentVersion < 1 {
		return api.ErrInvalid
	}
	if !validSessionMetadata(q.SessionID, q.SessionKind, q.SessionTitle) {
		return api.ErrInvalid
	}
	if q.Key == "" || len(q.Key) > 256 || !utf8.ValidString(q.Key) || len(q.Argv) > 132 || len(q.Stdin) > maxJobInput || q.TimeoutMS < 0 || q.TimeoutMS > 600000 {
		return api.ErrInvalid
	}
	args := q.Argv
	if q.Skill != nil {
		if len(q.Argv) != 0 || !q.Skill.valid() {
			return api.ErrInvalid
		}
		args = q.Skill.Args
	} else if len(args) == 0 || strings.TrimSpace(args[0]) == "" {
		return api.ErrInvalid
	}
	total := 0
	for _, arg := range args {
		total += len(arg)
		if !utf8.ValidString(arg) || strings.IndexByte(arg, 0) >= 0 || len(arg) > 128<<10 || total > (1<<20)+8192 {
			return api.ErrInvalid
		}
	}
	return nil
}

func jobDigest(b []byte) string { return fmt.Sprintf("%x", sha256.Sum256(b)) }

// JobID returns the stable receipt identifier within one scoped guest.
func JobID(key string) string { return jobDigest([]byte(key)) }

// JobRequestHash is the stable command and input fingerprint written before
// dispatch. Session labels are display metadata and can change on replay.
func JobRequestHash(q ExecRequest) string {
	if q.TimeoutMS == 0 {
		q.TimeoutMS = 60000
	}
	if len(q.Argv) == 0 {
		q.Argv = nil
	}
	q.SessionKind, q.SessionTitle = "", ""
	b, _ := json.Marshal(q) // ExecRequest contains only JSON primitives.
	return jobDigest(b)
}

// MatchesJobRequest requires the same agent version, session, command and input.
func MatchesJobRequest(q ExecRequest, hash string) bool {
	return api.ValidAgentID(q.AgentID) && q.AgentVersion > 0 && hash == JobRequestHash(q)
}

func (s *jobStore) Start(ctx context.Context, q ExecRequest) (JobReceipt, error) {
	if err := validateExec(q); err != nil {
		return JobReceipt{}, err
	}
	if q.TimeoutMS == 0 {
		q.TimeoutMS = 60000
	}
	// Copy the request before launching its asynchronous worker. The private
	// journal stores its fingerprint, not the command line or input.
	q.Argv = append([]string(nil), q.Argv...)
	q.TargetDomains = slices.Clone(q.TargetDomains)
	if q.Skill != nil {
		skill := *q.Skill
		skill.Args = slices.Clone(skill.Args)
		skill.Env = maps.Clone(skill.Env)
		q.Skill = &skill
	}
	q.Stdin = append([]byte(nil), q.Stdin...)
	hash, id := JobRequestHash(q), JobID(q.Key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return JobReceipt{}, err
	}
	if err := s.ctx.Err(); err != nil {
		return JobReceipt{}, err
	}
	j, err := s.lookupLocked(id)
	if err == nil {
		j.mu.Lock()
		defer j.mu.Unlock()
		if j.hash != hash && !MatchesJobRequest(q, j.hash) {
			return JobReceipt{}, api.ErrConflict
		}
		return j.receipt, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return JobReceipt{}, err
	}
	if len(s.active) >= maxActiveJobs || s.records >= maxJobRecords {
		return JobReceipt{}, ErrJobCapacity
	}
	var plan *replayPlan
	if q.Skill != nil {
		// Existing receipts can always be reattached even after a cold restore.
		// The new intent fingerprints the digest, never a carrier-specific path.
		q.Argv, err = s.bundles.argv(*q.Skill)
		if err != nil {
			return JobReceipt{}, err
		}
		if q.BrowserWorkflow {
			if s.replay == nil {
				return JobReceipt{}, api.ErrForbidden
			}
			plan, err = s.bundles.replayPlan(q, s.allowLoopbackWorkflow)
			if err != nil {
				return JobReceipt{}, err
			}
			q.Argv = []string{"python3", "-I", "-S", "-B", q.Argv[1]}
		}
	}
	if s.sessions == nil {
		return JobReceipt{}, api.ErrInvalid
	}
	cwd, release, err := s.sessions.acquireForAgent(q.SessionID, q.SessionKind, q.SessionTitle, q.AgentID, q.AgentVersion)
	if err != nil {
		return JobReceipt{}, err
	}
	f, err := os.OpenFile(filepath.Join(s.dir, id+".jsonl"), os.O_WRONLY|os.O_CREATE|os.O_EXCL|os.O_APPEND, 0600)
	if err != nil {
		release()
		return JobReceipt{}, err
	}
	s.records++
	// A complete, durable intent precedes every dispatch. If persisting the
	// intent fails, leave the key occupied instead of guessing on retry.
	if _, err = io.WriteString(f, hash+"\n"); err == nil {
		err = f.Sync()
	}
	if err == nil {
		err = syncJobDir(s.dir)
	}
	if err != nil {
		f.Close()
		release()
		return JobReceipt{}, err
	}
	r := JobReceipt{ID: id, Status: "RUNNING"}
	jobCtx, cancel := context.WithCancelCause(telemetry.Carry(s.ctx, ctx))
	j = &guestJob{workflow: plan, hash: hash, receipt: r, changed: make(chan struct{}), log: f, cancel: cancel, done: make(chan struct{})}
	s.active[id] = j
	done := func() {}
	if s.begin != nil {
		done = s.begin()
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer done()
		defer close(j.done)
		defer cancel(nil)
		s.execute(jobCtx, j, q, cwd, release)
	}()
	return r, nil
}

func validJobDigest(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil && strings.ToLower(s) == s
}

func (s *jobStore) lookupLocked(id string) (*guestJob, error) {
	if !validJobDigest(id) {
		return nil, api.ErrInvalid
	}
	if j := s.active[id]; j != nil {
		return j, nil
	}
	// State is single-writer and not mounted into the user's workspace.
	// A non-terminal tail without an active owner belongs to a prior guestd.
	f, err := os.Open(filepath.Join(s.dir, id+".jsonl"))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	// A terminal replay receipt may include many bounded, scrubbed traces.
	rd := bufio.NewReaderSize(io.LimitReader(f, 2<<20), 64<<10)
	header, err := rd.ReadSlice('\n')
	if err != nil || !validJobDigest(string(bytes.TrimSuffix(header, []byte{'\n'}))) {
		return nil, errors.New("invalid guest job journal header")
	}
	j := &guestJob{hash: string(header[:len(header)-1]), receipt: JobReceipt{ID: id, Status: "UNKNOWN"}}
	for {
		line, err := rd.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			break // a torn final append cannot establish successful completion
		}
		if err != nil {
			return nil, fmt.Errorf("read guest job journal: %w", err)
		}
		var e Event
		if json.Unmarshal(line, &e) != nil || j.receipt.Status != "UNKNOWN" || e.Seq != int64(len(j.events))+1 || len(j.events) > maxJobEvents {
			return nil, errors.New("invalid guest job journal event")
		}
		switch e.Stream {
		case "stdout", "stderr":
			j.total += len(e.Data)
			if j.total > maxJobOutput || e.Receipt != nil || len(e.Data) == 0 {
				return nil, errors.New("invalid guest job journal output")
			}
		case "exit":
			if e.Receipt == nil || e.Receipt.ID != id || !validTerminal(*e.Receipt) {
				return nil, errors.New("invalid guest job terminal receipt")
			}
			j.receipt = *e.Receipt
		default:
			return nil, errors.New("unexpected guest job stream")
		}
		j.events = append(j.events, e)
	}
	if len(j.events) == 0 || j.events[len(j.events)-1].Stream != "exit" {
		j.events = append(j.events, Event{Seq: int64(len(j.events) + 1), Stream: "exit", Receipt: &j.receipt})
	}
	return j, nil
}

func validTerminal(r JobReceipt) bool {
	if w := r.Workflow; w != nil {
		if w.Validate() != nil || w.OperationID == "" || len(w.Trace) != w.CompletedSteps || r.ExitCode == nil ||
			w.Outcome == browserflow.FastSuccess && *r.ExitCode != 0 ||
			w.Outcome == browserflow.DOMDriftFallback && *r.ExitCode != browserflow.ExitDOMDrift {
			return false
		}
	}
	switch r.Status {
	case "SUCCEEDED":
		return r.ExitCode != nil && *r.ExitCode == 0
	case "FAILED":
		return r.ExitCode != nil && *r.ExitCode != 0
	case "UNKNOWN", "CANCELED":
		return r.ExitCode == nil
	}
	return false
}

func (s *jobStore) job(id string) (*guestJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil {
		return nil, s.ctx.Err()
	}
	return s.lookupLocked(id)
}

func (s *jobStore) Get(id string) (JobReceipt, error) {
	j, err := s.job(id)
	if err != nil {
		return JobReceipt{}, err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	receipt := j.receipt
	receipt.RequestHash = j.hash
	return receipt, nil
}

func (s *jobStore) Stream(ctx context.Context, id string, after int64, emit func(Event) error) error {
	return s.streamReady(ctx, id, after, nil, emit)
}

// streamReady lets the transport flush a validated subscription before a
// silent command produces its first frame. A future cursor remains an error.
func (s *jobStore) streamReady(ctx context.Context, id string, after int64, ready func() error, emit func(Event) error) error {
	if after < 0 || emit == nil {
		return api.ErrInvalid
	}
	j, err := s.job(id)
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		j.mu.Lock()
		if after > int64(len(j.events)) {
			j.mu.Unlock()
			return api.ErrInvalid
		}
		if ready != nil {
			j.mu.Unlock()
			if err := ready(); err != nil {
				return err
			}
			ready = nil
			continue
		}
		if after < int64(len(j.events)) {
			e := j.events[after]
			j.mu.Unlock()
			if err := emit(e); err != nil {
				return err
			}
			after = e.Seq
			continue
		}
		final, next := j.receipt.Status != "RUNNING", j.changed
		j.mu.Unlock()
		if final {
			return nil
		}
		select {
		case <-next:
		case <-ctx.Done():
			return ctx.Err()
		case <-s.ctx.Done():
			return s.ctx.Err()
		}
	}
}

// notifyLocked wakes all subscribers; each uses its own cursor.
func (j *guestJob) notifyLocked() {
	close(j.changed)
	j.changed = make(chan struct{})
}

func (j *guestJob) appendLocked(e Event) {
	if j.writeErr == nil {
		j.writeErr = json.NewEncoder(j.log).Encode(e)
	}
	j.events = append(j.events, e)
	j.notifyLocked()
}

type outputWriter struct {
	job    *guestJob
	stream string
}

func (out outputWriter) Write(p []byte) (int, error) {
	j := out.job
	j.mu.Lock()
	defer j.mu.Unlock()
	n := len(p)
	for len(p) != 0 {
		size := min(len(p), 16<<10, maxJobOutput-j.total)
		if size == 0 || len(j.events) >= maxJobEvents {
			j.receipt.Truncated = true
			break
		}
		data := append([]byte(nil), p[:size]...)
		j.appendLocked(Event{Seq: int64(len(j.events) + 1), Stream: out.stream, Data: data})
		j.total += size
		p = p[size:]
	}
	return n, nil // continue draining pipes even after reaching the capture limit
}

func (s *jobStore) execute(parent context.Context, j *guestJob, q ExecRequest, cwd string, release func()) {
	parent, span := telemetry.Start(parent, "guestd.job.execute")
	ctx, cancel := context.WithTimeout(parent, time.Duration(q.TimeoutMS)*time.Millisecond)
	defer cancel()
	cmd, err := prepareJobProcess(ctx, cwd, q.Argv)
	defer func() { telemetry.End(span, errors.Join(err, j.writeErr)) }()
	exitCode := 126
	var workflow *browserflow.Receipt
	if err == nil && j.workflow != nil {
		workflow, err = s.replay(ctx, cmd, q, j.workflow)
		if workflow != nil {
			writeReplaySummary(outputWriter{j, "stdout"}, workflow)
		}
	} else if err == nil {
		cmd.Stdin = bytes.NewReader(q.Stdin)
		if q.Skill != nil {
			for name, value := range q.Skill.Env {
				cmd.Env = append(cmd.Env, name+"="+value)
			}
		}
		cmd.Env = append(cmd.Env,
			"LAMP_AGENT_ID="+q.AgentID,
			"LAMP_AGENT_VERSION="+strconv.Itoa(q.AgentVersion),
			"LAMP_AGENT_DIR="+filepath.Join(s.workspace, "agents", q.AgentID),
			"LAMP_WORKSPACE_ROOT="+s.workspace,
			"LAMP_SHARED_DIR="+filepath.Join(s.workspace, "shared"),
			"LAMP_ENV_DIR="+filepath.Join(s.workspace, "env"),
			"LAMP_SESSION_ID="+q.SessionID, "LAMP_SESSION_DIR="+cwd,
			"PYTHONPATH="+filepath.Join(s.workspace, "env", "python"))
		cmd.Stdout = outputWriter{j, "stdout"}
		cmd.Stderr = outputWriter{j, "stderr"}
		err = runJobProcess(cmd)
	}
	if err == nil {
		exitCode = 0
	} else {
		var exited *exec.ExitError
		if errors.As(err, &exited) {
			exitCode = exited.ExitCode()
		}
	}
	release()
	s.mu.Lock()
	defer s.mu.Unlock()
	j.mu.Lock()
	defer j.mu.Unlock()
	r := j.receipt
	r.Workflow = workflow
	r.ExitCode = &exitCode
	r.Status = "FAILED"
	if exitCode == 0 {
		r.Status = "SUCCEEDED"
	}
	if err != nil && errors.Is(context.Cause(parent), api.ErrRunCanceled) {
		r.Status, r.ExitCode = "CANCELED", nil
	}
	if s.ctx.Err() != nil || j.writeErr != nil {
		r.Status, r.ExitCode = "UNKNOWN", nil
	}
	if r.ExitCode == nil {
		r.Workflow = nil
	}
	e := Event{Seq: int64(len(j.events) + 1), Stream: "exit", Receipt: &r}
	if j.writeErr == nil {
		j.writeErr = json.NewEncoder(j.log).Encode(e)
	}
	if j.writeErr == nil {
		j.writeErr = j.log.Sync()
	}
	if err := j.log.Close(); err != nil && j.writeErr == nil {
		j.writeErr = err
	}
	if j.writeErr != nil {
		r.Status, r.ExitCode, r.Workflow = "UNKNOWN", nil, nil
	}
	j.receipt = r
	j.events = append(j.events, e)
	j.notifyLocked()
	delete(s.active, r.ID)
}
