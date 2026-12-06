package hands

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type verifiedRunKey struct{}

var ErrCancellationUnconfirmed = errors.New("remote job cancellation unconfirmed")

type jobWatchKey struct{}
type jobWatch struct {
	check LeaseChecker
	actor identity.Actor
}

func (w jobWatch) bind(parent context.Context, owner api.Scope) (context.Context, func()) {
	if w.check == nil {
		return parent, func() {}
	}
	ctx, cancel := context.WithCancelCause(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				probe, end := context.WithTimeout(identity.CancellationProbeContext(ctx), 2*time.Second)
				err := w.check(probe, owner, w.actor)
				end()
				if errors.Is(err, api.ErrRunCanceled) {
					cancel(api.ErrRunCanceled)
					return
				}
			}
		}
	}()
	return ctx, func() { cancel(nil); <-done }
}

type dispatchKey struct{}

type jobCommitKey struct{}
type jobCommit struct{ after func() }

// AfterJobReceipt registers cleanup for the currently executing Hands job.
// The backend calls this synchronously before returning from Run. A direct
// Run has no enclosing job and its caller must perform the cleanup itself.
func AfterJobReceipt(ctx context.Context, cleanup func()) bool {
	commit, ok := ctx.Value(jobCommitKey{}).(*jobCommit)
	if ok {
		commit.after = cleanup
	}
	return ok
}

func dispatchID(ctx context.Context) string {
	if id, ok := ctx.Value(dispatchKey{}).(string); ok {
		return id
	}
	return freshID()
}

func withJobRun(ctx context.Context, runID string) context.Context {
	return context.WithValue(ctx, verifiedRunKey{}, runID)
}

func jobOwner(ctx context.Context, owner api.Scope) string {
	runID, _ := ctx.Value(verifiedRunKey{}).(string)
	return digest(wire.OwnerKey(owner), runID)
}

func validJobKey(s string) bool {
	return len(s) > 0 && len(s) <= 512 && strings.TrimSpace(s) == s && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func copyReceipt(r wire.JobReceipt) wire.JobReceipt {
	r.Data = append(json.RawMessage(nil), r.Data...)
	if r.Trace != nil {
		t := copyTrace(*r.Trace)
		r.Trace = &t
	}
	if r.Result != nil {
		v := *r.Result
		if v.Workflow != nil {
			w := *v.Workflow
			w.Trace = slices.Clone(w.Trace)
			for i := range w.Trace {
				w.Trace[i] = copyTrace(w.Trace[i])
			}
			v.Workflow = &w
		}
		r.Result = &v
	}
	return r
}

func copyTrace(t browserflow.BrowserActionTrace) browserflow.BrowserActionTrace {
	t.CorrelatedNetworkCalls = slices.Clone(t.CorrelatedNetworkCalls)
	if t.PostCondition.Landmark != nil {
		landmark := *t.PostCondition.Landmark
		t.PostCondition.Landmark = &landmark
	}
	return t
}

func (s *Service) validateJob(q *wire.StartJobRequest) (wire.JobReceipt, error) {
	if !wire.ValidSessionID(q.SessionID) || !validJobKey(q.OperationID) {
		return wire.JobReceipt{}, api.ErrInvalid
	}
	receipt := wire.JobReceipt{Status: wire.JobRunning}
	id, version := q.Run.AgentID, q.Run.AgentVersion
	if q.Desktop != nil {
		id, version = q.Desktop.AgentID, q.Desktop.AgentVersion
	}
	id, version, err := api.NormalizeAgentRef(id, version)
	if err != nil {
		return receipt, err
	}
	receipt.AgentID, receipt.AgentVersion = id, version
	var timeout int
	if q.Desktop != nil {
		desktop := *q.Desktop
		d := &desktop
		if !reflect.ValueOf(q.Run).IsZero() || !wire.IsJobDesktopAction(d.Action) || d.SessionID != "" && d.SessionID != q.SessionID {
			return receipt, api.ErrInvalid
		}
		d.SessionID = q.SessionID
		if wire.IsBrowserJob(d.Action) {
			if d.OperationID != "" && d.OperationID != q.OperationID {
				return receipt, api.ErrForbidden
			}
			d.OperationID = q.OperationID
		}
		q.Desktop = d
		if err := validateDesktopInput(*d); err != nil {
			return receipt, err
		}
		receipt.Lane, receipt.Action, timeout = wire.PersonalLane, d.Action, d.TimeoutMS
		receipt.CommandHash = wire.DesktopJobFingerprint(*d)
		receipt.Inspection = wire.InspectionCommand(*d)
	} else {
		if q.Run.SessionID != "" && q.Run.SessionID != q.SessionID {
			return receipt, api.ErrInvalid
		}
		q.Run.SessionID = q.SessionID
		if q.Run.BrowserWorkflow {
			if q.Run.OperationID != "" && q.Run.OperationID != q.OperationID {
				return receipt, api.ErrForbidden
			}
			q.Run.OperationID = q.OperationID
			receipt.BrowserWorkflow = true
		}
		if err := validateRun(&q.Run); err != nil {
			return receipt, err
		}
		receipt.Lane, receipt.Action, timeout = q.Run.Lane, "script", q.Run.TimeoutMS
		receipt.Skill, receipt.Path = q.Run.Skill, q.Run.Path
		receipt.BundleDigest = q.Run.BundleDigest
		receipt.SourceHash = wire.BundleScriptFingerprint(q.Run.BundleDigest, q.Run.Path)
	}
	if timeout < 0 || int64(timeout) > s.cfg.MaxRuntime.Milliseconds() {
		return receipt, api.ErrInvalid
	}
	return receipt, nil
}

func (s *Service) AttachOrStartJob(ctx context.Context, owner api.Scope, q wire.StartJobRequest) (wire.JobReceipt, error) {
	if _, err := s.ref(ctx, owner); err != nil {
		return wire.JobReceipt{}, err
	}
	receipt, err := s.validateJob(&q)
	if err != nil {
		return wire.JobReceipt{}, err
	}
	data, err := json.Marshal(q)
	if err != nil {
		return wire.JobReceipt{}, api.ErrInvalid
	}
	var input wire.StartJobRequest
	if err := json.Unmarshal(data, &input); err != nil {
		return wire.JobReceipt{}, api.ErrInvalid
	}
	key := jobOwner(ctx, owner)
	receipt.ID = digest("hands-job-v1", key, q.SessionID, q.OperationID)
	// The envelope binds the session ID; presentation titles may change across retries.
	if q.Desktop != nil {
		desktop := *q.Desktop
		desktop.SessionID, desktop.SessionTitle = "", ""
		q.Desktop = &desktop
	} else {
		q.Run.SessionID, q.Run.SessionTitle = "", ""
	}
	data, err = json.Marshal(q)
	if err != nil {
		return wire.JobReceipt{}, api.ErrInvalid
	}
	hash := sha256.Sum256(data)
	record := jobRecord{SubjectKey: wire.OwnerKey(owner), OwnerKey: key, SessionID: q.SessionID, RequestHash: hex.EncodeToString(hash[:]), Receipt: receipt}
	j := s.jobs
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return wire.JobReceipt{}, err
	}
	if s.ctx.Err() != nil {
		return wire.JobReceipt{}, ErrUnavailable
	}
	if err := j.permitLocked(record.SubjectKey); err != nil {
		return wire.JobReceipt{}, err
	}
	previous, ok, err := j.lookup(record.SubjectKey, receipt.ID, key, q.SessionID)
	if err != nil {
		return wire.JobReceipt{}, err
	}
	if ok {
		priorAgent, priorVersion, e := api.NormalizeAgentRef(previous.Receipt.AgentID, previous.Receipt.AgentVersion)
		if e != nil || priorAgent != receipt.AgentID || priorVersion != receipt.AgentVersion {
			return wire.JobReceipt{}, api.ErrForbidden
		}
		if previous.RequestHash != record.RequestHash {
			return wire.JobReceipt{}, api.ErrConflict
		}
		return copyReceipt(previous.Receipt), nil
	}
	if err := defcon.CheckWrite(); err != nil {
		return wire.JobReceipt{}, err
	}
	if len(j.active) >= s.cfg.Workers+s.cfg.MaxDesktops {
		return wire.JobReceipt{}, ErrCapacity
	}
	// Publish intent durably before a process can perform the external effect.
	if err := j.save(record); err != nil {
		return wire.JobReceipt{}, err
	}
	j.active[receipt.ID] = record
	s.wg.Add(1)
	watch, _ := ctx.Value(jobWatchKey{}).(jobWatch)
	// A job survives cancellation of the admission RPC. Transfer only its
	// trace parent and keep shutdown and lease cancellation on the service.
	go s.executeJob(telemetry.Carry(s.ctx, ctx), owner, input, record, watch)
	return receipt, nil
}

func (s *Service) executeJob(parent context.Context, owner api.Scope, q wire.StartJobRequest, record jobRecord, watch jobWatch) {
	defer s.wg.Done()
	var result wire.Result
	var err error
	parent, span := telemetry.Start(parent, "computerd.job.execute")
	defer func() { telemetry.End(span, err) }()
	jobCtx, stop := watch.bind(parent, owner)
	defer stop()
	ctx := context.WithValue(jobCtx, dispatchKey{}, record.Receipt.ID)
	ctx = context.WithValue(ctx, requestSessionKey{}, q.SessionID)
	commit := &jobCommit{}
	ctx = context.WithValue(ctx, jobCommitKey{}, commit)
	if q.Desktop == nil {
		q.Run.SessionID = q.SessionID
		result, err = s.Run(ctx, owner, q.Run)
	} else {
		q.Desktop.SessionID = q.SessionID
		var response wire.DesktopResult
		response, err = s.Desktop(ctx, owner, *q.Desktop)
		if err == nil && wire.IsDataDesktopJob(q.Desktop.Action) {
			if len(response.Data) == 0 || len(response.Data) > 2<<20 || !json.Valid(response.Data) {
				err = errExecutionUnknown
			} else {
				record.Receipt.Data = append(json.RawMessage(nil), response.Data...)
				record.Receipt.Trace = response.Trace
			}
		} else if err == nil && response.Result != nil {
			result = *response.Result
		} else if err == nil {
			err = errExecutionUnknown
		}
	}
	switch {
	case errors.Is(err, ErrCancellationUnconfirmed):
		record.Receipt.Status = wire.JobInterrupted
	case errors.Is(err, api.ErrRunCanceled) || errors.Is(err, errNotDispatched) && errors.Is(context.Cause(jobCtx), api.ErrRunCanceled):
		record.Receipt.Status = wire.JobCanceled
	case errors.Is(err, errExecutionUnknown):
		record.Receipt.Status = wire.JobInterrupted
	case err != nil:
		record.Receipt.Status = wire.JobFailed
	default:
		record.Receipt.Status = wire.JobSucceeded
		if !wire.IsDataDesktopJob(record.Receipt.Action) {
			record.Receipt.Result = &result
		}
		if result.ExitCode != 0 {
			record.Receipt.Status = wire.JobFailed
		}
	}
	j := s.jobs
	j.mu.Lock()
	if saveErr := j.save(record); saveErr != nil {
		err = saveErr
		// A later Start/Get retries only the receipt write. The worker's
		// durable lease eventually retires it if this store remains down.
		j.active[record.Receipt.ID] = record
		j.mu.Unlock()
		return
	}
	delete(j.active, record.Receipt.ID)
	j.mu.Unlock()
	if commit.after != nil {
		commit.after()
	}
}

func (s *Service) GetJob(ctx context.Context, owner api.Scope, q wire.GetJobRequest) (wire.JobReceipt, error) {
	if _, err := s.ref(ctx, owner); err != nil {
		return wire.JobReceipt{}, err
	}
	if !validJobKey(q.SessionID) || len(q.JobID) != 64 {
		return wire.JobReceipt{}, api.ErrInvalid
	}
	if _, err := hex.DecodeString(q.JobID); err != nil || strings.ToLower(q.JobID) != q.JobID {
		return wire.JobReceipt{}, api.ErrInvalid
	}
	j := s.jobs
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return wire.JobReceipt{}, err
	}
	if s.ctx.Err() != nil {
		return wire.JobReceipt{}, ErrUnavailable
	}
	record, ok, err := j.lookup(wire.OwnerKey(owner), q.JobID, jobOwner(ctx, owner), q.SessionID)
	if err != nil {
		return wire.JobReceipt{}, err
	}
	if !ok {
		return wire.JobReceipt{}, api.ErrForbidden
	}
	return copyReceipt(record.Receipt), nil
}
