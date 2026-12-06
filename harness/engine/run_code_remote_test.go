package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

const navigationTool = "computer_browser_navigate"

// Keep durable waiting states and real claim fences, while making their
// wake-ups immediately eligible. These tests control every scheduler tick.
type codeJobTestQueue struct {
	crashCodeStore
	waitDelay time.Duration
	actions   []browserflow.BrowserActionTrace
	gaps      []int
}

func (q *codeJobTestQueue) CommitRunStep(ctx context.Context, r store.Run, step store.RunStep) (store.Run, error) {
	if step.Status == store.RunWaitingTimer || step.Status == store.RunWaitingRemoteJob {
		q.waitDelay = time.Until(step.WakeAt)
		step.WakeAt = time.Unix(1, 0)
	}
	next, err := q.RunStore.CommitRunStep(ctx, r, step)
	if err == nil {
		q.actions = append(q.actions, step.BrowserActions...)
		if step.BrowserTraceIncomplete {
			q.gaps = append(q.gaps, step.BrowserAgentVersion)
		}
	}
	return next, err
}

// The fake remote service owns its operation ledger independently of the
// runtime. A second start can attach only to the same operation and input.
type codeNavigationJobs struct {
	session   harness.Session
	accepted  map[string]providers.ToolCall
	starts    []string
	polls     []string
	syncCalls int
	loseLease func() error
	loseStart bool
	pollError error
	outages   int
	running   bool
	withTrace bool
}

func (*codeNavigationJobs) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	return []providers.ToolDefinition{{Name: navigationTool, Parameters: json.RawMessage(`{"type":"object","required":["url"],"properties":{"url":{"type":"string"}},"additionalProperties":false}`)}}, nil
}

func (j *codeNavigationJobs) Invoke(context.Context, api.Scope, providers.ToolCall) (json.RawMessage, error) {
	j.syncCalls++
	return nil, errors.New("synchronous computer invocation")
}

func (j *codeNavigationJobs) valid(ctx context.Context, owner api.Scope, session, key string, c providers.ToolCall) bool {
	return j.session.ID == session && j.session.Owner == owner && len(key) == 64 && key == c.ID &&
		key == api.ToolIdempotencyKeyFromContext(ctx) && c.Name == navigationTool
}

func (j *codeNavigationJobs) StartToolJob(ctx context.Context, o api.Scope, s, key string, c providers.ToolCall) (hands.JobReceipt, error) {
	j.starts = append(j.starts, key)
	if !j.valid(ctx, o, s, key, c) {
		return hands.JobReceipt{}, api.ErrForbidden
	}
	if prior, ok := j.accepted[key]; ok {
		if prior != c {
			return hands.JobReceipt{}, api.ErrConflict
		}
	} else {
		j.accepted[key] = c
		if j.loseStart {
			j.loseStart = false
			return hands.JobReceipt{}, api.TransportError{Cause: io.EOF}
		}
	}
	return hands.JobReceipt{ID: "job-" + key, Status: hands.JobRunning}, nil
}

func (j *codeNavigationJobs) PollToolJob(ctx context.Context, o api.Scope, s, id string, c providers.ToolCall) (hands.JobReceipt, error) {
	j.polls = append(j.polls, id)
	if !j.valid(ctx, o, s, c.ID, c) || id != "job-"+c.ID || c != j.accepted[c.ID] {
		return hands.JobReceipt{}, api.ErrForbidden
	}
	if j.pollError != nil {
		return hands.JobReceipt{}, j.pollError
	}
	if j.outages > 0 {
		j.outages--
		return hands.JobReceipt{}, api.ErrUnavailable
	}
	if j.running {
		j.running = false
		return hands.JobReceipt{ID: id, Status: hands.JobRunning}, nil
	}
	data := json.RawMessage(c.Arguments)
	if j.loseLease != nil {
		expire := j.loseLease
		j.loseLease = nil
		if err := expire(); err != nil {
			return hands.JobReceipt{}, err
		}
		// This reply reaches the retired worker. The active worker must
		// obtain its own receipt before the result is visible to the VM.
		data = json.RawMessage(`{"url":"stale worker response"}`)
	}
	job := hands.JobReceipt{ID: id, Status: hands.JobSucceeded, Action: "navigate", Data: data}
	if j.withTrace {
		s, err := harness.ToolSession(ctx, o)
		if err != nil {
			return hands.JobReceipt{}, err
		}
		runID := harness.ToolRunID(ctx)
		var args struct{ URL string }
		if err := json.Unmarshal([]byte(c.Arguments), &args); err != nil {
			return hands.JobReceipt{}, err
		}
		job.Trace = &browserflow.BrowserActionTrace{
			TraceID: browserflow.TraceID(runID, s.ID, s.AgentID, s.AgentVersion, c.ID), RunID: runID, SessionID: s.ID, OperationID: c.ID,
			Step: len(j.accepted), Action: "navigate", URL: args.URL, TargetDomain: strings.TrimPrefix(args.URL, "https://"),
			Success: true, PostCondition: browserflow.PostCondition{Status: 200},
		}
	}
	return job, nil
}

func TestDurableScriptReattachesRemoteJobsAcrossReplicas(t *testing.T) {
	t.Run("complete-trace", func(t *testing.T) { testDurableScriptReattach(t, true) })
	t.Run("missing-first-trace", func(t *testing.T) { testDurableScriptReattach(t, false) })
}

func testDurableScriptReattach(t *testing.T, firstTrace bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db := store.NewMemory()
	queue := &codeJobTestQueue{crashCodeStore: crashCodeStore{RunStore: db}}
	jobs := &codeNavigationJobs{accepted: make(map[string]providers.ToolCall), loseStart: true, withTrace: firstTrace}
	const script = `return ["https://one.invalid","https://two.invalid"].map(url => tools.computer_browser_navigate({url}).url)`
	calls := []providers.ToolCall{codeCall("navigate-twice", script)}
	a, session := newCodeTestHarness(t, db, queue, jobs, jobs, calls)
	b, _ := newCodeTestHarness(t, db, queue, jobs, jobs, calls)
	jobs.session = session
	created, err := a.SubmitRun(ctx, session.Owner, session.ID, "two-navigations", TurnInput{Text: "Navigate to https://one.invalid and https://two.invalid"})
	if err != nil {
		t.Fatal(err)
	}
	first := codeKey(created.ID, 1, "navigate-twice", 1)
	second := codeKey(created.ID, 1, "navigate-twice", 2)
	stepUntilWait := func(h *DynamicHarness, claim store.Run) store.Run {
		t.Helper()
		next, err := untilCodeStops(t, h, claim)
		if err != nil {
			t.Fatal(err)
		}
		return next
	}
	r := claimStepTest(t, db, "runtime-1")
	r = reclaimCodeJob(t, ctx, db, stepUntilWait(a, r), store.RunWaitingTimer, "", 1)
	waitGen, usable, err := db.MutationGeneration(ctx, session.Owner, session.ID)
	if err != nil || usable {
		t.Fatalf("lost start response released the job's mutation fence: %d %v %v", waitGen, usable, err)
	}
	r = reclaimCodeJob(t, ctx, db, stepUntilWait(b, r), store.RunWaitingRemoteJob, "job-"+first, 1)
	jobs.outages, jobs.running = 2, true
	for i, failures := range []uint8{1, 2, 0} {
		wait := stepUntilWait(a, r)
		var cp runCheckpoint
		if err := json.Unmarshal(wait.Checkpoint, &cp); err != nil || cp.RemoteFailures != failures {
			t.Fatalf("poll %d persisted failures=%d, want %d, err=%v", i+1, cp.RemoteFailures, failures, err)
		}
		want := time.Second
		if failures == 2 {
			want = 2 * time.Second
		}
		if queue.waitDelay.Round(time.Second) != want {
			t.Fatalf("poll %d scheduled in %v, want %v", i+1, queue.waitDelay, want)
		}
		r = reclaimCodeJob(t, ctx, db, wait, store.RunWaitingRemoteJob, "job-"+first, 1)
	}
	jobs.loseLease = func() error { return db.ReleaseRunLease(ctx, r) }
	if _, err := a.ExecuteRunStep(ctx, r); !errors.Is(err, store.ErrStaleLeaseFence) {
		t.Fatalf("retired worker accepted its poll response: %v", err)
	}
	r = claimStepTest(t, db, "runtime-after-fence")
	r = reclaimCodeJob(t, ctx, db, stepUntilWait(b, r), store.RunWaitingRemoteJob, "job-"+second, 2)
	jobs.withTrace = true
	r = stepUntilWait(a, r)
	gen, usable, err := db.MutationGeneration(ctx, session.Owner, session.ID)
	if err != nil || !usable || gen <= waitGen {
		t.Fatalf("completed jobs did not release their mutation fences: %d %v %v", gen, usable, err)
	}
	if r.Status != store.RunCompleted || !r.TaintState.IsTainted || !slices.Contains(r.TaintState.TrustedDomains, "two.invalid") || len(jobs.accepted) != 2 || jobs.syncCalls != 0 ||
		!slices.Equal(jobs.starts, []string{first, first, second}) ||
		!slices.Equal(jobs.polls, []string{"job-" + first, "job-" + first, "job-" + first, "job-" + first, "job-" + first, "job-" + second}) {
		t.Fatalf("status=%s accepted=%d starts=%v polls=%v sync=%d", r.Status, len(jobs.accepted), jobs.starts, jobs.polls, jobs.syncCalls)
	}
	events, err := db.ListRunEvents(ctx, session.Owner, session.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var receipts int
	for _, e := range events {
		if e.Type != "tool.result" {
			continue
		}
		receipts++
		var event RuntimeEvent
		var result codemode.Result
		if err := json.Unmarshal(e.Data, &event); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(event.Result, &result); err != nil || event.CallID != "navigate-twice" ||
			result.Calls != 2 || string(result.Value) != `["https://one.invalid","https://two.invalid"]` {
			t.Fatalf("unexpected script output %s: %v", event.Result, err)
		}
	}
	if receipts != 1 {
		t.Fatalf("expected one committed outer receipt, got %d", receipts)
	}
	if !firstTrace {
		if len(queue.actions) != 1 || queue.actions[0].OperationID != second || !slices.Equal(queue.gaps, []int{1}) {
			t.Fatalf("replayed prefix lost its recording gap actions=%d gaps=%v", len(queue.actions), queue.gaps)
		}
	} else if len(queue.gaps) != 0 || len(queue.actions) != 2 || queue.actions[0].OperationID != first || queue.actions[1].OperationID != second {
		t.Fatalf("inner trace lost or duplicated during lease takeover: %+v", queue.actions)
	}
}

func reclaimCodeJob(t *testing.T, ctx context.Context, db *store.Memory, wait store.Run, status store.RunStatus, jobID string, index int) store.Run {
	t.Helper()
	var cp runCheckpoint
	if err := json.Unmarshal(wait.Checkpoint, &cp); err != nil || wait.Status != status ||
		wait.LeaseOwner != "" || wait.PendingRemoteJobID != jobID || cp.JobID != jobID || cp.CodeJobIndex != index {
		t.Fatalf("unexpected wait status=%s job=%q checkpoint=%+v err=%v", wait.Status, wait.PendingRemoteJobID, cp, err)
	}
	claim, err := db.ClaimRun(ctx, fmt.Sprintf("runtime-%d", wait.LeaseEpoch+1), time.Minute)
	if err != nil || claim == nil || claim.LeaseEpoch != wait.LeaseEpoch+1 {
		t.Fatalf("could not obtain next epoch: %+v, %v", claim, err)
	}
	return *claim
}

func TestDurableScriptParksWhenAcceptedJobDeniesPoll(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db := store.NewMemory()
	queue := &codeJobTestQueue{crashCodeStore: crashCodeStore{RunStore: db}}
	jobs := &codeNavigationJobs{accepted: make(map[string]providers.ToolCall), pollError: hands.StatusError{Code: http.StatusForbidden}}
	calls := []providers.ToolCall{codeCall("navigate", `return tools.computer_browser_navigate({url:"https://one.invalid"})`)}
	a, session := newCodeTestHarness(t, db, queue, jobs, jobs, calls)
	b, _ := newCodeTestHarness(t, db, queue, jobs, jobs, calls)
	jobs.session = session
	created, err := a.SubmitRun(ctx, session.Owner, session.ID, "denied-poll", TurnInput{Text: "navigate"})
	if err != nil {
		t.Fatal(err)
	}
	key := codeKey(created.ID, 1, "navigate", 1)
	wait, err := untilCodeStops(t, a, claimStepTest(t, db, "first"))
	if err != nil {
		t.Fatal(err)
	}
	claim := reclaimCodeJob(t, ctx, db, wait, store.RunWaitingRemoteJob, "job-"+key, 1)
	parked, err := untilCodeStops(t, b, claim)
	if err != nil || parked.Status != store.RunWaitingApproval || parked.LastError != reconciliationRequired || parked.Interaction == nil || len(parked.Interaction.AllowedDecisions) != 1 || parked.Interaction.AllowedDecisions[0] != store.Reject ||
		len(jobs.accepted) != 1 || jobs.syncCalls != 0 || !slices.Equal(jobs.starts, []string{key}) ||
		!slices.Equal(jobs.polls, []string{"job-" + key}) {
		t.Fatalf("status=%s reason=%q starts=%v polls=%v err=%v", parked.Status, parked.LastError, jobs.starts, jobs.polls, err)
	}
	if claim, err := db.ClaimRun(ctx, "third", time.Minute); err != nil || claim != nil {
		t.Fatalf("parked navigation was eligible for replay: %+v %v", claim, err)
	}
	events, err := db.ListRunEvents(ctx, session.Owner, session.ID, 0, 100)
	if err != nil || slices.ContainsFunc(events, func(e store.RunEvent) bool { return e.Type == "tool.result" }) {
		t.Fatal("uncertain navigation emitted a final receipt", err)
	}
}
