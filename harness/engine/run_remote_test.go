package engine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type jobToolFixture struct {
	starts, polls int
	op            string
	pollErr       error
}

func (t *jobToolFixture) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	return []providers.ToolDefinition{{Name: "computer_exec", Parameters: json.RawMessage(`{"type":"object"}`)}}, nil
}
func (t *jobToolFixture) Invoke(context.Context, api.Scope, providers.ToolCall) (json.RawMessage, error) {
	return nil, errors.New("durable command used synchronous executor")
}
func (t *jobToolFixture) StartToolJob(_ context.Context, _ api.Scope, _, op string, _ providers.ToolCall) (hands.JobReceipt, error) {
	t.starts++
	t.op = op
	return hands.JobReceipt{ID: "job-1", Status: hands.JobRunning}, nil
}
func (t *jobToolFixture) PollToolJob(_ context.Context, _ api.Scope, _, id string, _ providers.ToolCall) (hands.JobReceipt, error) {
	if id != "job-1" {
		return hands.JobReceipt{}, api.ErrInvalid
	}
	t.polls++
	if t.pollErr != nil {
		return hands.JobReceipt{}, t.pollErr
	}
	return hands.JobReceipt{ID: id, Status: hands.JobSucceeded, Result: &hands.Result{Stdout: "completed once"}}, nil
}

type readyJobRuns struct {
	store.RunStore
	delays *[]time.Duration
}

func (d readyJobRuns) CommitRunStep(ctx context.Context, r store.Run, step store.RunStep) (store.Run, error) {
	if (step.Status == store.RunWaitingTimer || step.Status == store.RunWaitingRemoteJob) && !step.WakeAt.IsZero() {
		if d.delays != nil {
			*d.delays = append(*d.delays, time.Until(step.WakeAt).Round(time.Second))
		}
		step.WakeAt = time.Unix(1, 0)
	}
	return d.RunStore.CommitRunStep(ctx, r, step)
}

func TestPersistedRemoteJobReattachesOnNextReplica(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pollErr error
		revoke  bool
	}{
		{"complete", nil, false},
		{"unobservable handle", hands.StatusError{Code: 403}, false},
		{"missing handle", hands.StatusError{Code: 404}, false},
		{"failed receipt lookup", hands.StatusError{Code: 500}, false},
		{"revoked local grant", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) { testPersistedRemoteJob(t, tc.pollErr, tc.revoke) })
	}
}

func testPersistedRemoteJob(t *testing.T, pollErr error, revoke bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	jobs := &jobToolFixture{pollErr: pollErr}
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"computer_exec"}
	p.ComputerAccess = true
	model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		last := r.Messages[len(r.Messages)-1]
		if last.Role == api.Tool {
			var result hands.Result
			if err := json.Unmarshal([]byte(last.Parts[0].Text), &result); err != nil || result.Stdout != "completed once" {
				t.Fatal(last, err)
			}
			return finish(emit)
		}
		return batch(emit, call("command", "computer_exec", "{}"))
	}}
	h, s := setup(t, Config{Primary: p, Tools: jobs, RemoteTools: jobs, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
	repo := h.cfg.Store.(*store.Memory)
	h.cfg.Durable = readyJobRuns{RunStore: repo}
	created, err := repo.CreateRun(ctx, store.Run{ID: uuid(), Owner: s.Owner, SessionID: s.ID, Input: json.RawMessage(`{"Text":"run"}`)})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := repo.ClaimRun(ctx, "one", 15*time.Second)
	if err != nil || claim == nil {
		t.Fatal(err)
	}
	r := *claim
	for r.Status == store.RunRunning {
		r, err = h.ExecuteRunStep(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
	}
	if r.Status != store.RunWaitingRemoteJob || r.PendingRemoteJobID != "job-1" || jobs.starts != 1 || jobs.polls != 0 || jobs.op == "" {
		t.Fatal(r, jobs)
	}
	second, err := repo.ClaimRun(ctx, "two", 15*time.Second)
	if err != nil || second == nil || second.ID != created.ID || second.LeaseEpoch != 2 {
		t.Fatal(second, err)
	}
	cfg := h.cfg
	cfg.Durable = nil
	if revoke {
		cfg.Primary.ComputerAccess = false
	}
	h2, err := NewProfileFixture(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer h2.Close()
	h2.cfg.Durable = repo
	r = *second
	for r.Status == store.RunRunning {
		r, err = h2.ExecuteRunStep(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
	}
	if pollErr != nil || revoke {
		wantPolls := 1
		if revoke {
			wantPolls = 0
		}
		hist, err := repo.Recall(ctx, s.Owner, s.ID)
		var cp runCheckpoint
		if err != nil || json.Unmarshal(r.Checkpoint, &cp) != nil || r.Status != store.RunWaitingApproval || r.LastError != reconciliationRequired || r.Interaction == nil || len(r.Interaction.AllowedDecisions) != 1 || r.Interaction.AllowedDecisions[0] != store.Reject || cp.JobID != "job-1" || len(hist.Events) != 2 || jobs.starts != 1 || jobs.polls != wantPolls {
			t.Fatal(r, hist, jobs, err)
		}
		return
	}
	if r.Status != store.RunCompleted || jobs.starts != 1 || jobs.polls != 1 {
		t.Fatal(r, jobs)
	}
	hist, err := repo.Recall(ctx, s.Owner, s.ID)
	if err != nil || len(hist.Events) != 4 || hist.Events[3].Text != "done" {
		t.Fatal(hist, err)
	}
}

type offlineJobFixture struct {
	jobToolFixture
	offline bool
}

func (f *offlineJobFixture) StartToolJob(ctx context.Context, owner api.Scope, sessionID, key string, c providers.ToolCall) (hands.JobReceipt, error) {
	if f.offline {
		return hands.JobReceipt{}, api.ErrUnavailable
	}
	return f.jobToolFixture.StartToolJob(ctx, owner, sessionID, key, c)
}

func (f *offlineJobFixture) PollToolJob(_ context.Context, _ api.Scope, _, id string, _ providers.ToolCall) (hands.JobReceipt, error) {
	if f.offline {
		return hands.JobReceipt{}, hands.StatusError{Code: 503}
	}
	return hands.JobReceipt{ID: id, Status: hands.JobRunning}, nil
}

func TestRemoteOfflineBackoffSurvivesTakeoverAndResetsOnContact(t *testing.T) {
	ctx := context.Background()
	db := store.NewMemory()
	queue := &controlledRuns{RunStore: db}
	jobs := &offlineJobFixture{}
	modelCalls := 0
	model := scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		modelCalls++
		return batch(emit, call("command", "computer_exec", "{}"))
	}}
	a, b, s := durableReplicas(t, db, queue, &fixtures{}, model)
	var delays []time.Duration
	for _, h := range []*DynamicHarness{a, b} {
		h.cfg.Primary.ToolNames = []string{"computer_exec"}
		h.cfg.Primary.ComputerAccess = true
		h.cfg.Tools, h.cfg.RemoteTools = jobs, jobs
		h.cfg.Durable = readyJobRuns{RunStore: queue, delays: &delays}
	}
	_, err := a.SubmitRun(ctx, s.Owner, s.ID, "offline", TurnInput{Text: "work"})
	if err != nil {
		t.Fatal(err)
	}
	for i, wantSeconds := range []int{1, 2, 1, 1, 2, 4, 8, 16, 32, 60, 60, 1, 1} {
		jobs.offline = i != 2 && i != 11
		r := claimStepTest(t, db, "replica")
		for r.Status == store.RunRunning {
			r, err = []*DynamicHarness{a, b}[i%2].ExecuteRunStep(ctx, r)
			if err != nil {
				t.Fatal(err)
			}
		}
		want := store.RunWaitingRemoteJob
		if i < 2 {
			want = store.RunWaitingTimer
		}
		var cp runCheckpoint
		if err := json.Unmarshal(r.Checkpoint, &cp); err != nil {
			t.Fatal(err)
		}
		if r.Status != want || len(delays) != i+1 || delays[i] != time.Duration(wantSeconds)*time.Second || (!jobs.offline && cp.RemoteFailures != 0) || r.CrashTakeoverCount != 0 {
			t.Fatalf("attempt %d status %s count %d delays %v", i, r.Status, cp.RemoteFailures, delays)
		}
	}
	if jobs.starts != 1 || modelCalls != 1 {
		t.Fatal(jobs.starts, modelCalls)
	}
}
