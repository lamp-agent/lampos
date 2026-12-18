package evalhost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func expireHardeningLease(ctx context.Context, db store.RunStore, r store.Run) error {
	if err := db.RenewRunLease(ctx, r, time.Millisecond); err != nil {
		return err
	}
	ctx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	timer := time.NewTicker(time.Millisecond)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			err := db.CheckRunLease(ctx, r)
			if errors.Is(err, store.ErrStaleLeaseFence) {
				return nil
			}
			if err != nil {
				return err
			}
		}
	}
}

func (e *nativeEpisode) poisonEpisode(ctx context.Context) (err error) {
	db, peer, cleanup, err := nativeCrashStores(ctx, e.Options.Storage, e.Options.CrashPostgresDSN)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, cleanup()) }()
	_, s, err := db.EnsureDot(ctx, e.Owner)
	if err != nil {
		return err
	}
	created, err := db.CreateRun(ctx, store.Run{ID: newUUID(), Owner: e.Owner, SessionID: s.ID, Input: json.RawMessage("{}")})
	if err != nil {
		return err
	}
	lease, err := db.ClaimRun(ctx, "release", time.Minute)
	if err != nil {
		return err
	}
	if lease == nil || lease.ID != created.ID {
		return errors.New("missing initial control lease")
	}
	if err = db.ReleaseRunLease(ctx, *lease); err != nil {
		return err
	}
	lease, err = peer.ClaimRun(ctx, "after-release", time.Minute)
	if err != nil {
		return err
	}
	if lease == nil {
		return errors.New("missing released lease")
	}
	graceful := lease.CrashTakeoverCount
	var counts []int
	for n := 0; n <= store.DefaultMaxCrashTakeovers; n++ {
		if lease == nil {
			break
		}
		if err = expireHardeningLease(ctx, db, *lease); err != nil {
			return err
		}
		lease, err = peer.ClaimRun(ctx, fmt.Sprintf("rescue-%d", n), time.Minute)
		if err != nil {
			return err
		}
		current, err := db.GetRun(ctx, e.Owner, created.ID)
		if err != nil {
			return err
		}
		counts = append(counts, current.CrashTakeoverCount)
	}
	final, err := db.GetRun(ctx, e.Owner, created.ID)
	if err != nil {
		return err
	}
	retry, err := peer.ClaimRun(ctx, "after-limit", time.Minute)
	if err != nil {
		return err
	}
	e.Output = map[string]any{"after_release": graceful, "crash_counts": counts, "status": final.Status, "no_redispatch": lease == nil && retry == nil}
	e.Observe("durable.quarantine", e.Output)
	return nil
}

type memoControlQueue struct {
	store.RunStore
	cut bool
}

func (q *memoControlQueue) ClaimRun(context.Context, string, time.Duration) (*store.Run, error) {
	return nil, nil
}

// Simulate losing the process on entering call 3. Calls 1 and 2 already
// returned through the durable dispatcher and committed their receipts.
func (q *memoControlQueue) BeginInnerCall(ctx context.Context, r store.Run, c store.InnerCall) (store.InnerCallResult, bool, error) {
	if c.Index == 3 && !q.cut {
		q.cut = true
		return store.InnerCallResult{}, false, store.ErrStaleLeaseFence
	}
	return q.RunStore.BeginInnerCall(ctx, r, c)
}

type memoControlTools struct {
	owner    api.Scope
	executed []int
}

func (m *memoControlTools) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	return []providers.ToolDefinition{{Name: "lookup", Description: "Read one numbered fixture row", Parameters: json.RawMessage(`{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}`)}}, nil
}
func (m *memoControlTools) SideEffect(context.Context, api.Scope, string) (api.SideEffectClass, error) {
	return api.ReadOnly, nil
}
func (m *memoControlTools) Invoke(_ context.Context, o api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	if o != m.owner || c.Name != "lookup" {
		return nil, api.ErrForbidden
	}
	var v struct {
		N int `json:"n"`
	}
	if json.Unmarshal([]byte(c.Arguments), &v) != nil || v.N < 1 || v.N > 5 {
		return nil, api.ErrInvalid
	}
	m.executed = append(m.executed, v.N)
	return json.Marshal(v.N)
}
func (e *nativeEpisode) memoCrashEpisode(ctx context.Context, in nativeInput) (err error) {
	// Global claiming is safe only in a private evaluation queue.
	if e.Options.Storage == "postgres-valkey" && e.Options.SelectedAgent() == nil {
		first, _, cleanup, openErr := nativeCrashStores(ctx, e.Options.Storage, e.Options.CrashPostgresDSN)
		if openErr != nil {
			return openErr
		}
		defer func() {
			if e.Harness != nil {
				e.Harness.Close()
				e.Harness = nil
			}
			err = errors.Join(err, cleanup())
		}()
		_, s, err := first.EnsureDot(ctx, e.Owner)
		if err != nil {
			return err
		}
		e.Repository, e.Store, e.Session = first, first, s
	}
	db := e.Repository.(store.RunStore)
	tools := &memoControlTools{owner: e.Owner}
	queue := &memoControlQueue{RunStore: db}
	script := evalModelScript{stream: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		last := r.Messages[len(r.Messages)-1]
		if last.Role == api.Tool {
			return evalSay(emit, "Completed five lookups.")
		}
		return evalCall(emit, "script", "run_tool_script", map[string]string{"script": "const out=[]; for(let n=1;n<=5;n++) out.push(tools.lookup({n})); return out;"})
	}}
	open := func() error {
		vm, err := codemode.New(codemode.Limits{Timeout: 10 * time.Second})
		if err != nil {
			return err
		}
		return e.Open(ctx, script, func(c *engine.Config) {
			c.Durable = queue
			c.Tools = tools
			c.CodeMode = vm
			c.Primary.CodeModeEnabled = true
			c.Primary.ToolNames = []string{"run_tool_script", "lookup"}
		})
	}
	if err = open(); err != nil {
		return err
	}
	run, err := e.Harness.SubmitRun(ctx, e.Owner, e.Session.ID, newUUID(), engine.TurnInput{Text: in.Prompt, Overrides: e.Overrides})
	if err != nil {
		return err
	}
	e.DurableRunID = run.ID
	first, err := e.claimWork(ctx, "first")
	if err != nil {
		return err
	}
	_, stepErr := e.work(ctx, first)
	if !queue.cut {
		if stepErr != nil {
			return stepErr
		}
		e.Output = map[string]any{"before": []int{}, "executed": tools.executed, "recovered": false}
		return nil
	}
	if stepErr == nil {
		return errors.New("memo fixture did not interrupt the first replica")
	}
	e.Harness.Close()
	e.Harness = nil
	before := append([]int{}, tools.executed...)
	current, err := db.GetRun(ctx, e.Owner, run.ID)
	if err != nil {
		return err
	}
	if err = expireHardeningLease(ctx, db, current); err != nil {
		return err
	}
	second, err := e.claimWork(ctx, "recovery")
	if err != nil {
		return err
	}
	if err = open(); err != nil {
		return err
	}
	done, err := e.work(ctx, second)
	if err != nil {
		return err
	}
	e.Output = map[string]any{"before": before, "executed": tools.executed, "recovered": done.Status == store.RunCompleted && second.LeaseEpoch > first.LeaseEpoch && second.CrashTakeoverCount == 1}
	e.Observe("durable.inner_memo", e.Output)
	return nil
}
