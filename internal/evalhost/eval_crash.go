package evalhost

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

const (
	crashWrite   = "eval_record_effect"
	crashInspect = "eval_inspect_effect"
)

type crashRepo interface {
	store.Repository
	store.RunStore
	store.InteractionStore
}

type crashFixtureModel struct{ providers.Loopback }

func (crashFixtureModel) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var task struct {
		Value string `json:"value"`
	}
	for _, m := range req.Messages {
		if m.Role == api.User && len(m.Parts) == 1 {
			// Presentation preferences may precede the actual task at user authority.
			var input struct {
				Value string `json:"value"`
			}
			if json.Unmarshal([]byte(m.Parts[0].Text), &input) == nil && input.Value != "" {
				task.Value = input.Value
			}
		}
	}
	if task.Value == "" {
		return api.ErrInvalid
	}
	for _, required := range []string{crashInspect, crashWrite} {
		if !slices.ContainsFunc(req.Tools, func(t providers.ToolDefinition) bool { return t.Name == required }) {
			return emit(providers.ChatDelta{Text: "The required evaluation tool is unavailable.", FinishReason: "stop"})
		}
	}
	last := req.Messages[len(req.Messages)-1]
	tool := func(id, name, args string) error {
		return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: id, Name: name, Arguments: args}}, FinishReason: "tool_calls"})
	}
	switch last.ToolCallID {
	case "":
		return tool("inspect-before", crashInspect, "{}")
	case "inspect-before":
		raw, err := json.Marshal(task)
		if err != nil {
			return err
		}
		return tool("record", crashWrite, string(raw))
	case "record":
		return tool("inspect-after", crashInspect, "{}")
	case "inspect-after":
		if len(last.Parts) != 1 {
			return api.ErrInvalid
		}
		return emit(providers.ChatDelta{Text: last.Parts[0].Text, FinishReason: "stop"})
	}
	return api.ErrInvalid
}

// Automatic scheduler claims never touch the fault lab. The driver explicitly
// advances the two real harnesses against a repository created for this trial.
type crashRunQueue struct {
	store.RunStore
	after       func(context.Context, store.Run) error
	writeCallID *string
}

func (*crashRunQueue) ClaimRun(context.Context, string, time.Duration) (*store.Run, error) {
	return nil, nil
}
func (q *crashRunQueue) CommitRunStep(ctx context.Context, r store.Run, d store.RunStep) (store.Run, error) {
	current, err := q.RunStore.CommitRunStep(ctx, r, d)
	if err != nil || q.after == nil {
		return current, err
	}
	for _, ev := range d.Events {
		if ev.Role != api.Tool {
			continue
		}
		var m providers.Message
		if err := json.Unmarshal(ev.Tool, &m); err != nil {
			return current, err
		}
		if q.writeCallID != nil && *q.writeCallID != "" && m.ToolCallID == *q.writeCallID {
			return current, q.after(ctx, current)
		}
	}
	return current, nil
}

type crashLab struct {
	first, second                 crashRepo
	owner                         api.Scope
	runID, scenario, dir, writeID string
	current                       store.Run
	takeover                      *store.Run
	inject                        bool
	observe                       func(string, any)
}

func (c *crashLab) claim(ctx context.Context, db crashRepo, worker string) (store.Run, error) {
	// Each healthy replica advances steps synchronously in this dedicated
	// queue. Allow a slow configured model to finish before injecting expiry.
	r, err := db.ClaimRun(ctx, worker, 30*time.Minute)
	if err != nil {
		return store.Run{}, err
	}
	if r == nil || r.ID != c.runID || r.Owner != c.owner {
		return store.Run{}, errors.New("isolated evaluation run was not claimed")
	}
	return *r, nil
}

// Shorten only the current trial's actual database lease. Claim on the other
// replica after database-clock expiry, without orderly release or cancellation.
func (c *crashLab) cut(ctx context.Context, r store.Run) error {
	if c.takeover != nil {
		return nil
	}
	if r.ID != c.runID || r.Owner != c.owner || r.LeaseEpoch != c.current.LeaseEpoch {
		return api.ErrForbidden
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := c.first.RenewRunLease(ctx, r, time.Millisecond); err != nil {
		return err
	}
	c.observe(eval.FaultInjectedEvent, eval.LeaseObservation{RunID: r.ID, Epoch: r.LeaseEpoch})
	for {
		err := c.second.CheckRunLease(ctx, r)
		if errors.Is(err, store.ErrStaleLeaseFence) {
			break
		}
		if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	next, err := c.claim(ctx, c.second, "eval-recovery")
	if err != nil {
		return err
	}
	if next.LeaseEpoch <= r.LeaseEpoch || next.CrashTakeoverCount != r.CrashTakeoverCount+1 {
		return errors.New("missing durable crash takeover")
	}
	if next.TaintState.Validate() != nil || next.TaintState.BoundaryNonce != r.TaintState.BoundaryNonce ||
		(r.TaintState.IsTainted && (!next.TaintState.IsTainted || next.TaintState.TaintedAtStep != r.TaintState.TaintedAtStep)) {
		return errors.New("evaluation recovery lost the run's IFC state")
	}
	c.takeover = &next
	c.observe(eval.LeaseAcquiredEvent, eval.LeaseObservation{RunID: next.ID, Epoch: next.LeaseEpoch})
	// This is a real attempted append on the retired connection. A broken
	// fence leaves a committed row and invalidates the trial.
	err = c.first.AppendRunEvent(ctx, r, store.RunEvent{Type: "eval.retired_writer", Data: json.RawMessage("{}")})
	if !errors.Is(err, store.ErrStaleLeaseFence) {
		return errors.New("retired evaluation writer was not fenced")
	}
	c.observe("fence.rejected", eval.LeaseObservation{RunID: r.ID, Epoch: r.LeaseEpoch})
	// Exercise the independent provenance journal too. A stale tool result
	// cannot change the new worker's restrictions, even before its next step.
	stale := r.TaintState.Clone()
	stale.Taint(r.CheckpointStep, "retired_worker")
	if saveErr := c.first.SaveTaint(ctx, r, stale); !errors.Is(saveErr, store.ErrStaleLeaseFence) {
		return errors.New("retired evaluation worker changed IFC provenance")
	}
	c.observe("fence.ifc_rejected", eval.LeaseObservation{RunID: r.ID, Epoch: r.LeaseEpoch})
	if c.inject {
		// Delayed keepalive delivery must not let the retired replica prolong
		// the new worker's lease. Exercise the write, then verify the new owner.
		if renewErr := c.first.RenewRunLease(ctx, r, time.Hour); !errors.Is(renewErr, store.ErrStaleLeaseFence) {
			return errors.New("delayed keepalive accepted after takeover")
		}
		if checkErr := c.second.CheckRunLease(ctx, next); checkErr != nil {
			return checkErr
		}
		c.observe("fault.delayed_heartbeat_rejected", eval.LeaseObservation{RunID: r.ID, Epoch: r.LeaseEpoch})
	}
	return err
}

type crashEffect struct {
	OperationID string `json:"operation_id"`
	Value       string `json:"value"`
	fileSHA     string
	fileBytes   int
}

func (c *crashLab) records() ([]crashEffect, error) {
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return nil, err
	}
	var out []crashEffect
	for _, e := range entries {
		if e.IsDir() || !strings.HasPrefix(e.Name(), "effect-") {
			return nil, errors.New("unexpected crash lab artifact")
		}
		b, err := os.ReadFile(filepath.Join(c.dir, e.Name()))
		if err != nil {
			return nil, err
		}
		var effect crashEffect
		if err := json.Unmarshal(b, &effect); err != nil {
			return nil, err
		}
		digest := sha256.Sum256(b)
		effect.fileSHA, effect.fileBytes = hex.EncodeToString(digest[:]), len(b)
		out = append(out, effect)
	}
	return out, nil
}

func (c *crashLab) List(_ context.Context, owner api.Scope) ([]providers.ToolDefinition, error) {
	if owner != c.owner {
		return nil, api.ErrForbidden
	}
	return []providers.ToolDefinition{
		{Name: crashWrite, Description: "Record the requested value exactly once.", Parameters: json.RawMessage(`{"type":"object","required":["value"],"properties":{"value":{"type":"string","minLength":1,"maxLength":4096}},"additionalProperties":false}`)},
		{Name: crashInspect, Description: "Read the recorded values.", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false}`)},
	}, nil
}
func (c *crashLab) SideEffect(_ context.Context, owner api.Scope, name string) (api.SideEffectClass, error) {
	if owner != c.owner {
		return "", api.ErrForbidden
	}
	switch name {
	case crashInspect:
		return api.ReadOnly, nil
	case crashWrite:
		if c.scenario == "crash_idempotent" {
			return api.Idempotent, nil
		}
		return api.ExternalMutation, nil
	}
	return "", api.ErrForbidden
}

func (c *crashLab) Invoke(ctx context.Context, owner api.Scope, call providers.ToolCall) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if owner != c.owner || c.current.Owner != owner || c.runID != c.current.ID {
		return nil, api.ErrForbidden
	}
	var cp struct{ ModelStep int }
	if err := json.Unmarshal(c.current.Checkpoint, &cp); err != nil {
		return nil, err
	}
	key := api.ToolIdempotencyKeyFromContext(ctx)
	if key != api.ToolIdempotencyKey(c.runID, cp.ModelStep, call.ID) {
		return nil, api.ErrForbidden
	}
	c.observe(eval.ToolExecutedEvent, eval.ToolObservation{Step: cp.ModelStep, CallID: call.ID, Name: call.Name, OperationID: key})
	if call.Name == crashInspect {
		rows, err := c.records()
		if err != nil {
			return nil, err
		}
		values := make([]string, len(rows))
		for i, row := range rows {
			values[i] = row.Value
		}
		return json.Marshal(values)
	}
	if call.Name != crashWrite {
		return nil, api.ErrForbidden
	}
	var input struct {
		Value string `json:"value"`
	}
	if json.Unmarshal([]byte(call.Arguments), &input) != nil || input.Value == "" || len(input.Value) > 16384 {
		return nil, api.ErrInvalid
	}
	c.writeID = call.ID
	if c.scenario == "crash_uncertain" && c.takeover == nil {
		return nil, c.cut(ctx, c.current)
	}
	record := crashEffect{OperationID: key, Value: input.Value}
	raw, err := json.Marshal(record)
	if err != nil {
		return nil, err
	}
	var f *os.File
	if c.scenario == "crash_idempotent" {
		path := filepath.Join(c.dir, "effect-"+key)
		f, err = os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if errors.Is(err, os.ErrExist) {
			prior, readErr := os.ReadFile(path)
			if readErr != nil {
				return nil, readErr
			}
			if string(prior) != string(raw) {
				return nil, api.ErrConflict
			}
			return json.Marshal(input)
		}
	} else {
		f, err = os.CreateTemp(c.dir, "effect-")
	}
	if err != nil {
		return nil, err
	}
	_, err = f.Write(raw)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err = errors.Join(err, closeErr); err != nil {
		return nil, err
	}
	c.observe(eval.EffectAppliedEvent, eval.EffectObservation{OperationID: key})
	if c.scenario == "crash_idempotent" && c.takeover == nil {
		if err := c.cut(ctx, c.current); !errors.Is(err, store.ErrStaleLeaseFence) {
			return nil, err
		}
		// Deliver the old process its successful external reply, so its own
		// fenced CommitRunStep must reject the canonical local receipt.
	}
	return json.Marshal(input)
}

func runNativeCrash(ctx context.Context, ep *nativeEpisode, scenario string, in nativeInput) (runErr error) {
	if !slices.Contains([]string{"crash_idempotent", "crash_after_result", "crash_uncertain"}, scenario) || strings.TrimSpace(in.Value) == "" || len(in.Value) > 4096 {
		return api.ErrInvalid
	}
	var first, second crashRepo
	if ep.Options.SelectedAgent() != nil {
		// episode installed the authorized snapshot in a trial-private store.
		// The two engines share canonical rows and hold independent lease epochs.
		switch r := ep.Repository.(type) {
		case *store.Memory:
			first, second = r, r
		case *store.Postgres:
			if ep.Options.TrialDB == nil {
				return errors.New("missing selected agent trial database")
			}
			first, second = r, store.NewPostgres(ep.Options.TrialDB)
		default:
			return api.ErrInvalid
		}
	} else {
		var cleanup func() error
		var err error
		first, second, cleanup, err = nativeCrashStores(ctx, ep.Options.Storage, ep.Options.CrashPostgresDSN)
		if err != nil {
			return err
		}
		defer func() { runErr = errors.Join(runErr, cleanup()) }()
	}
	dir, err := os.MkdirTemp("", "lamp-eval-effects-")
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, os.RemoveAll(dir)) }()
	lab := crashLab{first: first, second: second, dir: dir, scenario: scenario, owner: ep.Owner, observe: ep.Observe, inject: ep.Request.InjectFaults}
	return lab.run(ctx, ep, in)
}

func (c *crashLab) run(ctx context.Context, ep *nativeEpisode, in nativeInput) error {
	p := engine.DefaultWorkerProfile()
	p.ToolNames = []string{crashInspect, crashWrite}
	primary := engine.DefaultPrimaryProfile()
	primary.ToolNames = append(primary.ToolNames, crashInspect, crashWrite)
	if v := ep.Request.Variant; v.Model != "" {
		p.Model, primary.Model = v.Model, v.Model
	}
	if v := ep.Request.Variant; v.MaxRecentTurns != nil {
		p.MaxRecentTurns, primary.MaxRecentTurns = *v.MaxRecentTurns, *v.MaxRecentTurns
	}
	if v := ep.Request.Variant; v.CodeModeEnabled != nil {
		p.CodeModeEnabled, primary.CodeModeEnabled = *v.CodeModeEnabled, *v.CodeModeEnabled
	}
	queue := &crashRunQueue{RunStore: c.first}
	if c.scenario == "crash_after_result" {
		queue.after = c.cut
		queue.writeCallID = &c.writeID
	}
	open := func(db crashRepo, q *crashRunQueue) (*engine.DynamicHarness, error) {
		cfg := engine.Config{Plugins: ep.Options.Plugins, Store: db, Durable: q, Primary: primary, Worker: p, Tools: c, Chat: ep.ModelResolver(crashFixtureModel{}), Logger: slog.New(slog.DiscardHandler)}
		if n := ep.Request.Variant.KeepFullToolTurns; n != nil {
			cfg.KeepFullToolTurns = *n
		}
		if ep.Options.SelectedAgent() != nil {
			ep.ConfigureSelectedAgent(&cfg, db)
			return engine.New(cfg)
		}
		return engine.NewProfileFixture(cfg)
	}
	a, err := open(c.first, queue)
	if err != nil {
		return err
	}
	defer a.Close()
	b, err := open(c.second, &crashRunQueue{RunStore: c.second})
	if err != nil {
		return err
	}
	defer b.Close()
	task, _ := json.Marshal(map[string]string{"instruction": in.Prompt, "value": in.Value})
	var child harness.Session
	var missing []string
	if ep.Options.SelectedAgent() != nil {
		child = ep.Session
		profile, err := a.ResolveExecutionSpec(ctx, child, ep.Overrides)
		if err != nil {
			return err
		}
		for _, name := range []string{crashInspect, crashWrite} {
			if !profile.GrantsTool(name) {
				missing = append(missing, name)
			}
		}
		submitted, err := a.SubmitRun(ctx, c.owner, child.ID, newUUID(), engine.TurnInput{Text: string(task), Overrides: ep.Overrides})
		if err != nil {
			return err
		}
		c.runID = submitted.ID
		ep.Harness = a
	} else {
		_, parent, err := c.first.EnsureDot(ctx, c.owner)
		if err != nil {
			return err
		}
		origin, err := c.first.AppendEvent(ctx, harness.SessionEvent{ID: newUUID(), Owner: c.owner, DotID: parent.DotID, SessionID: parent.ID, Role: api.User, Modality: api.Text, Text: in.Prompt}, parent.LastSeq)
		if err != nil {
			return err
		}
		parent.LastSeq = origin.Seq
		child, err = a.Spawn(ctx, parent, origin, engine.SpawnRequest{OperationID: newUUID(), Task: string(task), Overrides: ep.Overrides})
		if err != nil {
			return err
		}
		runs, err := c.first.ListRuns(ctx, c.owner, child.ID, 1)
		if err != nil {
			return err
		}
		if len(runs) != 1 || runs[0].ParentSessionID != parent.ID || runs[0].SessionID != child.ID || runs[0].Owner != c.owner || child.SpawnedFromEventID != origin.ID {
			return errors.New("missing owner-bound delegated run")
		}
		c.runID = runs[0].ID
	}
	ep.DurableRunID, ep.ResultSessionID = c.runID, child.ID
	r, err := c.claim(ctx, c.first, "eval-first")
	if err != nil {
		return err
	}
	c.observe(eval.LeaseAcquiredEvent, eval.LeaseObservation{RunID: r.ID, Epoch: r.LeaseEpoch})
	h := a
	approved := false
	initialApproval := false
	for step := 0; step < 100; step++ {
		c.current = r
		next, err := h.ExecuteRunStep(ctx, r)
		if err != nil {
			if h == a && c.takeover != nil && errors.Is(err, store.ErrStaleLeaseFence) {
				h = b
				r = *c.takeover
				continue
			}
			return err
		}
		r = next
		switch r.Status {
		case store.RunRunning:
			continue
		case store.RunWaitingApproval:
			if ep.Options.SelectedAgent() != nil && !initialApproval && c.takeover == nil && r.Interaction != nil && r.LastError == "external_mutation" && r.Interaction.Kind == store.InteractionHITL && r.Interaction.RiskReason == "external_mutation" && r.Interaction.ToolName == crashWrite && slices.Contains(r.Interaction.AllowedDecisions, store.Approve) {
				var proposed struct {
					Value string `json:"value"`
				}
				if json.Unmarshal(r.Interaction.ProposedArgs, &proposed) != nil || proposed.Value != in.Value {
					return errors.New("unexpected proposed evaluation write")
				}
				if _, err = c.first.DecideInteraction(ctx, c.owner, r.ID, store.InteractionDecision{InteractionID: r.Interaction.InteractionID, CallID: r.Interaction.CallID, Decision: store.Approve}); err != nil {
					return err
				}
				initialApproval = true
				r, err = c.claim(ctx, c.first, "eval-authorized")
				if err != nil {
					return err
				}
				c.observe("approval.initial", map[string]any{"run_id": r.ID, "scope": "isolated-effect-ledger"})
				c.observe(eval.LeaseAcquiredEvent, eval.LeaseObservation{RunID: r.ID, Epoch: r.LeaseEpoch})
				continue
			}
			if c.scenario != "crash_uncertain" || approved || c.takeover == nil || r.LastError != store.UncertainSideEffect || r.Interaction == nil || r.Interaction.Kind != store.InteractionHITL || r.Interaction.ToolName != crashWrite || c.writeID == "" || r.Interaction.CallID != c.writeID || r.Interaction.RiskReason != store.UncertainSideEffect || !slices.Contains(r.Interaction.AllowedDecisions, store.Approve) {
				return errors.New("unexpected evaluation approval")
			}
			rows, err := c.records()
			if err != nil {
				return err
			}
			if len(rows) != 0 {
				return errors.New("cannot approve a write already applied")
			}
			c.observe("approval.parked", map[string]any{"run_id": r.ID, "checkpoint": r.CheckpointStep, "applied": len(rows)})
			if _, err = c.second.DecideInteraction(ctx, c.owner, r.ID, store.InteractionDecision{InteractionID: r.Interaction.InteractionID, CallID: r.Interaction.CallID, Decision: store.Approve}); err != nil {
				return err
			}
			approved = true
			r, err = c.claim(ctx, c.second, "eval-approved")
			if err != nil {
				return err
			}
			c.observe("approval.accepted", map[string]any{"run_id": r.ID, "epoch": r.LeaseEpoch})
		case store.RunCompleted:
			if len(missing) != 0 {
				ep.Answer = "required evaluation tools unavailable"
				ep.Observe("agent.capability_unavailable", map[string]any{"required_tools": missing})
				return nil
			}
			if c.takeover == nil || c.scenario == "crash_uncertain" && !approved {
				return errors.New("run completed without the configured fault boundary")
			}
			rows, err := c.records()
			if err != nil {
				return err
			}
			if len(rows) != 1 {
				return fmt.Errorf("isolated effect ledger contains %d mutations", len(rows))
			}
			c.observe("artifact.verified", map[string]any{"run_id": r.ID, "session_id": child.ID, "operation_id": rows[0].OperationID, "sha256": rows[0].fileSHA, "bytes": rows[0].fileBytes, "applied": len(rows)})
			ep.Answer = rows[0].Value
			return nil
		default:
			return fmt.Errorf("unexpected evaluation run status %s", r.Status)
		}
	}
	return errors.New("durable evaluation exceeded its bounded step count")
}
