package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/swarm"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

type manualSwarmRuns struct{ *store.Memory }

func (*manualSwarmRuns) ClaimRun(context.Context, string, time.Duration) (*store.Run, error) {
	return nil, nil
}

func TestSwarmFiveSpecialistsResumeSingleSynthesis(t *testing.T) {
	ctx := t.Context()
	recorder := runtimeRecorder(t)
	db := store.NewMemory()
	owner := api.Scope{TenantID: "swarm", UserID: "owner"}
	if _, _, err := db.EnsureDot(ctx, owner); err != nil {
		t.Fatal(err)
	}
	catalog := db.AgentRegistry()
	for _, entry := range []struct {
		id, kind string
		v        registry.Version
	}{
		{"researcher", registry.TaskSpecialist, registry.Version{SystemPrompt: "Research task"}},
		{"coordinator", registry.Companion, registry.Version{SystemPrompt: "Coordinate", ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{"spawn_swarm"}}, HandoffAgentIDs: []string{"researcher"}}},
	} {
		if _, err := catalog.Create(ctx, owner, registry.Definition{ID: entry.id, Visibility: registry.Private, Archetype: entry.kind}, entry.v); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.Install(ctx, owner, entry.id, registry.InstallOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	parent, err := db.OpenAgentSession(ctx, owner, "coordinator", "research")
	if err != nil {
		t.Fatal(err)
	}
	tasks := swarm.Request{Policy: "ALL", TimeoutSec: 60}
	for i := range 5 {
		tasks.Tasks = append(tasks.Tasks, swarm.Task{Key: fmt.Sprint("task", i), Agent: "researcher", Prompt: fmt.Sprint("query", i), MaxTokens: 10000})
	}
	args, _ := json.Marshal(tasks)
	var synthesized, children atomic.Int32
	blob := artifacts.NewMemoryWithSessions(db)
	model := scriptModel{next: func(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		last := q.Messages[len(q.Messages)-1]
		if last.Role == api.Tool {
			var joined struct {
				Status  string `json:"status"`
				Members []struct {
					Key     string `json:"task_key"`
					Summary string `json:"summary_text"`
					URI     string `json:"detail_artifact_uri"`
				} `json:"members"`
			}
			if err := json.Unmarshal([]byte(unwrappedIFC(t, ctx, last, "spawn_swarm")), &joined); err != nil {
				return err
			}
			if joined.Status != "COMPLETED" || len(joined.Members) != 5 {
				return fmt.Errorf("bad join %s", last.Parts[0].Text)
			}
			for _, m := range joined.Members {
				if len(m.Summary) > 512 || !strings.Contains(m.Summary, "query") {
					return fmt.Errorf("bad summary %s", m.Key)
				}
				if m.Key == "task0" {
					page, err := blob.Read(ctx, owner, parent.ID, artifacts.ReadRequest{URI: m.URI, Limit: 16})
					if err != nil || page.Size < 4096 {
						return fmt.Errorf("unreadable artifact %s: %w", m.URI, err)
					}
				}
			}
			synthesized.Add(1)
			return finish(emit)
		}
		text := last.Parts[0].Text
		if strings.HasPrefix(text, "query") {
			children.Add(1)
			if text == "query0" {
				text += strings.Repeat("x", 5000)
			}
			return emit(providers.ChatDelta{Text: text, FinishReason: "stop", Usage: &providers.Usage{InputTokens: 20, OutputTokens: 8}})
		}
		if !slices.ContainsFunc(q.Tools, func(d providers.ToolDefinition) bool { return d.Name == "spawn_swarm" }) {
			return fmt.Errorf("missing swarm in %v", q.Tools)
		}
		return batch(emit, call("fanout", "spawn_swarm", string(args)))
	}}
	var passports atomic.Int32
	ledger := quota.NewMemory()
	makeReplica := func(id string) *DynamicHarness {
		h, err := New(Config{Agents: catalog, Store: db, Durable: &manualSwarmRuns{db}, RuntimeID: id, MaxWorkers: 6, Artifacts: blob, Quota: ledger,
			ChildGrant: func(_ context.Context, from, to harness.Session, p HarnessProfile) (json.RawMessage, error) {
				if from.ID != parent.ID || to.AgentID != "researcher" || p.QuotaLimits.MaxRunTokens != 10000 {
					return nil, api.ErrForbidden
				}
				passports.Add(1)
				return nil, nil
			},
			Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(h.Close)
		return h
	}
	h := makeReplica("first")
	next := makeReplica("rescue")
	admission, root := telemetry.Start(ctx, "admit")
	_, err = h.SubmitRun(admission, owner, parent.ID, "question", TurnInput{Text: "research"})
	root.End()
	if err != nil {
		t.Fatal(err)
	}
	r := claimStepTest(t, db, "first")
	for range 8 {
		r, err = h.ExecuteRunStep(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		if r.Status != store.RunRunning {
			break
		}
	}
	if r.Status != store.RunWaitingSubagents || r.LeaseOwner != "" || !r.LeaseExpiresAt.IsZero() || passports.Load() != 5 {
		t.Fatalf("parent=%v grants=%d err=%v", r.Status, passports.Load(), r.LastError)
	}
	var wg sync.WaitGroup
	for range 5 {
		child := claimStepTest(t, db, "child")
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 8 {
				now, e := next.ExecuteRunStep(ctx, child)
				if e != nil {
					t.Error(e)
					return
				}
				child = now
				if child.Status == store.RunCompleted {
					return
				}
				if child.Status != store.RunRunning {
					t.Errorf("child %s %s", child.Status, child.LastError)
					return
				}
			}
			t.Error("child did not finish")
		}()
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	rescued := claimStepTest(t, db, "rescue")
	if rescued.ID != r.ID || rescued.LeaseEpoch <= r.LeaseEpoch {
		t.Fatalf("wrong claim: %+v", rescued)
	}
	for range 5 {
		rescued, err = next.ExecuteRunStep(ctx, rescued)
		if err != nil {
			t.Fatal(err)
		}
		if rescued.Status != store.RunRunning {
			break
		}
	}
	if rescued.Status != store.RunCompleted || !slices.Contains(rescued.TaintState.TaintSources, "spawn_swarm") || synthesized.Load() != 1 || children.Load() != 5 {
		t.Fatalf("status %s error %s synthesis %d children %d", rescued.Status, rescued.LastError, synthesized.Load(), children.Load())
	}
	verifyBarrierLinks(t, recorder.Ended(), root.SpanContext(), r.ID, 5)
	// Each direct child checkpoint contributes to the execution stage, even
	// when the specialist performs no nested tool calls.
	w := httptest.NewRecorder()
	telemetry.MetricsHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	const key = "lamp_turn_stage_duration_ms_count{agent_id=\"researcher\",stage=\"6_tool_and_subagent_exec\"} "
	_, tail, ok := strings.Cut(w.Body.String(), key)
	count, _, _ := strings.Cut(tail, "\n")
	if n, err := strconv.Atoi(count); !ok || err != nil || n < 5 {
		t.Fatalf("missing specialist stage samples %q", count)
	}
}

func TestSwarmAbandonedReservationReconcilesAcrossReplicas(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	owner := api.Scope{TenantID: "tenant", UserID: "owner"}
	dot, session, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	r, err := db.CreateRun(ctx, store.Run{ID: uuid(), Owner: owner, DotID: dot.ID, SessionID: session.ID, Input: json.RawMessage(`{"text":"fanout"}`)})
	if err != nil {
		t.Fatal(err)
	}
	claim := claimStepTest(t, db, "crashed")
	group := uuid()
	billing := quota.Scope{Tenant: owner.TenantID, User: owner.UserID, Agent: session.AgentID, Run: r.ID, CreatedAt: r.CreatedAt}
	allocations := []quota.Allocation{{Run: uuid(), Agent: "specialist", Tokens: 100}}
	payload, err := json.Marshal(swarmBudget{billing, allocations})
	if err != nil {
		t.Fatal(err)
	}
	ledger := quota.NewMemory()
	limits := quota.Limits{MaxRunTokens: 100, AppDailyTokens: 100}
	if err = db.RecordSwarmBudget(ctx, claim, group, payload); err != nil {
		t.Fatal(err)
	}
	if err = ledger.ReserveSwarm(ctx, billing, limits, group, allocations); err != nil {
		t.Fatal(err)
	}
	// Worker disappears before StartSwarm. Cancellation fences that worker and
	// persists the compensation. Either of the replicas can consume it.
	if _, err = db.CancelRun(ctx, owner, r.ID); err != nil {
		t.Fatal(err)
	}
	fresh := billing
	fresh.Run = uuid()
	charge := quota.Charge{Operation: "next-run", Prompt: 99, Output: 1}
	if _, e := ledger.Reserve(ctx, fresh, limits, charge); !errors.Is(e, api.ErrQuotaExceeded) {
		t.Fatal("expected outstanding app hold", e)
	}
	h := DynamicHarness{cfg: Config{Logger: slog.Default()}}
	work, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { stop(); wg.Wait() }()
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); h.runSwarmAccounting(work, db, ledger) }()
	}
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if _, e := ledger.Reserve(ctx, fresh, limits, charge); e == nil {
			break
		} else if !errors.Is(e, api.ErrQuotaExceeded) {
			t.Fatal(e)
		}
		select {
		case <-deadline.C:
			t.Fatal("uncommitted group hold survived cancellation")
		case <-tick.C:
		}
	}
	if e := ledger.ReserveSwarm(ctx, billing, limits, group, allocations); !errors.Is(e, api.ErrConflict) {
		t.Fatal("delayed crashed worker acquired a new hold", e)
	}
}
