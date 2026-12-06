package scheduler

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	flow "github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestBrowserEvolutionFencedEvidenceAndRecovery(t *testing.T) {
	db, caller, _ := fixture(t)
	ctx := t.Context()
	repo := store.NewPostgres(db)
	const agent = "report-assistant"
	digest := "sha256:" + strings.Repeat("a", 64)
	_, err := repo.AgentRegistry().Create(ctx, caller.Owner,
		registry.Definition{ID: agent, Archetype: registry.Companion, Visibility: registry.Public},
		registry.Version{SystemPrompt: "Build reports.", SandboxPolicy: registry.PersonalComputer,
			MountedSkills: []registry.MountedSkill{{SkillName: "reports", BundleDigest: digest}}})
	if err != nil {
		t.Fatal(err)
	}
	enable := func(target string) {
		t.Helper()
		_, err := db.ExecContext(ctx, `UPDATE agent_definitions SET evolution_policy=jsonb_build_object(
			'enabled',true,'mode','SUGGEST_ONLY','allowed_targets',jsonb_build_array($2::text),'signal_threshold',32) WHERE id=$1`, agent, target)
		if err != nil {
			t.Fatal(err)
		}
	}
	enable("SKILL_CRYSTALLIZATION")
	origins := make(map[string]uint64)
	begin := func(owner api.Scope) store.Run {
		t.Helper()
		room, err := repo.OpenAgentSession(ctx, owner, agent, "Reports")
		if err != nil {
			t.Fatal(err)
		}
		r, err := repo.CreateRun(ctx, store.Run{Owner: owner, SessionID: room.ID, Input: json.RawMessage(`{}`)})
		if err != nil {
			t.Fatal(err)
		}
		claim, err := repo.ClaimRun(ctx, "first", time.Minute)
		if err != nil || claim == nil || claim.ID != r.ID {
			t.Fatalf("claim failed: %v", err)
		}
		origins[r.ID] = room.LastSeq + 1
		started, err := repo.CommitRunStep(ctx, *claim, store.RunStep{Status: store.RunRunning, ExpectedHead: room.LastSeq,
			Events: []harness.SessionEvent{{ID: r.ID, Role: api.User, Modality: api.Text, Text: "Build a report."}}})
		if err != nil {
			t.Fatal(err)
		}
		return started
	}
	trace := func(r store.Run, i int) flow.BrowserActionTrace {
		op := fmt.Sprintf("action-%d", i)
		return flow.BrowserActionTrace{RunID: r.ID, SessionID: r.SessionID, OperationID: op, Step: i, Success: true,
			TraceID: flow.TraceID(r.ID, r.SessionID, agent, 1, op), Action: "click", TargetDomain: "reports.example.com",
			Selector: flow.SelectorBundle{Role: "button", Name: "Report"}, PostCondition: flow.PostCondition{Status: 200}}
	}
	commit := func(r store.Run, step store.RunStep) store.Run {
		t.Helper()
		step.BrowserAgentVersion = 1
		step.Checkpoint = json.RawMessage(fmt.Sprintf(`{"agent_version":1,"OriginSeq":%d,"ModelStep":5}`, origins[r.ID]))
		next, err := repo.CommitRunStep(ctx, r, step)
		if err != nil {
			t.Fatalf("commit failed: %v", err)
		}
		return next
	}
	p := Pulse{DB: db, BatchSize: 16}
	tick := func() {
		t.Helper()
		if _, err := p.Tick(ctx); err != nil {
			t.Error(err)
		}
	}
	counts := func(run string, traces, receipts, signals, campaigns int) {
		t.Helper()
		var a, b, c, d int
		err := db.QueryRowContext(ctx, `SELECT
			(SELECT count(*) FROM browser_action_traces WHERE run_id=$1),
			(SELECT count(*) FROM browser_workflow_receipts WHERE run_id=$1),
			(SELECT count(*) FROM friction_signals WHERE run_id=$1),
			(SELECT count(DISTINCT campaign_id) FROM friction_signals WHERE run_id=$1)`, run).Scan(&a, &b, &c, &d)
		if err != nil || a != traces || b != receipts || c != signals || d != campaigns {
			t.Fatalf("got traces/receipts/signals/campaigns %d/%d/%d/%d, want %d/%d/%d/%d: %v", a, b, c, d, traces, receipts, signals, campaigns, err)
		}
	}
	// A recorder may number only successfully journaled entries. Even a
	// contiguous sequence of four is unusable after one unrecorded action.
	for _, gap := range []string{"middle", "last", "unconfirmed"} {
		r := begin(caller.Owner)
		prefix := []flow.BrowserActionTrace{trace(r, 1), trace(r, 2)}
		suffix := []flow.BrowserActionTrace{trace(r, 3), trace(r, 4)}
		receipts := 0
		if gap == "unconfirmed" {
			receipts++
			r = commit(r, store.RunStep{Status: store.RunRunning, WorkflowReceipts: []flow.Receipt{{
				OperationID: "uncertain", Digest: digest, Outcome: flow.DOMDriftFallback, CompletedSteps: 2, FailedStep: 3,
				ActionUnconfirmed: true, Trace: prefix,
			}}})
		} else {
			if gap == "last" {
				prefix, suffix = append(prefix, suffix...), nil
			}
			r = commit(r, store.RunStep{Status: store.RunRunning, BrowserActions: prefix})
			r = commit(r, store.RunStep{Status: store.RunRunning, BrowserTraceIncomplete: true})
		}
		if err := repo.ReleaseRunLease(ctx, r); err != nil {
			t.Fatal(err)
		}
		rescued, err := repo.ClaimRun(ctx, "rescue-incomplete", time.Minute)
		if err != nil || rescued == nil || rescued.ID != r.ID {
			t.Fatal("recover partial episode", err)
		}
		commit(*rescued, store.RunStep{Status: store.RunCompleted, BrowserActions: suffix})
		tick()
		var incomplete bool
		if err := db.QueryRowContext(ctx, `SELECT browser_trace_incomplete FROM agent_runs WHERE id=$1`, r.ID).Scan(&incomplete); err != nil || !incomplete {
			t.Fatalf("lost %s gap after takeover: %v", gap, err)
		}
		counts(r.ID, 4, receipts, 0, 0)
	}
	r := begin(caller.Owner)
	actions := []flow.BrowserActionTrace{trace(r, 1), trace(r, 2), trace(r, 3), trace(r, 4)}
	bad := trace(r, 5)
	bad.SessionID = r.ID
	if _, err := repo.CommitRunStep(ctx, r, store.RunStep{Status: store.RunRunning, BrowserAgentVersion: 1, BrowserActions: append(actions, bad)}); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("accepted misbound evidence: %v", err)
	}
	counts(r.ID, 0, 0, 0, 0)
	r = commit(r, store.RunStep{Status: store.RunRunning, BrowserActions: actions})
	conflict := actions[0]
	conflict.Selector.Name = "Changed"
	if _, err := repo.CommitRunStep(ctx, r, store.RunStep{Status: store.RunRunning, BrowserAgentVersion: 1, BrowserActions: []flow.BrowserActionTrace{conflict}}); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("accepted conflicting trace under the same operation: %v", err)
	}
	if err := repo.ReleaseRunLease(ctx, r); err != nil {
		t.Fatal(err)
	}
	rescued, err := repo.ClaimRun(ctx, "second", time.Minute)
	if err != nil || rescued == nil || rescued.ID != r.ID {
		t.Fatal("lease takeover", err)
	}
	if _, err := repo.CommitRunStep(ctx, r, store.RunStep{Status: store.RunRunning, BrowserAgentVersion: 1, BrowserActions: []flow.BrowserActionTrace{trace(r, 5)}}); !errors.Is(err, store.ErrStaleLeaseFence) {
		t.Fatalf("accepted stale worker: %v", err)
	}
	commit(*rescued, store.RunStep{Status: store.RunCompleted, BrowserActions: actions})
	tick()
	counts(r.ID, 4, 0, 1, 1)
	var kind string
	var friction bool
	if err := db.QueryRowContext(ctx, `SELECT f.kind,o.had_friction FROM friction_signals f JOIN evolution_run_outcomes o USING(run_id) WHERE f.run_id=$1`, r.ID).Scan(&kind, &friction); err != nil || kind != "BROWSER_WORKFLOW_READY" || friction {
		t.Fatal("positive episode counted as friction", kind, friction, err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE evolution_campaigns SET status='REJECTED' WHERE agent_id=$1`, agent); err != nil {
		t.Fatal(err)
	}

	r = begin(caller.Owner)
	fast := flow.Receipt{OperationID: "fast-attempt", Digest: digest, Outcome: flow.FastSuccess, CompletedSteps: 4, CurrentURL: "https://reports.example.com/"}
	unmounted := fast
	unmounted.Digest = "sha256:" + strings.Repeat("b", 64)
	if _, err := repo.CommitRunStep(ctx, r, store.RunStep{Status: store.RunRunning, BrowserAgentVersion: 1, WorkflowReceipts: []flow.Receipt{unmounted}}); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("accepted unmounted workflow: %v", err)
	}
	r = commit(r, store.RunStep{Status: store.RunRunning, WorkflowReceipts: []flow.Receipt{fast}})
	changed := fast
	changed.CompletedSteps++
	if _, err := repo.CommitRunStep(ctx, r, store.RunStep{Status: store.RunRunning, BrowserAgentVersion: 1, WorkflowReceipts: []flow.Receipt{changed}}); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("conflicting workflow receipt: %v", err)
	}
	commit(r, store.RunStep{Status: store.RunCompleted, WorkflowReceipts: []flow.Receipt{fast}})
	tick()
	counts(r.ID, 0, 1, 0, 0)
	var private bool
	if err := db.QueryRowContext(ctx, `SELECT receipt ?| array['current_url','screenshot_path','dom_hint','trace'] FROM browser_workflow_receipts WHERE run_id=$1`, r.ID).Scan(&private); err != nil || private {
		t.Fatal("statistics retained private state", err)
	}

	r = begin(caller.Owner)
	receipt := flow.Receipt{OperationID: "replay-1", Digest: digest, Outcome: flow.DOMDriftFallback, CompletedSteps: 2, FailedStep: 3,
		CurrentURL: "https://reports.example.com/", Trace: []flow.BrowserActionTrace{trace(r, 1), trace(r, 2)}}
	drift := store.RunStep{Status: store.RunRunning, WorkflowReceipts: []flow.Receipt{receipt}}
	r = commit(r, drift)
	tick()
	counts(r.ID, 2, 1, 0, 0)
	reordered := receipt
	reordered.Trace = []flow.BrowserActionTrace{trace(r, 2), trace(r, 1)}
	if _, err := repo.CommitRunStep(ctx, r, store.RunStep{Status: store.RunRunning, BrowserAgentVersion: 1, WorkflowReceipts: []flow.Receipt{reordered}}); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("accepted changed workflow prefix: %v", err)
	}
	r = commit(r, drift)
	commit(r, store.RunStep{Status: store.RunCompleted, BrowserActions: []flow.BrowserActionTrace{trace(r, 3), trace(r, 4)}})
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); tick() }()
	}
	wg.Wait()
	tick()
	counts(r.ID, 4, 1, 1, 1)
	var repaired bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM friction_signals f JOIN evolution_campaigns c ON c.id=f.campaign_id
		WHERE f.kind='CRYSTALLIZED_SKILL_DRIFT' AND f.run_id=$1 AND f.recovery_run_id=$1 AND f.broken_skill_digest=$2 AND f.failed_step=3
		AND c.agent_id=$3 AND c.status='QUEUED' AND c.operation_id LIKE 'EVOLUTION_CYCLE.%')`, r.ID, digest, agent).Scan(&repaired); err != nil || !repaired {
		t.Fatal("missing bound drift repair", err)
	}
	// Let another episode finish while repair is queued, then withdraw skill
	// consent before either a scheduler or the creator can claim the signal.
	r = begin(caller.Owner)
	commit(r, store.RunStep{Status: store.RunCompleted, BrowserActions: []flow.BrowserActionTrace{trace(r, 1), trace(r, 2), trace(r, 3), trace(r, 4)}})
	tick()
	counts(r.ID, 4, 0, 1, 0)
	enable("PROMPT")
	if _, err := db.ExecContext(ctx, `UPDATE agent_definitions SET evolution_policy=jsonb_set(evolution_policy,'{signal_threshold}','1') WHERE id=$1`, agent); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE evolution_campaigns SET status='REJECTED' WHERE agent_id=$1`, agent); err != nil {
		t.Fatal(err)
	}
	tick()
	var active int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM evolution_campaigns WHERE agent_id=$1 AND status='QUEUED'`, agent).Scan(&active); err != nil || active != 0 {
		t.Fatal("revoked signal triggered campaign", active, err)
	}
	var manual bool
	if err := db.QueryRowContext(ctx, `SELECT lamp_enqueue_evolution_cycle(id,owner_user_id,$2,'manual-prompt',false) IS NOT NULL
		FROM agent_definitions WHERE id=$1`, agent, caller.Owner.TenantID).Scan(&manual); err != nil || !manual {
		t.Fatal("manual campaign", err)
	}
	counts(r.ID, 4, 0, 1, 0)
	// A full page of now-ineligible signals cannot starve an ordinary one
	// behind it. Both scheduling and admission must filter before LIMIT 64.
	if _, err := db.ExecContext(ctx, `UPDATE evolution_campaigns SET status='REJECTED' WHERE agent_id=$1`, agent); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO friction_signals(id,user_id,agent_id,agent_version,session_id,run_id,kind,created_at)
		SELECT 'backlog-'||n,f.user_id,f.agent_id,f.agent_version,f.session_id,f.run_id,
		CASE WHEN n=65 THEN 'USER_STEER_CORRECTION' ELSE 'BROWSER_WORKFLOW_READY' END,f.created_at+n*interval '1 millisecond'
		FROM friction_signals f CROSS JOIN generate_series(1,65) n WHERE f.run_id=$1`, r.ID); err != nil {
		t.Fatal(err)
	}
	tick()
	var selected string
	if err := db.QueryRowContext(ctx, `SELECT string_agg(id,',') FROM friction_signals WHERE run_id=$1 AND campaign_id IS NOT NULL`, r.ID).Scan(&selected); err != nil || selected != "backlog-65" {
		t.Fatal("revoked signals blocked or joined the ordinary campaign", selected, err)
	}
	enable("SKILL_CRYSTALLIZATION")
	peer := api.Scope{TenantID: caller.Owner.TenantID, UserID: "peer"}
	if _, _, err := repo.EnsureDot(ctx, peer); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.AgentRegistry().Install(ctx, peer, agent, registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, owner := range []api.Scope{peer, caller.Owner} {
		if owner == caller.Owner {
			enable("PROMPT")
		}
		r = begin(owner)
		commit(r, store.RunStep{Status: store.RunCompleted, BrowserActions: []flow.BrowserActionTrace{trace(r, 1)}})
		tick()
		counts(r.ID, 0, 0, 0, 0)
	}
}
