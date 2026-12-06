package browserflowtest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	flow "github.com/lamp-agent/lampos/api/browserflow"
	ev "github.com/lamp-agent/lampos/api/evolution"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/evolution/crystallizer"
	"github.com/lamp-agent/lampos/evolution/miner"
	"github.com/lamp-agent/lampos/evolution/storage"
	"github.com/lamp-agent/lampos/evolution/workflow"
	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/scheduler"
)

const agent = "quarterly-reports"

func containsPrivateValue(b []byte) bool {
	raw := string(b)
	for _, marker := range []string{"fixture-session", "fixture-bearer", "fixture-csrf", "fixture-value", "2026-Q", "2027-Q"} {
		if strings.Contains(raw, marker) {
			return true
		}
	}
	return false
}

type architect struct {
	providers.Loopback
	repair bool
}

func (m architect) Complete(_ context.Context, q providers.ChatRequest) (providers.ChatResult, error) {
	b, _ := json.Marshal(q)
	if strings.Contains(string(b), "127.0.0.1") || containsPrivateValue(b) {
		return providers.ChatResult{}, errors.New("raw portal or owner information sent to architect")
	}
	body := `{"slots":[{"step":2,"name":"quarter","format":"quarter"}]}`
	if m.repair {
		body = `{"slots":[]}`
	}
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: body}}}, FinishReason: "stop"}, nil
}

func run(t *testing.T, db, locks *sql.DB, s harness.Session, d *desktop, model *planner) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	repo := store.NewPostgres(db)
	skillSource, err := skills.NewMemoryWithStore(ctx, nil, d, d.cas)
	check(t, err)
	h, err := engine.New(engine.Config{Agents: repo.AgentRegistry(), Store: repo, Admission: store.NewPostgresAdmission(locks),
		Durable: &manual{repo}, Skills: skillSource, Tools: d, RemoteTools: d, RuntimeID: "workflow", MaxWorkers: 1, Logger: slog.New(slog.DiscardHandler),
		Chat: func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
			if role != providers.DotChat {
				return nil, fmt.Errorf("unexpected model role %s", role)
			}
			return model, nil
		}})
	check(t, err)
	defer h.Close()
	r, err := h.SubmitRun(ctx, s.Owner, s.ID, rand.Text(), engine.TurnInput{Text: "Export report for " + model.quarter})
	check(t, err)
	claim := func() store.Run {
		t.Helper()
		c, err := repo.ClaimRun(ctx, "workflow", 2*time.Minute)
		if err != nil || c == nil || c.ID != r.ID {
			t.Fatalf("failed to claim submitted run: %v", err)
		}
		return *c
	}
	r = claim()
	for range 40 {
		r, err = h.ExecuteRunStep(ctx, r)
		if err != nil {
			t.Fatalf("step after %s: %v", model.last.Name, err)
		}
		switch r.Status {
		case store.RunRunning:
			continue
		case store.RunWaitingApproval:
			// Exercise real STRICT_HITL decisions, allowing only the exact expected
			// operation on this fixture. Never grant a blanket approval for a run.
			i := r.Interaction
			c := model.last
			if i == nil || i.ToolName != c.Name || i.CallID != c.ID || !store.SameToolArguments(i.ProposedArgs, json.RawMessage(c.Arguments)) {
				t.Fatal("unexpected approval request")
			}
			_, err = repo.DecideInteraction(ctx, s.Owner, r.ID, store.InteractionDecision{InteractionID: i.InteractionID, CallID: i.CallID, Decision: store.Approve})
			check(t, err)
			r = claim()
		case store.RunCompleted:
			history, err := repo.Recall(ctx, s.Owner, s.ID)
			check(t, err)
			if len(history.Events) == 0 {
				t.Fatal("missing completed answer")
			}
			answer := history.Events[len(history.Events)-1]
			if answer.Role != api.Assistant || answer.Text != "Report ready." {
				t.Fatal("workflow did not publish the completed answer")
			}
			pulse := scheduler.Pulse{DB: db, BatchSize: 16}
			_, err = pulse.Tick(ctx)
			check(t, err)
			return r.ID
		default:
			t.Fatalf("run %s after %s: %s", r.Status, model.last.Name, r.LastError)
		}
	}
	t.Fatal("browser workflow did not terminate")
	return ""
}

func compile(t *testing.T, db *sql.DB, d *desktop, s harness.Session, runID string, previous *crystallizer.Result) crystallizer.Result {
	t.Helper()
	ctx := t.Context()
	source := storage.NewPostgres(db)
	lease, err := source.Claim(ctx, "workflow-test", time.Minute)
	check(t, err)
	if lease == nil || lease.Owner != s.Owner || lease.Campaign.AgentID != s.AgentID {
		t.Fatal("no owner-scoped evolution campaign")
	}
	kind := ev.BrowserWorkflowReady
	if previous != nil {
		kind = ev.CrystallizedSkillDrift
	}
	idx := slices.IndexFunc(lease.Signals, func(f ev.Signal) bool { return f.RunID == runID && f.SessionID == s.ID && f.Kind == kind })
	if idx < 0 {
		t.Fatalf("missing %s signal for submitted run", kind)
	}
	signal := lease.Signals[idx]
	evidence, err := source.BrowserEvidence(ctx, *lease, signal.ID)
	check(t, err)
	q := evidence.Request
	if previous != nil {
		if evidence.BrokenDigest != previous.Digest || q.FailedStep != 3 || len(q.Steps) != 3 || q.Steps[0].Selector.ID != "prepare" {
			t.Fatalf("wrong drift evidence: failed step %d, suffix steps %d", q.FailedStep, len(q.Steps))
		}
	} else if len(q.Steps) != 5 || q.Steps[2].Selector.Name != "Export report" || q.Steps[2].Selector.TestID != "export-report" || q.Steps[2].Selector.ID != "export" {
		t.Fatalf("expected five semantic actions with ranked selectors, got %d", len(q.Steps))
	}
	guestTrace, err := d.guest.GetBrowserTrace(ctx, wire.DesktopRequest{SessionID: s.ID, AgentID: s.AgentID, AgentVersion: signal.AgentVersion, RunID: runID})
	check(t, err)
	for _, step := range q.Steps {
		if !slices.ContainsFunc(guestTrace, func(a flow.BrowserActionTrace) bool {
			return a.TraceID == step.TraceID && a.OperationID == step.OperationID && a.Success
		}) {
			t.Fatal("committed action missing in guest journal")
		}
	}
	encoded, err := json.Marshal(guestTrace)
	check(t, err)
	if containsPrivateValue(encoded) {
		t.Fatal("private header, query value or typed literal in trace")
	}
	confirm := q.Steps[len(q.Steps)-2]
	if !slices.ContainsFunc(confirm.CorrelatedNetworkCalls, func(n flow.NetworkCall) bool {
		return n.Method == "POST" && n.Status == 200 && n.ContentType == "text/plain" && strings.HasSuffix(n.URLTemplate, "/complete")
	}) {
		t.Fatalf("missing correlated POST, got %d observations", len(confirm.CorrelatedNetworkCalls))
	}
	compiler := crystallizer.BrowserTraceCrystallizer{Resolve: func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
		if role != providers.EvolutionArchitect {
			return nil, errors.New("expected evolution architect")
		}
		return architect{repair: previous != nil}, nil
	}}
	// Exercise the worker's harvest and proposal stages, including its lookup
	// of the old manifest by digest. The test never provides a suffix or a
	// prior manifest to the compiler.
	harvest := gateway.NewEvolutionHarvester(store.NewPostgres(db))
	lease.Cases, _, err = (miner.Miner{Harvest: harvest}).Mine(ctx, *lease)
	check(t, err)
	if len(lease.Cases) != 1 {
		t.Fatalf("expected one harvested owner episode, got %d", len(lease.Cases))
	}
	check(t, source.SaveEvidence(ctx, *lease, lease.Cases))
	proposals, err := (workflow.Stage{Source: source, Bundles: d.cas, Compiler: compiler, Harvest: harvest}).Propose(ctx, *lease)
	check(t, err)
	if len(proposals) != 1 || proposals[0].Browser == nil || proposals[0].Browser.SignalID != signal.ID || len(proposals[0].SkillDigests) != 1 {
		t.Fatal("expected one compiled proposal from the selected signal")
	}
	proposal := proposals[0]
	check(t, workflow.Validate(lease.Baseline, lease.Campaign.Policy, evidence, proposal))
	result := crystallizer.Result{Workflow: proposal.Browser.Manifest, Digest: proposal.SkillDigests[0]}
	m := result.Workflow
	if len(m.Steps) != 5 || len(m.SourceTraceIDs) != 5 || m.Steps[1].Parameter != "quarter" || !m.FallbackOnDrift {
		t.Fatal("bad compiled manifest")
	}
	if previous != nil && (previous.Digest == result.Digest || !slices.Equal(m.SourceTraceIDs[:2], previous.Workflow.SourceTraceIDs[:2]) || m.SourceTraceIDs[2] != q.Steps[0].TraceID || m.Steps[2].Selector.ID != "prepare") {
		t.Fatal("repair did not retain original prefix and replace the stale suffix")
	}
	return result
}

// Requires Linux guest privileges for the daemon, Chromium and PostgreSQL 17
// with vector. Only the loopback portal is reachable from the local fixture.
func TestBrowserWorkflowRecovery(t *testing.T) {
	bin, dsn := os.Getenv("LAMP_TEST_GUEST_CHROMIUM"), os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if bin == "" || dsn == "" || os.Geteuid() != 0 {
		t.Skip("requires isolated Linux root guest, LAMP_TEST_GUEST_CHROMIUM and LAMP_TEST_POSTGRES_DSN")
	}
	ctx := t.Context()
	db, locks := postgres(t, dsn)
	repo := store.NewPostgres(db)
	catalog := repo.AgentRegistry()
	seeds, err := registry.Builtins()
	check(t, err)
	check(t, catalog.Seed(ctx, seeds))
	owner := api.Scope{TenantID: "reports", UserID: "creator"}
	_, _, err = repo.EnsureDot(ctx, owner)
	check(t, err)
	v := registry.Version{SystemPrompt: "Export the requested report.", SandboxPolicy: registry.PersonalComputer, IFCPolicy: api.IFCStrictHITL,
		ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: append(slices.Clone(browserTools), "run_skill_script", "load_skills")}}
	_, err = catalog.Create(ctx, owner, registry.Definition{ID: agent, Visibility: registry.Private, Archetype: registry.Companion}, v)
	check(t, err)
	_, err = catalog.Install(ctx, owner, agent, registry.InstallOptions{})
	check(t, err)
	session, err := repo.OpenAgentSession(ctx, owner, agent, "Reports")
	check(t, err)
	source := storage.NewPostgres(db)
	_, err = source.ConfigurePolicy(ctx, owner, agent, ev.Policy{Enabled: true, Mode: ev.SuggestOnly, AllowedTargets: []string{ev.SkillCrystallization}, SignalThreshold: 32})
	check(t, err)
	var site portal
	address := site.start(t)
	guest, dir := client(t, chromium(t, bin))
	d := &desktop{guest: guest, cas: skillbundle.NewMemory()}
	seed := &planner{portal: address, quarter: "2026-Q3"}
	original := run(t, db, locks, session, d, seed)
	site.verify(t, 1, seed.quarter)
	if len(d.jobs) != 0 || !slices.Equal(d.actions, []string{"navigate", "type", "click", "click", "extract"}) {
		t.Fatalf("unexpected recording path: %v", d.actions)
	}
	first := compile(t, db, d, session, original, nil)
	publish := func(result crystallizer.Result) {
		t.Helper()
		v.MountedSkills = []registry.MountedSkill{{SkillName: result.Workflow.Name, BundleDigest: result.Digest}}
		_, err := catalog.Publish(ctx, owner, agent, v)
		check(t, err)
	}
	publish(first)
	replay := func(bundle crystallizer.Result, n int, quarter string, drift bool) string {
		t.Helper()
		d.jobs = nil
		d.actions = nil
		m := &planner{portal: address, quarter: quarter, skill: bundle.Workflow.Name}
		id := run(t, db, locks, session, d, m)
		site.verify(t, n, quarter)
		if len(d.jobs) != 1 || m.drift != drift {
			t.Fatalf("script jobs=%d drift=%t", len(d.jobs), m.drift)
		}
		job := d.jobs[0]
		if job.Workflow.Digest != bundle.Digest {
			t.Fatal("wrong executable digest")
		}
		var receipts, actions, replayed int
		check(t, db.QueryRowContext(ctx, `SELECT
		    (SELECT count(*) FROM browser_workflow_receipts WHERE run_id=$1 AND session_id=$2 AND agent_id=$3 AND skill_digest=$4 AND outcome=$5),
		    count(*),count(workflow_operation_id)
		    FROM browser_action_traces WHERE run_id=$1 AND session_id=$2 AND agent_id=$3`,
			id, session.ID, session.AgentID, bundle.Digest, job.Workflow.Outcome).Scan(&receipts, &actions, &replayed))
		// Successful deterministic replay needs only the compact receipt in
		// SQL. A drift must preserve the prefix and the live repair separately.
		if receipts != 1 || len(job.Workflow.Trace) != job.Workflow.CompletedSteps ||
			drift && (actions != 5 || replayed != 2) || !drift && (actions != 0 || replayed != 0) {
			t.Fatalf("unexpected committed evidence: receipts=%d actions=%d from replay=%d", receipts, actions, replayed)
		}
		file, err := os.Stat(filepath.Join(dir, strings.TrimPrefix(bundle.Digest, "sha256:"), flow.ScriptPath))
		check(t, err)
		if file.Mode().Perm() != 0555 {
			t.Fatalf("unsealed script mode: %v", file.Mode())
		}
		if drift {
			if *job.ExitCode != flow.ExitDOMDrift || job.Status != wire.JobFailed || job.Workflow.Outcome != flow.DOMDriftFallback || job.Workflow.CompletedSteps != 2 || job.Workflow.FailedStep != 3 ||
				!slices.Equal(d.actions, []string{"snapshot", "click", "click", "extract"}) {
				t.Fatalf("wrong drift state: code=%d actions=%v", *job.ExitCode, d.actions)
			}
		} else if *job.ExitCode != 0 || job.Status != wire.JobSucceeded || job.Workflow.Outcome != flow.FastSuccess || len(d.actions) != 0 || m.turns != 2 {
			t.Fatalf("wrong fast path: code=%d actions=%v model turns=%d", *job.ExitCode, d.actions, m.turns)
		} else {
			t.Logf("portal v%d fast_success: guest replay %d ms, 1 script call, 0 vision calls", n/2, job.Workflow.DurationMS)
		}
		return id
	}
	replay(first, 2, "2026-Q4", false)
	site.v2.Store(true)
	recovered := replay(first, 3, "2027-Q1", true)
	healed := compile(t, db, d, session, recovered, &first)
	publish(healed)
	replay(healed, 4, "2027-Q2", false)
}
