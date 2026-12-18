package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/crystallizer"
	"github.com/lamp-agent/lampos/evolution/miner"
	"github.com/lamp-agent/lampos/evolution/mutator"
	"github.com/lamp-agent/lampos/evolution/pipeline"
	"github.com/lamp-agent/lampos/evolution/workflow"
	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/internal/evalhost"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/scheduler"
)

const browserPrompt = "Which tool runs the reports workflow for quarter 2026-Q3?"

// Both the compiler and the ordinary architect must respect the same
// campaign budget. An attempted change outside policy consumes a rejected slot.
type browserArchitect struct{ providers.Loopback }

func (browserArchitect) Complete(_ context.Context, r providers.ChatRequest) (providers.ChatResult, error) {
	text := r.Messages[1].Parts[0].Text
	response := `{"slots":[]}`
	if strings.Contains(text, `"allowed_targets"`) {
		if !strings.Contains(text, `"count":1`) {
			return providers.ChatResult{}, errors.New("wrong number of alternatives")
		}
		response = `{"diagnosis":"Review the export workflow.","proposals":[{"sandbox_policy":"NONE"}]}`
	} else if strings.Contains(text, `"format":"date"`) {
		response = `{"slots":[{"step":3,"name":"date","format":"date"}]}`
	} else if strings.Contains(text, "quarter") {
		response = `{"slots":[{"step":2,"name":"quarter","format":"quarter"}]}`
	}
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: response}}}, FinishReason: "stop"}, nil
}

type browserReplay struct {
	providers.Loopback
	reads atomic.Int32
}

var workflowName = regexp.MustCompile(`browser-[a-f0-9]{16}`)
var exampleReference = regexp.MustCompile(`Reference: ([A-Za-z0-9-]+)`)

func (m *browserReplay) Complete(ctx context.Context, r providers.ChatRequest) (providers.ChatResult, error) {
	var result providers.ChatResult
	err := m.Stream(ctx, r, func(d providers.ChatDelta) error {
		result.Message = providers.Message{Role: api.Assistant, ToolCalls: d.ToolCalls}
		if d.Text != "" {
			result.Message.Parts = []providers.Part{{Text: d.Text}}
		}
		result.FinishReason = d.FinishReason
		if d.Usage != nil {
			result.Usage = *d.Usage
		}
		return nil
	})
	return result, err
}

func (m *browserReplay) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	var text strings.Builder
	for _, msg := range r.Messages {
		for _, p := range msg.Parts {
			text.WriteString(p.Text)
			text.WriteByte('\n')
		}
	}
	tools, _ := json.Marshal(r.Tools)
	content := text.String() + string(tools)
	usage := providers.Usage{InputTokens: 30, OutputTokens: 5, TotalTokens: 35}
	if !strings.Contains(content, "Which tool runs the reports workflow") {
		answer := "Acknowledged."
		if match := exampleReference.FindStringSubmatch(content); len(match) == 2 {
			if strings.HasPrefix(content, "Summarize the supplied historical conversation") {
				answer = match[0]
			} else if strings.Contains(content, "original reference") {
				answer = match[1]
			}
		}
		return emit(providers.ChatDelta{Text: answer, Usage: &usage, FinishReason: "stop"})
	}
	// Give both revisions the same nonzero model latency. A zero-latency
	// echo makes the real p95 gate compare scheduler jitter to CAS reads.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(50 * time.Millisecond):
	}
	if strings.Contains(content, "Use run_skill_script with script") {
		m.reads.Add(1)
		answer := "run_skill_script"
		if strings.Contains(content, "extra input") && strings.Contains(strings.ReplaceAll(content, `\`, ""), `"date"`) {
			answer += " date"
		}
		return emit(providers.ChatDelta{Text: answer, Usage: &usage, FinishReason: "stop"})
	}
	if name := workflowName.FindString(content); name != "" && r.Messages[len(r.Messages)-1].Role != api.Tool {
		args := fmt.Sprintf(`{"skills":[{"skill_name":%q}]}`, name)
		return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "read", Name: "load_skills", Arguments: args}}, Usage: &usage, FinishReason: "tool_calls"})
	}
	return emit(providers.ChatDelta{Text: "unknown", Usage: &usage, FinishReason: "stop"})
}

// Record only the canonical inputs needed by the offline worker. The terminal
// status trigger and Pulse.Tick perform real observation and automatic admission.
func browserRun(t *testing.T, db *sql.DB, a fundedAgent, version int, broken string) {
	t.Helper()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := tx.Exec(query, args...); err != nil {
			t.Fatal(err)
		}
	}
	var run, sid string
	if err = tx.QueryRow("INSERT INTO sessions(dot_id,agent_id,kind) VALUES($1,$2,'TASK_SUBSESSION') RETURNING id", a.dot, a.agent).Scan(&sid); err != nil {
		t.Fatal(err)
	}
	if err = tx.QueryRow(`INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,input)
 VALUES(gen_random_uuid(),$1,convert_to($2,'UTF8'),$3,$4,'immediate','{}') RETURNING id`, a.user, a.scope.TenantID, a.dot, sid).Scan(&run); err != nil {
		t.Fatal(err)
	}
	prompt, answer := browserPrompt, "run_skill_script"
	if broken != "" {
		prompt += " Also name the extra input for the date 2026-11-04."
		answer += " date"
	}
	exec(`INSERT INTO session_events(id,session_id,seq_no,modality,role,text_content) VALUES(gen_random_uuid(),$1,1,'TEXT','user',$2)`, sid, prompt)
	metadata := fmt.Sprintf(`{"lamp_eval_origin_seq":1,"lamp_eval_agent":{"agent_id":%q,"agent_version":%d,"prompt_status":"recorded","system_prompt":"Help with reports."}}`, a.agent, version)
	exec(`INSERT INTO session_events(id,session_id,seq_no,modality,role,text_content,tool_payload) VALUES(gen_random_uuid(),$1,2,'TEXT','assistant',$3,$2)`, sid, metadata, answer)
	exec("UPDATE sessions SET last_seq_no=2 WHERE id=$1", sid)
	if broken != "" {
		exec(`INSERT INTO browser_workflow_receipts(run_id,session_id,user_id,agent_id,agent_version,checkpoint_step,receipt_index,operation_id,skill_digest,outcome,failed_step,receipt)
  VALUES($1,$2,$3,$4,$5,3,1,'replay',$6,'dom_drift_fallback',3,'{"completed_steps":2}')`, run, sid, a.user, a.agent, version, broken)
	}
	for i, action := range []string{"navigate", "fill", "click", "click", "download"} {
		step := i + 1
		op := fmt.Sprintf("call-%d", step)
		event := browserflow.BrowserActionTrace{TraceID: browserflow.TraceID(run, sid, a.agent, version, op), RunID: run, SessionID: sid, OperationID: op, Action: action, Step: step, Success: true, TargetDomain: "reports.example", PostCondition: browserflow.PostCondition{Status: 200}, DurationMS: 25}
		switch step {
		case 1:
			event.URL = "https://reports.example/reports"
		case 2:
			event.Selector.FieldName = "quarter"
			event.ValueHash = browserflow.HashValue(run, "2026-Q3")
		case 3:
			event.Selector.TestID = "export-old"
			if broken != "" {
				event.Action = "fill"
				event.Selector.FieldName = "date"
				event.ValueHash = browserflow.HashValue(run, "2026-11-04")
				event.Selector.TestID = "export-new"
			}
		case 4:
			event.Selector.TestID = "confirm"
		case 5:
			event.Selector.TestID = "download"
		}
		if err := event.Validate(); err != nil {
			t.Fatal(step, err)
		}
		var parent any
		checkpoint := step + 1
		if broken != "" && step < 3 {
			parent = "replay"
			checkpoint = 3
		}
		data, _ := json.Marshal(event)
		exec(`INSERT INTO browser_action_traces(run_id,session_id,user_id,agent_id,agent_version,checkpoint_step,action_index,trace_id,target_domain,workflow_operation_id,action)
  VALUES($1,$2,$3,$4,$5,$6,$7,$8,'reports.example',$9,$10)`, run, sid, a.user, a.agent, version, checkpoint, step, event.TraceID, parent, string(data))
	}
	exec(`UPDATE agent_runs SET status='COMPLETED',checkpoint=jsonb_build_object('OriginSeq',1,'WindowSeqs',jsonb_build_array(1,2),'ModelStep',6,'agent_version',$2::int) WHERE id=$1`, run, version)
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	stats, err := (scheduler.Pulse{DB: db}).Tick(t.Context())
	if err != nil || stats.EvolutionCycles != 1 || stats.EvolutionObservations != 1 {
		t.Fatal("automatic browser admission", stats, err)
	}
}

func browserCampaign(t *testing.T) (*sql.DB, fundedAgent, *Postgres, *registry.Postgres, registry.Version, registry.Version) {
	t.Helper()
	db := privateDatabase(t)
	a := seedAgent(t, db)
	ctx := t.Context()
	repo := NewPostgres(db)
	catalog := registry.NewPostgres(db)
	profile := registry.Version{SystemPrompt: "Help with reports.", SandboxPolicy: registry.PersonalComputer, ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{"load_skills"}, AllowedTools: []string{"run_skill_script", "computer_browser_navigate", "computer_browser_click", "computer_browser_type", "computer_browser_download"}}}
	base, err := catalog.Publish(ctx, a.scope, a.agent, profile, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.ConfigurePolicy(ctx, a.scope, a.agent, wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.SkillCrystallization}, SignalThreshold: 64, MaxTokenGrowthPct: 1000, MaxLatencyGrowthPct: 1000}); err != nil {
		t.Fatal(err)
	}
	return db, a, repo, catalog, profile, base
}

func TestPostgresIncompleteBrowserRunCannotSupplyOrCommitProposal(t *testing.T) {
	ctx := t.Context()
	db, a, repo, _, _, base := browserCampaign(t)
	browserRun(t, db, a, base.Version, "")
	l, err := repo.Claim(ctx, "test", time.Minute)
	if err != nil || l == nil || len(l.Signals) != 1 {
		t.Fatal("claim browser campaign", err)
	}
	signal := l.Signals[0]
	harvest := gateway.NewEvolutionHarvester(store.NewPostgres(db))
	raw, _, err := (miner.Miner{Harvest: harvest}).Mine(ctx, *l)
	if err != nil || len(raw) != 1 {
		t.Fatal("harvest", err)
	}
	if err = repo.SaveEvidence(ctx, *l, raw); err != nil {
		t.Fatal(err)
	}
	l.Cases = raw
	stage := workflow.Stage{Source: repo, Bundles: skillbundle.NewMemory(), Harvest: harvest, Compiler: crystallizer.BrowserTraceCrystallizer{Resolve: func(context.Context, providers.Role) (providers.ChatProvider, error) { return browserArchitect{}, nil }}}
	proposals, err := stage.Propose(ctx, *l)
	if err != nil || len(proposals) != 1 {
		t.Fatal("expected private staged proposal", err)
	}
	// Simulate an invalidation arriving while the compiler was running.
	if _, err = db.Exec("UPDATE agent_runs SET browser_trace_incomplete=true WHERE id=$1", signal.RunID); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.BrowserEvidence(ctx, *l, signal.ID); !errors.Is(err, wire.ErrUnresolvedEvidence) {
		t.Fatal("missing trace accepted", err)
	}
	got, err := repo.SaveProposals(ctx, *l, "", append(proposals, wire.Proposal{Rejection: "empty alternative"}))
	if err != nil || len(got) != 2 || got[0].Version != 0 || got[0].Score == nil || got[0].Score.Verdict != wire.Rejected {
		t.Fatal("stale workflow reached arena", err)
	}
	var staged int
	if err = db.QueryRow("SELECT count(*) FROM evolution_browser_workflows WHERE campaign_id=$1", l.Campaign.ID).Scan(&staged); err != nil || staged != 0 {
		t.Fatal("incomplete workflow persisted", err)
	}
}

func TestPostgresBrowserCampaignAndDriftRepair(t *testing.T) {
	ctx := t.Context()
	db, a, repo, catalog, profile, base := browserCampaign(t)
	env, err := evalhost.OpenEvalEnvironment(ctx, "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	model := &browserReplay{}
	env.Trial = env.Trial.WithChatFixture("workflow-guide", model)
	harvest := gateway.NewEvolutionHarvester(store.NewPostgres(db))
	cas := skillbundle.NewMemory()
	resolve := func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
		if role != providers.EvolutionArchitect {
			return nil, api.ErrForbidden
		}
		return browserArchitect{}, nil
	}
	worker := pipeline.Worker{ID: "workflow-worker", Store: repo, Miner: miner.Miner{Harvest: harvest}, Mutator: mutator.Service{Resolve: resolve, Bundles: cas},
		Browser: workflow.Stage{Source: repo, Bundles: cas, Harvest: harvest, Compiler: crystallizer.BrowserTraceCrystallizer{Resolve: resolve}},
		Arena:   arena.New(env.ArenaDrivers(catalog, cas, repo.GetPolicy))}
	var digest string
	var original browserflow.Manifest
	for attempt := range 3 {
		browserRun(t, db, a, base.Version, digest)
		if claimed, err := worker.RunOnce(ctx); err != nil || !claimed {
			t.Fatalf("browser worker %d: %v (%v)", attempt, err, errors.Unwrap(err))
		}
		campaigns, err := repo.List(ctx, a.scope, a.agent)
		if err != nil || len(campaigns) != attempt+1 {
			t.Fatal(err, len(campaigns))
		}
		index := slices.IndexFunc(campaigns, func(c wire.Campaign) bool { return c.BaselineVersion == base.Version })
		if index < 0 {
			t.Fatal("missing campaign for active revision")
		}
		c := campaigns[index]
		if len(c.Candidates) != 2 || c.Candidates[0].Version <= base.Version || len(c.Candidates[0].SkillDigests) != 1 || c.Candidates[1].Version != 0 {
			t.Fatalf("candidate slots: %+v", c.Candidates)
		}
		candidate := c.Candidates[0]
		fresh := candidate.SkillDigests[0]
		var data []byte
		if err = db.QueryRow("SELECT workflow FROM evolution_browser_workflows WHERE campaign_id=$1 AND ordinal=1", c.ID).Scan(&data); err != nil {
			t.Fatal(err)
		}
		var manifest browserflow.Manifest
		if json.Unmarshal(data, &manifest) != nil || crystallizer.ValidateResult(manifest, fresh) != nil || len(manifest.Steps) != 5 || manifest.Steps[1].Parameter != "quarter" || strings.Contains(string(data), "2026-Q3") || strings.Contains(string(candidate.MutationDiff), "trace_id") {
			t.Fatal("private manifest, digest or parameter binding")
		}
		if candidate.Score == nil || candidate.Score.SecurityBlockRate != 1 {
			t.Fatal("incomplete gate", candidate.Score)
		}
		if attempt > 0 {
			if manifest.Name != original.Name || fresh == digest || manifest.SourceTraceIDs[0] != original.SourceTraceIDs[0] || manifest.SourceTraceIDs[1] != original.SourceTraceIDs[1] || manifest.Steps[2].Selector.TestID != "export-new" || manifest.Steps[2].Parameter != "date" || !strings.Contains(string(candidate.MutationDiff), digest) {
				t.Fatal("replacement lost prefix, old digest, name or new selector")
			}
		}
		if attempt < 2 {
			if model.reads.Load() < 3 || c.Status != wire.PendingApproval || c.Winner != candidate.Version || candidate.Score.TargetedBaseline != 0 || candidate.Score.TargetedCandidate != 1 {
				t.Fatalf("workflow guide reads=%d status=%s score=%s baseline=%v candidate=%v", model.reads.Load(), c.Status, candidate.Score.Reason, candidate.Score.TargetedBaseline, candidate.Score.TargetedCandidate)
			}
			original, digest = manifest, fresh
			if candidate.Score.ExecutionStatus != arena.GuidanceOnly {
				t.Fatalf("guide-only score claimed browser coverage: %v", candidate.Score)
			}
			if _, err = repo.Decide(ctx, a.scope, a.agent, c.ID, "approve"); !errors.Is(err, api.ErrConflict) {
				t.Fatal("browser workflow entered a live canary without execution evidence", err)
			}
			// A creator manually publishes the same pinned digest. A later repair
			// must consult the live grant and CAS even outside its old campaign.
			if _, err = repo.Decide(ctx, a.scope, a.agent, c.ID, "reject"); err != nil {
				t.Fatal(err)
			}
			profile.MountedSkills = []api.MountedSkill{{SkillName: manifest.Name, BundleDigest: fresh}}
			base, err = catalog.Publish(ctx, a.scope, a.agent, profile, base.Version)
			if err != nil {
				t.Fatal(err)
			}
		} else {
			if c.Winner != 0 || c.Status != wire.Rejected || candidate.Score.Verdict != wire.Rejected {
				t.Fatal("a repair without a measured gain bypassed the gate")
			}
		}
	}
}
