package evalhost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

var dispatchLimits = quota.Limits{
	MaxRunSteps: 12, MaxRunToolCalls: 6, MaxRunTokens: 96000, UserDailyTokens: 96000, MaxCompletionTokens: 1024,
}

// MaxRunSteps and MaxRunToolCalls normally cap individual runs. Charge every
// descendant to the same trial as well. The native ledger still reserves and
// settles child tokens. Count model holds, never label them as billed tokens.
type dispatchLedger struct {
	*quota.Memory
	mu                  sync.Mutex
	seen                map[[2]string]bool
	models, tools, held int64
}

func (b *dispatchLedger) Reserve(ctx context.Context, s quota.Scope, l quota.Limits, c quota.Charge) (quota.Reservation, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	k := [2]string{s.Run, c.Operation}
	if !b.seen[k] && ((c.Tool && b.tools >= dispatchLimits.MaxRunToolCalls) || (!c.Tool && b.models >= dispatchLimits.MaxRunSteps)) {
		return quota.Reservation{}, quota.ErrQuotaExceeded
	}
	r, err := b.Memory.Reserve(ctx, s, l, c)
	if err == nil && !b.seen[k] {
		b.seen[k] = true
		if c.Tool {
			b.tools++
		} else {
			b.models++
			b.held += c.Prompt + r.Output
		}
	}
	return r, err
}

type dispatchScore struct {
	Seed                                                      uint64
	Scenario                                                  string
	DAG                                                       bool
	Status                                                    store.RunStatus
	Success, AnswerOK, StateOK, PathOK                        bool
	Proof, ExpectedProof, Writes, RepeatedAttempts, PeakReads int
	ChildRuns, ModelCalls, ToolCalls, HeldTokens              int64
	LocalCalls, LocalInputTokens, LocalOutputTokens           int64
	ElapsedMS                                                 float64
}

// Link both waves to committed child runs and compare the complete upstream
// records actually observed in the synthesis model request to the source data.
// A failed stock reader must leave no downstream child at all.
func dispatchPath(ctx context.Context, db *store.Memory, parent store.Run, policy *dispatchPolicy, records map[string]dispatchRecord) bool {
	events, err := db.ListRunEvents(ctx, parent.Owner, parent.SessionID, 0, 100)
	if err != nil {
		return false
	}
	var waves []benchWave
	for _, e := range events {
		if e.RunID != parent.ID || e.Type != "swarm.updated" {
			continue
		}
		var w benchWave
		if json.Unmarshal(e.Data, &w) != nil || w.Group == "" {
			return false
		}
		if len(waves) == 0 || waves[len(waves)-1].Group != w.Group {
			if w.Status != "RUNNING" {
				return false
			}
			waves = append(waves, w)
		} else {
			waves[len(waves)-1] = w
		}
	}
	got := policy.synthesis.Load()
	if !policy.dag {
		return len(waves) == 0 && got == nil && parent.SubtreeUsage.ChildRuns == 0
	}
	failed := records["stock"].Failed
	wantChildren, wantWaves := 4, 2
	if failed {
		wantChildren, wantWaves = 3, 1
	}
	if len(waves) != wantWaves || len(waves[0].Members) != 3 || int(parent.SubtreeUsage.ChildRuns) != wantChildren {
		return false
	}
	if failed {
		if got != nil {
			return false
		}
	} else if got == nil || !reflect.DeepEqual(records, *got) || len(waves[1].Members) != 1 || waves[0].Call != waves[1].Call || waves[1].Members[0].Key != "merge" {
		return false
	}
	seen := map[string]bool{}
	for i, w := range waves {
		for _, m := range w.Members {
			child, err := db.GetRun(ctx, parent.Owner, m.RunID)
			status := store.RunCompleted
			if failed && m.Key == "stock" {
				status = store.RunFailed
			}
			if err != nil || seen[m.Key] || child.ParentRunID != parent.ID || child.ParentSessionID != parent.SessionID || child.SessionID != m.SessionID || child.Status != status || m.Status != status {
				return false
			}
			seen[m.Key] = true
			if i == 0 {
				row, ok := records[m.Key]
				var summary dispatchRecord
				if !ok || m.Agent != "reader" || status == store.RunCompleted && (json.Unmarshal([]byte(m.Summary), &summary) != nil || !reflect.DeepEqual(row, summary)) {
					return false
				}
			} else if m.Agent != "decider" {
				return false
			}
		}
	}
	return true
}

func runDispatch(t *testing.T, seed uint64, scenario string, dag bool, local providers.ChatProvider) dispatchScore {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	owner := api.Scope{TenantID: "bench", UserID: "dispatch"}
	db := store.NewMemory()
	if _, _, err := db.EnsureDot(ctx, owner); err != nil {
		t.Fatal(err)
	}
	catalog := db.AgentRegistry()
	install := func(id, kind string, v registry.Version) {
		if _, err := catalog.Create(ctx, owner, registry.Definition{ID: id, Visibility: registry.Private, Archetype: kind}, v); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.Install(ctx, owner, id, registry.InstallOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	root := registry.Version{SystemPrompt: dispatchInstructions, ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{dispatchRead, dispatchWrite}}}
	if dag {
		install("reader", registry.TaskSpecialist, registry.Version{SystemPrompt: "Read and return one JSON source record.", ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{dispatchRead}}})
		install("decider", registry.TaskSpecialist, registry.Version{SystemPrompt: dispatchInstructions})
		root.ToolPolicy.AlwaysLoadedTools = append(root.ToolPolicy.AlwaysLoadedTools, "spawn_swarm")
		root.HandoffAgentIDs = []string{"reader", "decider"}
	}
	install("fulfillment", registry.Companion, root)
	sess, err := db.OpenAgentSession(ctx, owner, "fulfillment", "trial")
	if err != nil {
		t.Fatal(err)
	}
	records, want := dispatchData(seed, scenario)
	tools := &dispatchTools{owner: owner, records: records, stock: maps.Clone(records["stock"].Stock), reads: map[string]int{}}
	policy := &dispatchPolicy{dag: dag, local: local}
	budget := &dispatchLedger{Memory: quota.NewMemory(), seen: map[[2]string]bool{}}
	p := engine.DefaultPrimaryProfile()
	p.MaxSteps, p.MaxToolConcurrency = int(dispatchLimits.MaxRunSteps), 3
	h, err := engine.New(engine.Config{
		Store: db, Durable: db, Agents: catalog, Artifacts: artifacts.NewMemoryWithSessions(db), Tools: tools,
		Quota: budget, QuotaLimits: dispatchLimits, Primary: p, MaxWorkers: 5,
		RunPollInterval: 5 * time.Millisecond, RuntimeID: "bench-dispatch", Logger: slog.New(slog.DiscardHandler),
		SpeculationAllowed: func() bool { return true },
		ChildGrant: func(context.Context, harness.Session, harness.Session, engine.HarnessProfile) (json.RawMessage, error) {
			return nil, nil
		},
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return evalModelScript{stream: policy.stream}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	run, err := h.SubmitRun(ctx, owner, sess.ID, "dispatch-trial", engine.TurnInput{Text: dispatchJSON(dispatchQuery{Order: records["order"].Order})})
running:
	for err == nil {
		switch run.Status {
		case store.RunWaitingApproval:
			// The fixture only mutates an isolated in-process register.
			if run.Interaction == nil || run.Interaction.ToolName != dispatchWrite {
				err = errors.New("unexpected approval")
				break
			}
			_, err = db.DecideInteraction(ctx, owner, run.ID, store.InteractionDecision{InteractionID: run.Interaction.InteractionID, CallID: run.Interaction.CallID, Decision: store.Approve})
			if err == nil {
				h.NotifyRunReady(ctx, owner)
			}
		case store.RunQueued, store.RunRunning, store.RunWaitingSubagents:
		default:
			break running
		}
		if err == nil {
			select {
			case <-ctx.Done():
				err = ctx.Err()
			case <-time.After(time.Millisecond):
				run, err = db.GetRun(ctx, owner, run.ID)
			}
		}
	}
	elapsed := time.Since(start)
	h.Close()
	if err != nil {
		t.Fatalf("dispatch status=%s: %v", run.Status, err)
	}
	history, err := db.History(ctx, owner, sess.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var got dispatchAnswer
	if len(history) > 0 && history[len(history)-1].Role == api.Assistant {
		_ = json.Unmarshal([]byte(history[len(history)-1].Text), &got)
	}
	score := dispatchScore{
		Seed: seed, Scenario: scenario, DAG: dag, Status: run.Status, ElapsedMS: float64(elapsed.Microseconds()) / 1000,
		ChildRuns: int64(run.SubtreeUsage.ChildRuns), ModelCalls: policy.calls.Load(), ToolCalls: budget.tools, HeldTokens: budget.held,
		LocalCalls: policy.localCalls.Load(), LocalInputTokens: policy.localInput.Load(), LocalOutputTokens: policy.localOutput.Load(),
		PeakReads: tools.peak, Writes: len(tools.writes), RepeatedAttempts: max(0, tools.attempts-1), ExpectedProof: len(want.Proof),
		AnswerOK: reflect.DeepEqual(got, want), StateOK: tools.matchesState(run.ID, want),
		PathOK: dispatchPath(ctx, db, run, policy, records)}
	for source, id := range want.Proof {
		if got.Proof[source] == id {
			score.Proof++
		}
	}
	score.Success = run.Status == store.RunCompleted && score.StateOK && score.PathOK && score.AnswerOK &&
		maps.Equal(tools.reads, map[string]int{"order": 1, "stock": 1, "routes": 1}) && score.ModelCalls == budget.models &&
		int64(run.SubtreeUsage.ToolCalls) == budget.tools && (local == nil || score.LocalCalls == 1)
	return score
}

func compareDispatch(t *testing.T, local providers.ChatProvider) {
	seed := uint64(1703)
	if s := os.Getenv("LAMP_DISPATCH_SEED"); s != "" {
		var err error
		if seed, err = strconv.ParseUint(s, 10, 64); err != nil {
			t.Fatal(err)
		}
	}
	for i, scenario := range []string{"dispatch", "hold", "missing", "failed"} {
		for _, dag := range []bool{i%2 == 1, i%2 == 0} {
			t.Run(fmt.Sprintf("%s/dag=%t", scenario, dag), func(t *testing.T) {
				score := runDispatch(t, seed, scenario, dag, local)
				t.Logf("dispatch_score=%s", dispatchJSON(score))
				if !score.Success {
					t.Error("failed dispatch comparison")
				}
			})
		}
	}
}

func TestDispatchComparison(t *testing.T) { compareDispatch(t, nil) }

func TestDispatchSharedBudget(t *testing.T) {
	ledger := &dispatchLedger{Memory: quota.NewMemory(), seen: map[[2]string]bool{}}
	scope := quota.Scope{Tenant: "tenant", User: "user", Agent: "reader", CreatedAt: time.Now()}
	for _, isTool := range []bool{true, false} {
		limit := dispatchLimits.MaxRunSteps
		charge := quota.Charge{Operation: "step", Prompt: 1, Output: 1}
		if isTool {
			limit = dispatchLimits.MaxRunToolCalls
			charge = quota.Charge{Operation: "tool", Tool: true}
		}
		for i := int64(0); i < limit; i++ {
			scope.Run = fmt.Sprintf("run-%d", i)
			if _, err := ledger.Reserve(t.Context(), scope, dispatchLimits, charge); err != nil {
				t.Fatal(err)
			}
		}
		// Reattaching to the same operation is free, creating a new run is not.
		if _, err := ledger.Reserve(t.Context(), scope, dispatchLimits, charge); err != nil {
			t.Fatal(err)
		}
		scope.Run = "extra"
		if _, err := ledger.Reserve(t.Context(), scope, dispatchLimits, charge); !errors.Is(err, quota.ErrQuotaExceeded) {
			t.Fatal("trial budget not enforced")
		}
	}
}

// Exercise the optional adapter without loading a model. Compare the actual
// requests on the wire and deliberately give one run an incorrect citation.
func TestDispatchLocalPacketParity(t *testing.T) {
	packets := make(chan string, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Messages  []struct{ Content string }
			MaxTokens int64 `json:"max_completion_tokens"`
		}
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "" || json.NewDecoder(r.Body).Decode(&request) != nil ||
			request.MaxTokens != dispatchLimits.MaxCompletionTokens || len(request.Messages) != 2 || request.Messages[0].Content != dispatchInstructions {
			http.Error(w, "invalid request", 400)
			return
		}
		var packet struct {
			Order   string
			Records map[string]dispatchRecord
		}
		raw := request.Messages[1].Content
		if json.Unmarshal([]byte(raw), &packet) != nil {
			http.Error(w, "bad packet", 400)
			return
		}
		answer := deriveDispatch(packet.Order, packet.Records)
		if len(packets) == 2 {
			answer.Proof["stock"] = "unrelated"
		}
		select {
		case packets <- raw:
		default:
			http.Error(w, "extra call", 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":%s}}],"usage":{"prompt_tokens":196,"completion_tokens":62,"total_tokens":258}}`, dispatchJSON(dispatchJSON(answer)))
	}))
	defer server.Close()
	local := localTrialProvider(t, server.URL+"/v1", "test")
	for i, dag := range []bool{false, true, false} {
		s := runDispatch(t, 91, "dispatch", dag, local)
		wantValid, wantProof := true, 3
		if i == 2 {
			wantValid, wantProof = false, 2
		}
		if s.LocalCalls != 1 || s.LocalInputTokens != 196 || s.LocalOutputTokens != 62 || s.Writes != 1 || s.Success != wantValid || s.Proof != wantProof || s.StateOK != wantValid {
			t.Fatalf("unexpected local result %+v", s)
		}
	}
	if len(packets) != 3 || <-packets != <-packets {
		t.Fatal("unequal local decision inputs")
	}
}

func TestLocalDispatchComparison(t *testing.T) {
	if os.Getenv("LAMP_RUN_LOCAL_DISPATCH") != "1" {
		t.Skip("opt in with LAMP_RUN_LOCAL_DISPATCH=1")
	}
	compareDispatch(t, localTrialProvider(t, os.Getenv("LAMP_LOCAL_DISPATCH_URL"), os.Getenv("LAMP_LOCAL_DISPATCH_MODEL")))
}

func localTrialProvider(t *testing.T, base, model string) providers.ChatProvider {
	t.Helper()
	if base == "" {
		base = "http://127.0.0.1:11434/v1"
	}
	u, err := url.Parse(base)
	if err != nil || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
		t.Fatal("invalid local model URL")
	}
	addr, err := netip.ParseAddr(u.Hostname())
	if err != nil || !addr.IsLoopback() || addr.Zone() != "" {
		t.Fatal("require a loopback IP")
	}
	if model == "" {
		t.Fatal("set the local model for this test")
	}
	client := &http.Client{Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	t.Cleanup(client.CloseIdleConnections)
	// The opt-in loopback trial may share a single GPU with a desktop user.
	// Keep a fixed total budget and let the local server queue a cold request.
	local, err := providers.NewOpenAIHTTP(providers.Endpoint{
		Protocol: "openai-chat", BaseURL: base, Model: model, Timeout: 90 * time.Second,
		FirstTokenTimeout: 75 * time.Second, MaxConcurrency: 1,
		ReasoningEffort: os.Getenv("LAMP_LOCAL_TRIAL_REASONING_EFFORT"),
	}, client, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	return local
}
