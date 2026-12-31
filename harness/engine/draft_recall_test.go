package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
	"github.com/redis/go-redis/v9"
)

func TestDraftRecallInputAndScope(t *testing.T) {
	for _, pair := range [][2]string{
		{"the guide", "the guide?"},
		{"Where did Mei meet Eli?", "Where did Eli meet Mei?"},
		{"Where was our client meeting in Valencia?", "Where was our client meeting in Seville?"},
		{"帮我找一下上一次在杭州开会的记录", "帮我找一下上一次在杭州开会的记录附件"},
	} {
		hash := recallDigest("scope", pair[0])
		if hash == "" || hash != recallDigest("scope", pair[0]) || hash == recallDigest("scope", pair[1]) ||
			hash == recallDigest("other", pair[0]) {
			t.Fatal("cache identity must bind the complete query and scope")
		}
	}
	for _, text := range []string{"", "   ", "\xff", strings.Repeat("x", 8193)} {
		if recallDigest("scope", text) != "" {
			t.Fatal("an ineligible draft acquired a cache identity")
		}
	}
}

func TestDraftRecallBoundsAndExpiry(t *testing.T) {
	var c draftRecallCache
	defer c.clear()
	// All admissions deliberately share one deadline, even on a precision clock.
	expires := time.Now().Add(draftRecallTTL)
	for i := 0; i <= maxDraftRecalls; i++ {
		c.put(&draftRecall{Scope: fmt.Sprint(i), Expires: expires})
	}
	if c.get("0") != nil || c.get("1") == nil {
		t.Fatal("unbounded draft cache or wrong eviction order")
	}
	// Refreshing a scope gives it a new insertion order for equal deadlines.
	c.put(&draftRecall{Scope: "1", Expires: expires})
	c.put(&draftRecall{Scope: "earlier", Expires: expires.Add(-time.Second)})
	if c.get("1") == nil || c.get("2") != nil {
		t.Fatal("refresh lost its place among tied deadlines")
	}
	c.put(&draftRecall{Scope: "later", Expires: expires})
	if c.get("earlier") != nil || c.get("3") == nil {
		t.Fatal("insertion order overrode earliest expiry")
	}
	c.put(&draftRecall{Scope: "expiry", Expires: time.Now().Add(20 * time.Millisecond)})
	for deadline := time.Now().Add(time.Second); c.get("expiry") != nil && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	if c.get("expiry") != nil || draftRecallTTL != 30*time.Second {
		t.Fatal("abandoned draft was retained")
	}
}

type countedMemory struct {
	*store.Memory
	reads atomic.Int32
}

func (c *countedMemory) SearchAgent(ctx context.Context, owner api.Scope, dot, agent string, global bool, query string) ([]harness.Memory, error) {
	c.reads.Add(1)
	return c.Memory.SearchAgent(ctx, owner, dot, agent, global, query)
}

func TestDraftRecallFormalTurnAndScopedInvalidation(t *testing.T) {
	ctx := t.Context()
	repo := &countedMemory{Memory: store.NewMemory()}
	owner := api.Scope{TenantID: "draft", UserID: "alice"}
	_, s, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	fact := harness.Memory{ID: uuid(), DotID: s.DotID, Owner: owner, Scope: harness.UserGlobal, Fact: "notebook saved in Torino"}
	if err = repo.Put(ctx, fact); err != nil {
		t.Fatal(err)
	}
	var modelCalls int
	h, err := New(Config{Store: repo, Memory: repo, Agents: repo.AgentRegistry(), Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
			modelCalls++
			for _, msg := range req.Messages {
				for _, part := range msg.Parts {
					if strings.Contains(part.Text, fact.Fact) {
						return finish(emit)
					}
				}
			}
			t.Fatal("missing authorized fact in formal model input")
			return nil
		}}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	const draft = "review saved notebook details"
	foreign := api.Scope{TenantID: "other", UserID: owner.UserID}
	if ok, _ := h.PrewarmMemory(ctx, foreign, s.ID, draft); ok {
		t.Fatal("wrong tenant warmed session")
	}
	guest := api.WithInitiatingParticipant(ctx, api.Participant{ActorID: "guest", ActorType: "HUMAN", DisplayName: "Guest"})
	if ok, _ := h.PrewarmMemory(guest, owner, s.ID, draft); ok || repo.reads.Load() != 0 {
		t.Fatal("unapproved actor searched memory")
	}
	if ok, err := h.PrewarmMemory(ctx, owner, s.ID, draft); err != nil || !ok {
		t.Fatal("prewarm", ok, err)
	}
	reads := repo.reads.Load()
	current, err := repo.Get(ctx, owner, s.ID)
	if err != nil || reads == 0 || current.LastSeq != 0 || modelCalls != 0 {
		t.Fatal("prewarm wrote a turn or called a model", err)
	}
	p, err := h.ResolveExecutionSpec(ctx, s, RunOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	other := s
	other.ID = uuid()
	if h.lookupDraftRecall(ctx, other, p, draft) != nil || h.lookupDraftRecall(ctx, s, p, "unrelated calendar") != nil {
		t.Fatal("draft crossed a session or topic")
	}
	denied := p
	denied.ToolNames = []string{}
	if h.lookupDraftRecall(ctx, s, denied, draft) != nil {
		t.Fatal("narrowed tool grants ignored")
	}
	if err = h.RunTurn(ctx, owner, s.ID, TurnInput{Text: draft}, nil); err != nil || modelCalls != 1 || repo.reads.Load() != reads {
		t.Fatalf("formal turn missed prefetch, calls=%d reads=%d/%d err=%v", modelCalls, repo.reads.Load(), reads, err)
	}
	if err = h.RunTurn(ctx, owner, s.ID, TurnInput{Text: draft + " now"}, nil); err != nil || modelCalls != 2 || repo.reads.Load() <= reads {
		t.Fatalf("edited draft skipped the foreground search, calls=%d reads=%d/%d err=%v", modelCalls, repo.reads.Load(), reads, err)
	}
	fact.Fact = "notebook saved in Palermo"
	if err = repo.Put(ctx, fact); err != nil {
		t.Fatal(err)
	}
	if h.lookupDraftRecall(ctx, s, p, draft) != nil {
		t.Fatal("fact replacement did not invalidate prefetch")
	}
	rows, err := h.relevantMemory(ctx, s, p, []string{draft})
	if err != nil || !slices.Equal(rows.facts, []string{fact.Fact}) || repo.reads.Load() == reads {
		t.Fatal("read stale fact", rows, err)
	}
}

type rankedReader struct {
	memory.Postgres
	merged atomic.Int32
}

func (r *rankedReader) HybridSearch(ctx context.Context, s harness.Session, global bool, q memory.Query) ([]harness.Memory, error) {
	if q.LexicalIDs != nil {
		r.merged.Add(1)
	}
	return r.Postgres.HybridSearch(ctx, s, global, q)
}

type draftEmbedding struct{ calls atomic.Int32 }

func (m *draftEmbedding) Embed(context.Context, []string) ([][]float32, providers.Usage, error) {
	m.calls.Add(1)
	return [][]float32{{1, 0}}, providers.Usage{}, nil
}

func TestDraftRecallPostgresValkeyAcrossReplicas(t *testing.T) {
	dsn, addr := os.Getenv("LAMP_TEST_POSTGRES_DSN"), os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if dsn == "" || addr == "" {
		t.Skip("PostgreSQL and Valkey fixtures required")
	}
	ctx := t.Context()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal("open test database")
	}
	defer db.Close()
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	dbRepo := store.NewPostgres(db)
	repo, err := store.NewCached(dbRepo, store.NewRedisCache(client), store.CacheOptions{})
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: uuid(), UserID: "owner"}
	_, s, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	fact := harness.Memory{ID: uuid(), DotID: s.DotID, Owner: owner, Scope: harness.UserGlobal, Fact: "notebook on the desk"}
	if err = repo.Put(ctx, fact); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, "UPDATE memories SET embedding='[1,0]'::vector WHERE id=$1", fact.ID); err != nil {
		t.Fatal(err)
	}
	reader := &rankedReader{Postgres: memory.Postgres{DB: db}}
	embed := &draftEmbedding{}
	kernel := func() *DynamicHarness {
		h, e := New(Config{Store: repo, Memory: repo, Agents: dbRepo.AgentRegistry(), TemporalMemory: reader, MemoryEmbedding: embed, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		}})
		if e != nil {
			t.Fatal(e)
		}
		return h
	}
	a, b := kernel(), kernel()
	defer a.Close()
	defer b.Close()
	const draft = "find notebook draftsecret details"
	if ok, e := a.PrewarmMemory(ctx, owner, s.ID, draft); e != nil || !ok || embed.calls.Load() != 0 {
		t.Fatal("prewarming performed inference or failed", e)
	}
	p, err := b.ResolveExecutionSpec(ctx, s, RunOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	key := recallScope(s, p)
	raw := string(repo.LoadMemoryRanks(ctx, key))
	if raw == "" || strings.Contains(raw, "draftsecret") || strings.Contains(raw, "notebook") || strings.Contains(raw, owner.TenantID) || !strings.Contains(raw, fact.ID) {
		t.Fatal("unexpected shared cache contents")
	}
	rows, err := b.relevantMemory(ctx, s, p, []string{draft + " now"})
	if err != nil || !slices.Equal(rows.facts, []string{fact.Fact}) || reader.merged.Load() != 0 || embed.calls.Load() != 1 {
		t.Fatal("edited draft must do a fresh search on a different replica", err, rows, reader.merged.Load(), embed.calls.Load())
	}
	rows, err = b.relevantMemory(ctx, s, p, []string{draft})
	if err != nil || !slices.Equal(rows.facts, []string{fact.Fact}) || reader.merged.Load() != 1 || embed.calls.Load() != 2 {
		t.Fatal("cross-replica fast merge failed", err, rows, reader.merged.Load(), embed.calls.Load())
	}
	fact.Fact = "notebook moved upstairs"
	if err = repo.Put(ctx, fact); err != nil {
		t.Fatal(err)
	}
	rows, err = b.relevantMemory(ctx, s, p, []string{draft})
	if err != nil || !slices.Equal(rows.facts, []string{fact.Fact}) || reader.merged.Load() != 1 {
		t.Fatal("stale cross-replica ranking reused", err, rows)
	}
}

func TestDraftRecallMemoryPolicyBlocksRead(t *testing.T) {
	f := newAgentSpecFixture(t, nil)
	f.h.cfg.Memory = f.db
	v := f.bVersion
	v.ToolPolicy.AllowedTools = []string{"search_memory"}
	v.MemoryPolicy = registry.NoMemory
	if _, err := f.agents.Publish(t.Context(), f.b.Owner, f.b.AgentID, v); err != nil {
		t.Fatal(err)
	}
	if ok, e := f.h.PrewarmMemory(t.Context(), f.b.Owner, f.b.ID, "review the notebook"); ok || e != nil {
		t.Fatal("disabled policy warmed memory", e)
	}
}

type checkpointMemoryProbe struct {
	quota.Ledger
	probes, searches, blocks, charges int
	query                             string
}

func (m *checkpointMemoryProbe) HasVectors(context.Context, harness.Session, bool, bool) (bool, error) {
	m.probes++
	return true, nil
}

func (m *checkpointMemoryProbe) HybridSearch(_ context.Context, s harness.Session, _ bool, q memory.Query) ([]harness.Memory, error) {
	m.searches++
	m.query = q.Text
	rows := []harness.Memory{{ID: uuid(), Owner: s.Owner, DotID: s.DotID, Scope: harness.UserGlobal, Fact: "stored evidence"}}
	if q.ProceduralLimit > 0 {
		rows = append(rows,
			harness.Memory{ID: uuid(), Owner: s.Owner, DotID: s.DotID, Scope: harness.UserGlobal, Kind: harness.MemoryGraph, Fact: "graph connection"},
			harness.Memory{ID: uuid(), Owner: s.Owner, DotID: s.DotID, Scope: harness.UserGlobal, Kind: harness.MemoryProcedural, Fact: "preferred workflow"},
		)
	}
	return rows, nil
}

func (m *checkpointMemoryProbe) ReadCore(context.Context, harness.Session, bool) ([]memory.CoreBlock, error) {
	m.blocks++
	return []memory.CoreBlock{{Content: "core preference"}}, nil
}

func (m *checkpointMemoryProbe) Reserve(ctx context.Context, s quota.Scope, l quota.Limits, c quota.Charge) (quota.Reservation, error) {
	if c.Embedding {
		m.charges++
	}
	return m.Ledger.Reserve(ctx, s, l, c)
}

func TestDurableMemoryOnlyAtModelCheckpoint(t *testing.T) {
	var staticPrefix string
	for _, test := range []string{"normal", "steered takeover", "no memory grant", "oversized"} {
		t.Run(test, func(t *testing.T) {
			ctx := t.Context()
			repo := store.NewMemory()
			owner := api.Scope{TenantID: "turn", UserID: "owner"}
			_, s, err := repo.EnsureDot(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			probe := &checkpointMemoryProbe{Ledger: quota.NewMemory()}
			embed := &draftEmbedding{}
			var inputs []providers.Message
			model := scriptModel{next: func(_ context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				inputs = q.Messages
				return finish(emit)
			}}
			replica := func(id string) *DynamicHarness {
				h, e := New(Config{Store: repo, Memory: repo, Agents: repo.AgentRegistry(), Durable: &controlledRuns{RunStore: repo}, RuntimeID: id,
					TemporalMemory: probe, MemoryEmbedding: MeteredEmbedding(embed), Quota: probe, QuotaLimits: quota.Limits{MaxRunTokens: 100_000},
					Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
				if e != nil {
					t.Fatal(e)
				}
				t.Cleanup(h.Close)
				return h
			}
			h := replica("first")
			input := TurnInput{Text: "notebook"}
			if test == "no memory grant" {
				input.Overrides.ToolNames = []string{}
			}
			if test == "oversized" {
				n := 64
				input.Overrides.MaxContextTokens = &n
				input.Text = strings.Repeat("notebook ", 100)
			}
			checkReads := func(want int) {
				t.Helper()
				if probe.probes != want || probe.searches != want || probe.blocks != want || int(embed.calls.Load()) != want || probe.charges != want {
					t.Fatalf("expected %d memory passes, probes=%d searches=%d core=%d embeddings=%d charges=%d", want, probe.probes, probe.searches, probe.blocks, embed.calls.Load(), probe.charges)
				}
			}
			if _, err = h.SubmitRun(ctx, owner, s.ID, "submit", input); err != nil {
				t.Fatal(err)
			}
			r, err := h.ExecuteRunStep(ctx, claimStepTest(t, repo, "first"))
			if err != nil {
				t.Fatal(err)
			}
			checkReads(0)
			history, err := repo.History(ctx, owner, s.ID, 0, 10)
			if err != nil || len(inputs) != 0 {
				t.Fatal("preflight started inference", err)
			}
			if test == "oversized" {
				if r.Status != store.RunFailed || r.LastError != "context budget exceeded" || len(history) != 0 {
					t.Fatalf("oversized turn accepted: %s %q events=%d", r.Status, r.LastError, len(history))
				}
				return
			}
			if r.Status != store.RunRunning || len(history) != 1 || history[0].Text != input.Text {
				t.Fatal("origin checkpoint lost the user turn")
			}
			wantQuery := "notebook"
			if test == "steered takeover" {
				if _, err = repo.AddSteer(ctx, owner, s.ID, "steer", "calendar"); err != nil {
					t.Fatal(err)
				}
				if err = repo.ReleaseRunLease(ctx, r); err != nil {
					t.Fatal(err)
				}
				h = replica("replacement")
				r = claimStepTest(t, repo, "replacement")
				wantQuery = "calendar"
			}
			r, err = h.ExecuteRunStep(ctx, r)
			if err != nil || r.Status != store.RunCompleted {
				t.Fatalf("model step: %s %s %v", r.Status, r.LastError, err)
			}
			var text strings.Builder
			for _, m := range inputs {
				for _, part := range m.Parts {
					text.WriteString(part.Text)
				}
			}
			wantMemory := test != "no memory grant"
			if !strings.Contains(text.String(), "notebook") || !strings.Contains(text.String(), wantQuery) || strings.Contains(text.String(), "stored evidence") != wantMemory || strings.Contains(text.String(), "core preference") != wantMemory {
				t.Fatal("incorrect model projection")
			}
			procedureNote := "Saved procedural hints relevant to this conversation"
			if strings.Contains(text.String(), "graph connection") != wantMemory ||
				strings.Contains(text.String(), procedureNote) != wantMemory || strings.Contains(text.String(), "preferred workflow") != wantMemory {
				t.Fatal("incorrect graph or procedural projection")
			}
			prefix, err := json.Marshal(inputs[0])
			if err != nil || !inputs[0].CacheBreakpoint {
				t.Fatalf("missing static cache prefix: %v", err)
			}
			if staticPrefix == "" {
				staticPrefix = string(prefix)
			} else if string(prefix) != staticPrefix {
				t.Fatal("memory changed the static cache prefix")
			}
			if wantMemory {
				checkReads(1)
				if !strings.Contains(probe.query, wantQuery) {
					t.Fatal("memory lookup missed the current steering instruction")
				}
			} else {
				checkReads(0)
			}
		})
	}
}
