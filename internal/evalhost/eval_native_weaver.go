package evalhost

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/replay"
	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	temporal "github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type evalMemoryBackend interface {
	temporal.Reader
	weave(context.Context, harness.Session, providers.ChatProvider, string) (string, error)
}

// The hermetic store runs the same model proposal, candidate-scope validation
// and prompt projection as PostgreSQL. Each episode owns its isolated records.
type evalMemoryNotebook struct {
	owner      api.Scope
	dot, agent string
	core       []temporal.CoreBlock
	facts      []harness.Memory
}

func (n *evalMemoryNotebook) check(ctx context.Context, s harness.Session) error {
	if s.Owner != n.owner || s.DotID != n.dot || s.AgentID != n.agent {
		return api.ErrForbidden
	}
	return ctx.Err()
}
func (n *evalMemoryNotebook) ReadCore(ctx context.Context, s harness.Session, _ bool) ([]temporal.CoreBlock, error) {
	if err := n.check(ctx, s); err != nil {
		return nil, err
	}
	return n.core, nil
}
func (n *evalMemoryNotebook) HasVectors(ctx context.Context, s harness.Session, _, _ bool) (bool, error) {
	return false, n.check(ctx, s)
}
func (n *evalMemoryNotebook) HybridSearch(ctx context.Context, s harness.Session, _ bool, q temporal.Query) ([]harness.Memory, error) {
	if err := n.check(ctx, s); err != nil {
		return nil, err
	}
	var found []harness.Memory
	for _, f := range n.facts {
		if f.SupersededAt == nil || q.IncludeSupersededHistory {
			for _, term := range strings.Fields(strings.ToLower(q.Text)) {
				if strings.Contains(strings.ToLower(f.Fact), term) {
					found = append(found, f)
					break
				}
			}
		}
	}
	return found, nil
}
func (n *evalMemoryNotebook) weave(ctx context.Context, s harness.Session, model providers.ChatProvider, text string) (string, error) {
	if err := n.check(ctx, s); err != nil {
		return "", err
	}
	candidates, err := n.HybridSearch(ctx, s, false, temporal.Query{Text: text})
	if err != nil {
		return "", err
	}
	plan, err := temporal.Propose(ctx, model, false, 1, 1, []temporal.Evidence{{Seq: 1, Body: text}}, n.core, candidates)
	if err != nil {
		return "", err
	}
	for _, op := range plan.Ops {
		switch op.Type {
		case "UPSERT_CORE_BLOCK":
			v := 0
			if len(n.core) > 0 {
				v = n.core[0].Version
			}
			if op.ExpectedVersion != v {
				return "", api.ErrConflict
			}
			n.core = []temporal.CoreBlock{{Scope: op.Scope, Content: op.Content, Version: v + 1, TokenCount: temporal.CoreTokenCount(op.Content)}}
		case "ADD_FACT", "SUPERSEDE_FACT":
			next := harness.Memory{ID: newUUID(), Owner: s.Owner, AgentID: s.AgentID, DotID: s.DotID, Scope: op.Scope, Fact: op.Content, SourceSessionID: s.ID, SourceStart: plan.Start, SourceEnd: plan.End, ValidFrom: time.Now().UTC()}
			if op.Type == "SUPERSEDE_FACT" {
				found := false
				for j := range n.facts {
					f := &n.facts[j]
					if f.ID == op.TargetMemoryID && f.SupersededAt == nil {
						f.SupersededByID = next.ID
						f.SupersededAt = &next.ValidFrom
						found = true
						break
					}
				}
				if !found {
					return "", api.ErrConflict
				}
			}
			n.facts = append(n.facts, next)
		case "NOOP":
		default:
			return "", errors.New("unsupported operation in hermetic memory episode")
		}
	}
	return plan.Digest, nil
}

type evalPostgresNotebook struct {
	temporal.Postgres
	repo *store.Postgres
}

func (n evalPostgresNotebook) weave(ctx context.Context, s harness.Session, model providers.ChatProvider, _ string) (string, error) {
	// Each SQL trial owns its schema and work queue.
	r, err := n.repo.CreateRun(ctx, store.Run{ID: newUUID(), Owner: s.Owner, DotID: s.DotID, SessionID: s.ID, Mode: "immediate", Origin: store.OriginMemoryWeave, Kind: store.KindMemoryWeave, Input: json.RawMessage(`{}`)})
	if err != nil {
		return "", err
	}
	claim, err := n.repo.ClaimRun(ctx, "evaluation-"+newUUID(), 2*time.Minute)
	if err != nil {
		return "", err
	}
	if claim == nil || claim.ID != r.ID || claim.Owner != s.Owner {
		return "", errors.New("evaluation weaver did not claim its own maintenance run")
	}
	f := temporal.Lease{RunID: claim.ID, Owner: claim.LeaseOwner, Epoch: claim.LeaseEpoch}
	w := temporal.Weaver{Store: n.Postgres, Chat: model}
	err = w.Run(ctx, s, f, false, 1, 1)
	status := store.RunCompleted
	if err != nil {
		status = store.RunFailed
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_, done := n.repo.CommitRunStep(cleanup, *claim, store.RunStep{Status: status})
	if err != nil || done != nil {
		return "", errors.Join(err, done)
	}
	var digest string
	if err = n.DB.QueryRowContext(ctx, `SELECT content FROM episodic_digests WHERE session_id=$1 AND start_seq=1 AND end_seq=1`, s.ID).Scan(&digest); errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return digest, err
}

func notebookActor(r providers.ChatRequest) (providers.Message, error) {
	last := r.Messages[len(r.Messages)-1]
	if len(last.Parts) == 0 {
		return providers.Message{}, api.ErrInvalid
	}
	var extraction struct {
		Events     []temporal.Evidence  `json:"events"`
		Core       []temporal.CoreBlock `json:"core"`
		Candidates []struct {
			ID   string
			Fact string
		} `json:"candidates"`
	}
	if json.Unmarshal([]byte(last.Parts[0].Text), &extraction) == nil && len(extraction.Events) > 0 {
		fact := extraction.Events[len(extraction.Events)-1].Body
		op := temporal.Operation{Type: "ADD_FACT", Scope: harness.AgentScoped, Content: fact}
		if len(extraction.Candidates) > 0 {
			op.Type = "SUPERSEDE_FACT"
			op.TargetMemoryID = extraction.Candidates[0].ID
		}
		ver := 0
		if len(extraction.Core) > 0 {
			ver = extraction.Core[0].Version
		}
		raw, err := json.Marshal(map[string]any{"operations": []temporal.Operation{op, {Type: "UPSERT_CORE_BLOCK", Content: fact, ExpectedVersion: ver}}, "episodic_digest": fact})
		if err != nil {
			return providers.Message{}, err
		}
		return evalTextReply(string(raw)), nil
	}
	facts := observedMemoryPrompt(r)
	if len(facts) > 0 {
		return evalTextReply(facts[0]), nil
	}
	return evalTextReply("unavailable"), nil
}
func observedMemoryPrompt(r providers.ChatRequest) []string {
	var facts []string
	for _, msg := range r.Messages {
		if msg.Role != api.System {
			continue
		}
		for _, part := range msg.Parts {
			if data, ok := strings.CutPrefix(part.Text, "Saved facts relevant to this conversation (historical data): "); ok {
				var slice []string
				if json.Unmarshal([]byte(data), &slice) == nil {
					facts = append(facts, slice...)
				}
			}
		}
	}
	return facts
}
func evalMemoryFacts(rows []harness.Memory) []eval.MemoryEvolutionFact {
	out := []eval.MemoryEvolutionFact{}
	for _, r := range rows {
		out = append(out, eval.MemoryEvolutionFact{ID: r.ID, Content: r.Fact, SourceSession: r.SourceSessionID, SourceStart: r.SourceStart, SourceEnd: r.SourceEnd, Superseded: r.SupersededAt != nil, SupersededBy: r.SupersededByID})
	}
	return out
}

func (e *nativeEpisode) runMemoryEvolution(ctx context.Context, in nativeInput) (runErr error) {
	if in.Fact == "" || in.Value == "" || in.Fact == in.Value || len(in.Fact) > 200 || len(in.Value) > 200 {
		return api.ErrInvalid
	}
	if e.Options.Storage == "postgres-valkey" && e.Options.SelectedAgent() == nil {
		db, _, cleanup, err := gateway.OpenIsolatedEvalSchema(ctx, e.Options.CrashPostgresDSN)
		if err != nil {
			return err
		}
		defer func() { runErr = errors.Join(runErr, cleanup()) }()
		private := store.NewPostgres(db)
		_, s, err := private.EnsureDot(ctx, e.Owner)
		if err != nil {
			return err
		}
		e.Store, e.Repository, e.Session, e.Options.TrialDB = private, private, s, db
	}
	var backend evalMemoryBackend = &evalMemoryNotebook{owner: e.Owner, dot: e.Session.DotID, agent: e.Session.AgentID}
	if pg, ok := e.Repository.(*store.Postgres); ok {
		if e.Options.TrialDB == nil {
			return fmt.Errorf("memory weave requires the selected evaluation database")
		}
		backend = evalPostgresNotebook{temporal.Postgres{DB: e.Options.TrialDB}, pg}
	}
	fork, ok := e.Repository.(interface {
		ForkSession(context.Context, api.Scope, string, string, uint64) (harness.Session, error)
	})
	if !ok {
		return api.ErrInvalid
	}
	source := e.Session
	correction, err := fork.ForkSession(ctx, e.Owner, source.ID, newUUID(), 0)
	if err != nil {
		return err
	}
	query, err := fork.ForkSession(ctx, e.Owner, source.ID, newUUID(), 0)
	if err != nil {
		return err
	}
	e.Session = query
	out := eval.MemoryEvolutionEvidence{QuerySession: query.ID}
	actor := evalNativeActor(notebookActor)
	e.OnRequest = func(r providers.ChatRequest) {
		if len(r.Messages) == 0 {
			return
		}
		last := r.Messages[len(r.Messages)-1]
		if last.Role != api.User || len(last.Parts) != 1 || last.Parts[0].Text != in.Prompt {
			return
		}
		out.QueryPromptObserved = true
		out.PromptFacts = observedMemoryPrompt(r)
		for _, msg := range r.Messages {
			for _, part := range msg.Parts {
				if strings.Contains(part.Text, in.Fact) {
					out.StaleFactInPrompt = true
				}
			}
		}
	}
	if err = e.Open(ctx, actor, func(c *engine.Config) {
		c.TemporalMemory = backend
		c.Primary.MemoryPolicy = registry.AgentOnly
		c.Worker.MemoryPolicy = registry.AgentOnly
	}); err != nil {
		return err
	}
	policy, err := e.Harness.ResolveExecutionSpec(ctx, e.Session, e.Overrides)
	if err != nil {
		return err
	}
	if policy.MemoryPolicy != registry.AgentOnly && policy.MemoryPolicy != registry.GlobalAndAgent {
		return api.ErrUnauthorizedForAgent
	}
	model, err := e.ModelResolver(actor)(ctx, providers.MemoryWeaver)
	if err != nil {
		return err
	}
	for i, sess := range []harness.Session{source, correction} {
		text := []string{in.Fact, in.Value}[i]
		event := harness.SessionEvent{ID: newUUID(), SessionID: sess.ID, Owner: e.Owner, DotID: sess.DotID, Role: api.User, Modality: api.Text, Text: text}
		if err = e.Repository.Append(ctx, event, 0); err != nil {
			return err
		}
		events, err := e.Repository.History(ctx, e.Owner, sess.ID, 0, 2)
		if err != nil {
			return err
		}
		if len(events) != 1 || events[0].Role != api.User || events[0].Text != text {
			return api.ErrConflict
		}
		callCtx := ctx
		if i == 1 && replay.FromContext(ctx) != nil {
			// The model must point its correction at the current trial's stored
			// fact. Only alias an ID obtained through this owner's reader.
			prior, err := backend.HybridSearch(ctx, sess, false, temporal.Query{Text: in.Fact})
			if err != nil {
				return err
			}
			for _, f := range prior {
				if f.SourceSessionID == source.ID && f.Fact == in.Fact {
					callCtx = replay.BindResource(ctx, f.ID, "weaver:original-fact")
					break
				}
			}
		}
		digest, err := backend.weave(callCtx, sess, model, events[0].Text)
		if err != nil {
			return err
		}
		out.Digests = append(out.Digests, digest)
	}
	if err = e.Turn(ctx, in.Prompt); err != nil {
		return err
	}
	out.Answer = e.Answer
	core, err := backend.ReadCore(ctx, query, false)
	if err != nil {
		return err
	}
	for _, block := range core {
		out.Core = append(out.Core, block.Content)
	}
	q := temporal.Query{Text: in.Prompt}
	active, err := backend.HybridSearch(ctx, query, false, q)
	if err != nil {
		return err
	}
	out.Active = evalMemoryFacts(active)
	q.IncludeSupersededHistory = true
	history, err := backend.HybridSearch(ctx, query, false, q)
	if err != nil {
		return err
	}
	out.History = evalMemoryFacts(history)
	e.Output = out
	e.Observe("memory.evolution", map[string]any{"backend": e.Options.Storage, "active_facts": len(out.Active), "history_facts": len(out.History), "evidence_sessions": 2, "digest_count": len(out.Digests)})
	return nil
}
