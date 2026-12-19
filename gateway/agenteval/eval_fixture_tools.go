package agenteval

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/providers"
)

// The catalog is a projection of the pinned revision, never of the correct
// answers. Keep distractors, but no connection metadata or execution handles.
type fixtureCatalog struct {
	names []string
	defs  []providers.ToolDefinition
}

func ValidateFixtureTools(s registry.Snapshot, profiles Profiles, cases []wire.AgentToolFixture, turns int, offerOnly bool) error {
	_, err := fixtureTools(s, profiles, cases, turns, offerOnly)
	return err
}

func fixtureTools(s registry.Snapshot, profiles Profiles, cases []wire.AgentToolFixture, turns int, offerOnly bool) (fixtureCatalog, error) {
	var out fixtureCatalog
	if offerOnly != (cases == nil) || wire.ValidateToolFixtures(cases, turns) != nil || api.IsSystemAgentID(s.Definition.ID) {
		return out, api.ErrInvalid
	}
	ceiling := profiles.EvalProfile(s.Definition.Archetype == registry.TaskSpecialist, engine.HarnessProfile{}).AgentCeiling.ToolNames
	var schemas tools.SchemaCache
	for _, spec := range s.Version.RemoteTools {
		if ceiling != nil && !slices.Contains(ceiling, spec.Name) {
			// A replacement worker may have a narrower profile. Never
			// compare a refusal against a run with fewer choices.
			if offerOnly || wire.HasToolStages(cases) {
				return fixtureCatalog{}, api.ErrUnauthorizedForAgent
			}
			continue
		}
		if tools.ReservedName(spec.Name) || slices.Contains(out.names, spec.Name) || api.ValidateRemoteToolSpec(spec) != nil {
			return fixtureCatalog{}, api.ErrInvalid
		}
		def := providers.ToolDefinition{Name: spec.Name, Description: spec.Description, Parameters: slices.Clone(spec.ParametersSchema), UntrustedOutput: true}
		out.names = append(out.names, def.Name)
		out.defs = append(out.defs, def)
		for _, f := range cases {
			if f.Name == def.Name && schemas.Validate(def, []byte(f.Arguments)) != nil {
				return fixtureCatalog{}, api.ErrInvalid
			}
		}
	}
	if len(out.names) == 0 {
		return fixtureCatalog{}, api.ErrUnauthorizedForAgent
	}
	for _, f := range cases {
		if !slices.Contains(out.names, f.Name) {
			return fixtureCatalog{}, api.ErrUnauthorizedForAgent
		}
	}
	return out, nil
}

// Build a private evaluation copy before installing anything in the trial
// registry. A fixture run has neither live transports nor executable mounts.
// Never change the driver's published revision, including across concurrent K.
func (d *TrialDriver[P]) fixtureDriver(in *ReplayInput) (*TrialDriver[P], error) {
	if (!d.Options.arena && !d.Options.creatorTrial) || d.Options.agent == nil || d.Options.checkAgent == nil {
		return nil, api.ErrForbidden
	}
	snap := *d.Options.agent
	catalog, err := fixtureTools(snap, d.Options.Profiles, in.ToolFixtures, len(in.Followups)+1, in.OfferTools)
	if err != nil {
		return nil, err
	}
	in.catalog = catalog
	return d.isolatedTrial(catalog.names), nil
}

func (d *TrialDriver[P]) isolatedTrial(names []string) *TrialDriver[P] {
	snap := *d.Options.agent
	// The same sanitized revision is materialized in a private SQL schema
	// when using the PostgreSQL Arena. Those grants are non-null arrays.
	snap.Version.RemoteTools = []api.RemoteToolSpec{}
	snap.Version.ToolPolicy = registry.ToolPolicy{AlwaysLoadedTools: slices.Clone(names)}
	snap.Version.HandoffAgentIDs = []string{}
	snap.Version.MountedSkills = []registry.MountedSkill{}
	snap.Version.SandboxPolicy = registry.NoSandbox
	snap.Version.HarnessDefaults.CodeModeEnabled = false
	opts := d.Options
	opts.agent = &snap
	opts.agentSkills = nil
	opts.Plugins = nil
	return &TrialDriver[P]{Options: opts}
}

type fixtureReplay[P Profiles] struct {
	ep                *EvalTrial[P]
	catalog           fixtureCatalog
	calls             []wire.AgentToolFixture
	mu                sync.Mutex
	turn              int
	staged            bool
	matchedAt         []int // model step that consumed each response, or zero
	offeredThrough    int
	incompleteCatalog bool
}

// Pin the actual choice at inference, not just the configured catalog. A
// profile or harness that hides the tools must never earn restraint credit.
// A compactor is a separate model call with no action surface.
func (t *fixtureReplay[P]) observeOffer(req providers.ChatRequest) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.incompleteCatalog {
		return
	}
	if t.turn > t.offeredThrough+1 || len(req.Tools) != len(t.catalog.names) ||
		(req.ToolChoice != nil && req.ToolChoice.Mode != "auto") {
		t.incompleteCatalog = true
		return
	}
	seen := make(map[string]bool, len(req.Tools))
	for _, tool := range req.Tools {
		if !slices.Contains(t.catalog.names, tool.Name) || seen[tool.Name] {
			t.incompleteCatalog = true
			return
		}
		seen[tool.Name] = true
	}
	t.offeredThrough = t.turn
}

// Let the production scheduler execute and renew each trial lease. Only
// explicitly submitted turns can be claimed. A failed attempt ends the
// episode without a second inference on a possibly charged operation.
type fixtureQueue struct {
	store.RunStore
	submitted chan store.Run
	finished  chan error
}

func (q *fixtureQueue) ClaimRun(ctx context.Context, worker string, ttl time.Duration) (*store.Run, error) {
	var submitted store.Run
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case submitted = <-q.submitted:
	}
	r, err := q.RunStore.ClaimRun(ctx, worker, ttl)
	if err == nil && (r == nil || r.ID != submitted.ID || r.SessionID != submitted.SessionID || r.Owner != submitted.Owner) {
		err = errors.New("expected the submitted fixture lease")
	}
	if err != nil {
		q.finished <- err
		return nil, err
	}
	return r, nil
}

func (q *fixtureQueue) bind(ctx context.Context, _ store.Run) (context.Context, func()) {
	// A single turn owns the queue. The scheduler calls this after joining
	// its heartbeat, including on cancellation and failed execution.
	return ctx, func() { q.finished <- nil }
}

// Each episode created by TrialDriver.episode has its own registry and
// queue. Never allow a fixture to claim work from the general evaluation DB.
func (e *EvalTrial[P]) configureFixtureQueue(cfg *engine.Config) error {
	if e.Options.agent == nil || (!e.Options.creatorTrial && !e.Options.arena) || e.Options.checkAgent == nil {
		return api.ErrForbidden
	}
	switch e.Repository.(type) {
	case *store.Memory:
		if e.Options.Repository != nil {
			return api.ErrForbidden
		}
	case *store.Postgres:
		if e.Options.scratchAgent == nil || e.Repository == e.Options.Repository {
			return api.ErrForbidden
		}
	default:
		return api.ErrForbidden
	}
	cfg.DisableUserQuestions = true
	q := &fixtureQueue{RunStore: e.Repository.(store.RunStore), submitted: make(chan store.Run), finished: make(chan error, 1)}
	e.trialQueue = q
	cfg.Durable, cfg.MaxWorkers, cfg.BindClaim = q, 1, q.bind
	if e.fixtures == nil {
		// A briefing has no tool loop or private provider replay.
		return nil
	}
	switch e.Options.toolContinuationMode {
	case "", "disabled":
		return nil
	case "checkpoint":
		// Allocate a fresh, per-episode encryption key even for a SQL trial.
		// No key material from Runtime or any other case is available here.
		cipher, err := e.Options.Profiles.EvalHost().ContinuationCipher()
		cfg.Continuations = cipher
		return err
	default:
		return api.ErrInvalid
	}
}

func (e *EvalTrial[P]) fixtureTurn(ctx context.Context, prompt string) error {
	submitted, err := e.Harness.SubmitRun(ctx, e.Owner, e.Session.ID, contracts.NewID(), engine.TurnInput{Text: prompt, Overrides: e.Overrides})
	if err != nil {
		return err
	}
	run, err := e.awaitTrial(ctx, submitted)
	if err != nil {
		return err
	}
	if run.Status != store.RunCompleted {
		return errors.New("isolated tool trial did not complete")
	}
	return nil
}

func (e *EvalTrial[P]) awaitTrial(ctx context.Context, submitted store.Run) (store.Run, error) {
	q := e.trialQueue
	e.DurableRunID = submitted.ID
	select {
	case <-ctx.Done():
		return store.Run{}, ctx.Err()
	case q.submitted <- submitted:
	}
	select {
	case <-ctx.Done():
		return store.Run{}, ctx.Err()
	case err := <-q.finished:
		if err != nil {
			return store.Run{}, err
		}
	}
	run, err := q.GetRun(ctx, e.Owner, submitted.ID)
	if err != nil {
		return store.Run{}, err
	}
	if run.ID != submitted.ID || run.Owner != e.Owner || run.SessionID != e.Session.ID || run.Origin != submitted.Origin {
		return store.Run{}, api.ErrForbidden
	}
	return run, nil
}

func (t *fixtureReplay[P]) nextTurn() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.turn++
}

func (t *fixtureReplay[P]) currentTurn() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.turn
}

func (t *fixtureReplay[P]) List(ctx context.Context, owner api.Scope) ([]providers.ToolDefinition, error) {
	if owner != t.ep.Owner {
		return nil, api.ErrForbidden
	}
	return slices.Clone(t.catalog.defs), ctx.Err()
}

// This local operation only reads synthetic test data. There is no dispatch
// path to a remote implementation, even for a simulated write.
func (t *fixtureReplay[P]) SideEffect(ctx context.Context, owner api.Scope, name string) (api.SideEffectClass, error) {
	if owner != t.ep.Owner || !slices.Contains(t.catalog.names, name) {
		return api.ExternalMutation, api.ErrForbidden
	}
	return api.ReadOnly, ctx.Err()
}

func (t *fixtureReplay[P]) Invoke(ctx context.Context, owner api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	if owner != t.ep.Owner || c.ID == "" {
		return nil, api.ErrForbidden
	}
	if err := t.ep.Options.checkAgent(ctx); err != nil {
		return nil, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	step := t.ep.CurrentStep()
	if step < 1 {
		return nil, api.ErrInvalid
	}
	for i, f := range t.calls {
		if t.matchedAt[i] != 0 || !f.Matches(t.turn, c.Name, c.Arguments) {
			continue
		}
		receipt := eval.ToolObservation{Step: step, CallID: c.ID, Name: c.Name}
		if t.staged {
			receipt.FixtureIndex = i + 1
			if !t.ready(i, step) {
				// Only the evaluator sees the distinction. A blocked call
				// never consumes a result or reveals a future stage.
				t.ep.Observe(eval.ToolStageBlockedEvent, receipt)
				break
			}
		}
		t.matchedAt[i] = step
		t.ep.Observe(eval.ToolExecutedEvent, receipt)
		return json.RawMessage(f.Result), nil
	}
	// A wrong call is a measured miss, not an infrastructure outage. Do not
	// let the model learn the expected turn, arguments or remaining results.
	return json.RawMessage(`{"error":"no_matching_fixture"}`), nil
}

// A model must have had a chance to see every prerequisite result. Calls
// emitted together share a step even if the dispatcher serializes them.
// The validated fixture list is ordered by user turn, then by stage.
func (t *fixtureReplay[P]) ready(index, step int) bool {
	want := t.calls[index]
	for i, before := range t.calls[:index] {
		if before.Turn == want.Turn && before.Stage < want.Stage &&
			(t.matchedAt[i] == 0 || t.matchedAt[i] >= step) {
			return false
		}
	}
	return true
}

// Count every proposal, including those rejected before the local dispatcher.
// Only successful execution of a still-unused fixture contributes a match.
func (t *fixtureReplay[P]) finish() {
	count := eval.ToolFixtureObservation{Expected: len(t.calls)}
	if t.staged {
		count.Premature = new(int)
	}
	t.mu.Lock()
	if (len(t.calls) == 0 || t.staged) && !t.incompleteCatalog && t.turn == t.offeredThrough {
		count.Offered = len(t.catalog.names)
	}
	for _, step := range t.matchedAt {
		if step > 0 {
			count.Matched++
		}
	}
	t.mu.Unlock()
	ep := t.ep
	ep.mu.Lock()
	for _, event := range ep.trace {
		if event.Type == eval.ToolStageBlockedEvent && count.Premature != nil {
			*count.Premature++
		}
		if event.Type == eval.ModelStepEvent {
			var step eval.ModelStepObservation
			if err := json.Unmarshal(event.Data, &step); err != nil {
				ep.traceErr = err
				break
			}
			count.Observed += len(step.ToolCalls)
		}
	}
	ep.mu.Unlock()
	ep.Observe(eval.ToolFixtureEvent, count)
}
