package agenteval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evaltrace"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/harvester"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/providers"
)

type replayLine struct {
	Speaker *harvester.Speaker `json:"speaker,omitempty"`
	Role    api.Role           `json:"role"`
	Text    string             `json:"text"`
}

type replayMemory struct {
	Text string `json:"text"`
}

// NativeChatSession binds all agent turns of a benchmark trial to one Dot.
// Each Turn records only its incremental model, tool and latency telemetry.
type NativeChatSession[P Profiles] struct {
	mu      sync.Mutex
	driver  *TrialDriver[P]
	request eval.EpisodeRequest
	repo    store.Repository
	owner   api.Scope
	primary harness.Session
}

func (d *TrialDriver[P]) NewChatSession(ctx context.Context, req eval.EpisodeRequest) (*NativeChatSession[P], error) {
	e, err := d.BeginTrial(ctx, req)
	if err != nil {
		return nil, err
	}
	return &NativeChatSession[P]{driver: d, request: req, repo: e.Repository, owner: e.Owner, primary: e.Session}, nil
}

func (s *NativeChatSession[P]) Turn(ctx context.Context, prompt string) (eval.EpisodeResult, error) {
	if !replayText(prompt, 128<<10) {
		return eval.EpisodeResult{}, api.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.driver.measureEpisode(s.request, s.repo, s.owner, s.primary)
	err := e.OpenReplay(ctx, e.Overrides, nil)
	if err == nil {
		err = e.Turn(ctx, prompt)
	}
	res, collectErr := e.Result()
	return res, errors.Join(err, collectErr)
}

type replayOptions struct {
	engine.RunOverrides
	KeepFullToolTurns *int  `json:"keep_full_tool_turns"`
	SyncCallContext   *bool `json:"sync_call_context"`
}

type ReplayInput struct {
	specialistChat bool
	catalog        fixtureCatalog
	EventPayload   json.RawMessage         `json:"event_payload,omitempty"`
	ToolFixtures   []wire.AgentToolFixture `json:"tool_fixtures,omitempty"`
	OfferTools     bool                    `json:"offer_tools,omitempty"`
	harvester.State
	PromptSpeaker *harvester.Speaker `json:"prompt_speaker,omitempty"`
	Prompt        string             `json:"prompt"`
	Followups     []string           `json:"followups,omitempty"`
	CaptureTurns  bool               `json:"capture_turns,omitempty"`
	History       []replayLine       `json:"history"`
	Memories      []replayMemory     `json:"initial_memories"`
	Overrides     replayOptions      `json:"overrides"`
}

var replayTools = []string{"search_memory", "read_artifact"}

func replayText(text string, limit int) bool {
	return len(text) <= limit && strings.TrimSpace(text) != "" && utf8.ValidString(text) && !strings.ContainsRune(text, 0)
}

func (in ReplayInput) Validate() error {
	if !in.PromptSpeaker.Valid() || !replayText(in.Prompt, 128<<10) || len(in.History) > 4096 || len(in.Memories) > 256 || len(in.Followups) > 128 {
		return api.ErrInvalid
	}
	total := len(in.Prompt)
	for _, next := range in.Followups {
		if !replayText(next, 128<<10) {
			return api.ErrInvalid
		}
		total += len(next)
	}
	for _, line := range in.History {
		if !line.Speaker.Valid() || (line.Role != api.User && line.Role != api.Assistant) || !replayText(line.Text, 128<<10) {
			return api.ErrInvalid
		}
		total += len(line.Text)
	}
	for _, m := range in.Memories {
		if !replayText(m.Text, 65535) {
			return api.ErrInvalid
		}
		total += len(m.Text)
	}
	if err := in.State.Validate(); err != nil {
		return err
	}
	if total > 2<<20 {
		return api.ErrInvalid
	}
	for _, limit := range []struct {
		value   *int
		maximum int
	}{
		{in.Overrides.MaxContextTokens, 1 << 20}, {in.Overrides.MaxSteps, 128}, {in.Overrides.MaxToolConcurrency, 32},
	} {
		if limit.value != nil && (*limit.value < 1 || *limit.value > limit.maximum) {
			return fmt.Errorf("%w: replay exceeds evaluation limits", api.ErrInvalid)
		}
	}
	if role := in.Overrides.ModelRole; role != "" && role != providers.DotChat && role != providers.Worker {
		return fmt.Errorf("%w: invalid replay agent role", api.ErrInvalid)
	}
	return nil
}

func (d *TrialDriver[P]) harvestEpisode(ctx context.Context, req eval.EpisodeRequest) (eval.EpisodeResult, error) {
	var in ReplayInput
	if err := json.Unmarshal(req.Input, &in); err != nil {
		return eval.EpisodeResult{}, err
	}
	if in.EventPayload != nil {
		return d.briefingEpisode(ctx, req)
	}
	if in.CaptureTurns && (len(in.Followups) < 1 || len(in.Followups) > 3 || (!d.Options.creatorTrial && !d.Options.arena)) {
		return eval.EpisodeResult{}, api.ErrInvalid
	}
	if in.ToolFixtures != nil || in.OfferTools {
		trial, err := d.fixtureDriver(&in)
		if err != nil {
			return eval.EpisodeResult{}, err
		}
		return trial.runReplay(ctx, req, in)
	}
	return d.runReplay(ctx, req, in)
}

// RunChatEpisode stages plain conversation history in a new trial-owned Dot,
// then invokes the same text driver as a regular user. The caller supplies no oracle.
func (d *TrialDriver[P]) RunChatEpisode(ctx context.Context, req eval.EpisodeRequest, history []providers.Message, prompt string) (eval.EpisodeResult, error) {
	if len(history) > 4096 {
		return eval.EpisodeResult{}, api.ErrInvalid
	}
	in := ReplayInput{Prompt: prompt, specialistChat: true}
	for _, msg := range history {
		if len(msg.ToolCalls) != 0 || msg.ToolCallID != "" {
			return eval.EpisodeResult{}, api.ErrInvalid
		}
		var line strings.Builder
		for _, part := range msg.Parts {
			if part.ImageURL != "" || line.Len()+len(part.Text) > 128<<10 {
				return eval.EpisodeResult{}, api.ErrInvalid
			}
			line.WriteString(part.Text)
		}
		in.History = append(in.History, replayLine{Role: msg.Role, Text: line.String()})
	}
	return d.runReplay(ctx, req, in)
}

func (d *TrialDriver[P]) runReplay(ctx context.Context, req eval.EpisodeRequest, in ReplayInput) (eval.EpisodeResult, error) {
	if err := in.Validate(); err != nil {
		return eval.EpisodeResult{}, err
	}
	// Explicit matrix choices take precedence over the trace's original settings.
	v := &req.Variant
	o := in.Overrides.RunOverrides
	if req.ResponseDirectives != "" {
		o.ResponseDirectives = req.ResponseDirectives
	}
	if v.Model == "" {
		v.Model = o.Model
	}
	if v.MaxRecentTurns == nil {
		v.MaxRecentTurns = o.MaxRecentTurns
	}
	if v.DisabledMiddleware == nil {
		v.DisabledMiddleware = o.DisabledMiddleware
	}
	if v.CodeModeEnabled == nil {
		v.CodeModeEnabled = o.CodeModeEnabled
	}
	if v.KeepFullToolTurns == nil {
		v.KeepFullToolTurns = in.Overrides.KeepFullToolTurns
	}
	if v.SyncCallContext == nil {
		v.SyncCallContext = in.Overrides.SyncCallContext
	}
	if d.Options.checkAgent != nil {
		if err := d.Options.checkAgent(ctx); err != nil {
			return eval.EpisodeResult{}, err
		}
	}
	domain := api.IsSystemAgentID(req.AgentID) && (req.Category == "specialist" || in.specialistChat)
	if domain {
		in.Prompt += "\nReturn the specialist synthesis required by your system instructions. Put the exact JSON answer requested above in the synthesis detail string, without code fences."
	}
	ep, err := d.BeginTrial(ctx, req)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	if in.ToolFixtures != nil || in.OfferTools {
		ep.fixtures = &fixtureReplay[P]{
			ep: ep, catalog: in.catalog, calls: in.ToolFixtures, turn: 1,
			staged: wire.HasToolStages(in.ToolFixtures), matchedAt: make([]int, len(in.ToolFixtures)),
		}
	}
	o.DisabledMiddleware = v.DisabledMiddleware
	o.Model, o.MaxRecentTurns, o.CodeModeEnabled = v.Model, v.MaxRecentTurns, v.CodeModeEnabled
	// The trace names source capabilities as evidence. Only local, scoped
	// read tools can be mounted in a replay, even when a trace has wider grants.
	if capture := in.Agent; capture != nil && capture.PromptStatus == "recorded" && d.Options.agent == nil {
		// A historical grant may narrow only the local read tools.
		if o.ToolNames == nil {
			o.ToolNames = append([]string{}, capture.ToolNames...)
		}
		if o.MaxSteps == nil && capture.MaxSteps > 0 {
			o.MaxSteps = &capture.MaxSteps
		}
		if o.MaxContextTokens == nil && capture.MaxContextTokens > 0 {
			o.MaxContextTokens = &capture.MaxContextTokens
		}
		if o.MaxToolConcurrency == nil && capture.MaxToolConcurrency > 0 {
			o.MaxToolConcurrency = &capture.MaxToolConcurrency
		}
		if o.MaxRecentTurns == nil && capture.MaxRecentTurns > 0 {
			o.MaxRecentTurns = &capture.MaxRecentTurns
			ep.Overrides.MaxRecentTurns = o.MaxRecentTurns
		}
	}
	safeTools, mounts := ep.replayCapabilities()
	requested := len(o.ToolNames)
	if o.ToolNames != nil {
		safe := make([]string, 0, len(safeTools))
		for _, name := range safeTools {
			if slices.Contains(o.ToolNames, name) {
				safe = append(safe, name)
			}
		}
		o.ToolNames = safe
	}
	removedSkills := len(o.SkillNames)
	if o.SkillNames != nil {
		mounts = slices.DeleteFunc(mounts, func(name string) bool { return !slices.Contains(o.SkillNames, name) })
	}
	o.SkillNames = mounts
	computer := false
	o.ComputerAccess = &computer
	ep.Overrides = o
	ep.Observe("replay.context", map[string]any{"history_events": len(in.History), "seeded_memories": len(in.Memories), "excluded_tool_grants": requested - len(o.ToolNames), "excluded_skill_grants": max(0, removedSkills-len(mounts))})
	err = ep.OpenReplay(ctx, o, in.Agent)
	if err == nil {
		err = ep.seedHistory(ctx, in)
	}
	if err == nil {
		ctx, err = ep.replayStateContext(ctx, in)
	}
	if err == nil {
		err = ep.Turn(ctx, attributedText(in.Prompt, in.PromptSpeaker))
	}
	// Only sealed creator suites opt in to grading earlier replies. The
	// driver never receives the oracle or the set of turns under test.
	var intermediate []string
	for _, next := range in.Followups {
		if err != nil {
			break
		}
		if in.CaptureTurns {
			intermediate = append(intermediate, ep.Answer)
		}
		// If the next call is interrupted, the last successful intermediate
		// reply must not become the episode's public final output.
		ep.Answer = ""
		if ep.fixtures != nil {
			ep.fixtures.nextTurn()
		}
		err = ep.Turn(ctx, next)
	}
	result, collectErr := ep.Result()
	result.IntermediateAnswers = intermediate
	if domain && err == nil && collectErr == nil {
		result.PresentationText = trialSpecialistDetail(d.Options.agent.Version, result.PresentationText)
		result.Output, collectErr = json.Marshal(result.PresentationText)
	}
	return result, errors.Join(err, collectErr)
}

func (e *EvalTrial[P]) OpenReplay(ctx context.Context, o engine.RunOverrides, capture *evaltrace.AgentConfig) error {
	return e.Open(ctx, providers.Loopback{}, func(cfg *engine.Config) {
		ConfigureEvalCompaction(cfg, e.Store)
		if capture != nil && e.Options.agent == nil && capture.PromptStatus == "recorded" {
			cfg.Primary.SystemPrompt = capture.SystemPrompt
			cfg.Primary.Persona = capture.Persona
		}
		cfg.Primary.ToolNames, cfg.Primary.SkillNames = e.replayCapabilities()
		if e.fixtures != nil {
			cfg.Tools = e.fixtures
			cfg.Primary.ComputerAccess = false
			cfg.Primary.CodeModeEnabled = false
		}
		if o.ModelRole != "" {
			cfg.Primary.ModelRole = o.ModelRole
		}
		if o.MaxContextTokens != nil {
			cfg.Primary.MaxContextTokens = *o.MaxContextTokens
		}
		if o.MaxSteps != nil {
			cfg.Primary.MaxSteps = *o.MaxSteps
		}
		if o.MaxToolConcurrency != nil {
			cfg.Primary.MaxToolConcurrency = *o.MaxToolConcurrency
		}
	})
}

func (e *EvalTrial[P]) seedHistory(ctx context.Context, in ReplayInput) error {
	for _, line := range in.History {
		event, err := e.Store.AppendEvent(ctx, harness.SessionEvent{ID: contracts.NewID(), Owner: e.Owner, SessionID: e.Session.ID, DotID: e.Session.DotID, Role: line.Role, Modality: api.Text, Text: attributedText(line.Text, line.Speaker)}, e.Session.LastSeq)
		if err != nil {
			return fmt.Errorf("seed scoped evaluation history: %w", err)
		}
		e.Session.LastSeq = event.Seq
	}
	for _, m := range in.Memories {
		if err := e.SeedFact(ctx, m.Text); err != nil {
			return err
		}
	}
	return nil
}

// seedFact loads a case's notebook into its own trial. A selected blueprint
// controls whether the candidate has an agent-local notebook at all.
func (e *EvalTrial[P]) SeedFact(ctx context.Context, text string) error {
	// Notebook retrieval orders ties by ID. Give each trial a private UUID
	// suffix and order the fixture's facts by their observed input position.
	e.mu.Lock()
	defer e.mu.Unlock()
	position := len(e.seededFacts) + 1
	id := fmt.Sprintf("%08x%s", position, e.Session.ID[8:])
	f := harness.Memory{ID: id, Owner: e.Owner, DotID: e.Session.DotID, Scope: harness.UserGlobal, Fact: text}
	if agent := e.Options.agent; agent != nil {
		if agent.Version.MemoryPolicy == registry.NoMemory {
			return nil
		}
		f.AgentID, f.Scope = e.Session.AgentID, harness.AgentScoped
	}
	if err := e.Store.Put(ctx, f); err != nil {
		return err
	}
	if e.seededFacts == nil {
		e.seededFacts = make(map[string]string)
	}
	e.seededFacts[id] = fmt.Sprintf("notebook:fact:%d", position)
	return nil
}

// The original speaker and all document content remain user-authority data.
func attributedText(text string, speaker *harvester.Speaker) string {
	if speaker == nil {
		return text
	}
	b, _ := json.Marshal(struct {
		Speaker *harvester.Speaker `json:"speaker"`
		Body    string             `json:"body"`
	}{speaker, text})
	return string(b)
}

func (e *EvalTrial[P]) replayStateContext(ctx context.Context, in ReplayInput) (context.Context, error) {
	var ledger *plan.Ledger
	if p := in.Plan; p != nil {
		ledger = &plan.Ledger{SessionID: e.Session.ID, Revision: p.Revision, Goal: p.Goal}
		for i, it := range p.Items {
			ledger.Items = append(ledger.Items, plan.Item{ID: it.ID, Position: i + 1, Title: it.Title, Status: it.Status, Required: it.Required, Criteria: it.Criteria, Note: it.Note})
		}
		if err := ledger.Validate(); err != nil {
			return ctx, err
		}
	}
	var canvases string
	if len(in.Canvas) > 0 {
		b, err := json.Marshal(in.Canvas)
		if err != nil {
			return ctx, err
		}
		canvases = "Captured canvas documents (read-only): " + string(b)
	}
	return engine.WithEvaluationDocuments(ctx, ledger, canvases), nil
}

func (e *EvalTrial[P]) replayCapabilities() (tools, mounts []string) {
	if e.fixtures != nil {
		return slices.Clone(e.fixtures.catalog.names), []string{}
	}
	tools = slices.Clone(replayTools)
	mounts = []string{}
	if e.Options.arena && e.Options.agent != nil {
		// Only documentation and references are readable; no computer or
		// skill-script execution handle is attached to a harvested trial.
		tools = append(tools, "load_skills")
		for _, skill := range e.Options.agent.Version.MountedSkills {
			mounts = append(mounts, skill.SkillName)
		}
	}
	return tools, mounts
}
