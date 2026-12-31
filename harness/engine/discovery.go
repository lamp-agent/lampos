package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/builtins"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

var unloadDefinition = providers.ToolDefinition{
	Name: "unload_skills", Description: "Remove skill guidance and its tool activations from this session.",
	Parameters: json.RawMessage(`{"type":"object","required":["skills"],"properties":{"skills":{"type":"array","minItems":1,"maxItems":32,"uniqueItems":true,"items":{"type":"string"}}},"additionalProperties":false}`),
}

type generationKey struct{}
type notesKey struct{}
type generation struct {
	deferred   []tools.Descriptor
	denied     map[string]bool
	allowed    []string
	mcpServers []string
	scoped     bool
	// execute may complete calls concurrently. The caller commits receipts in model order.
	receipts sync.Map
}

type SkillLease struct {
	LoadedAtTurn  int              `json:"loaded_at_turn"`
	LastUsedTurn  int              `json:"last_used_turn"`
	LeaseTTLTurns int              `json:"lease_ttl_turns"`
	LoadCallID    string           `json:"load_call_id"`
	SourceSeq     uint64           `json:"source_seq,omitempty"`
	Mount         api.MountedSkill `json:"mount,omitzero"`
}

type activity struct {
	sourceSeq           uint64
	UntrustedSource     string                      `json:"untrusted_source,omitempty"`
	VerifiedTool        string                      `json:"verified_tool,omitempty"`
	PrivateMemoryResult bool                        `json:"private_memory_result,omitempty"`
	ScriptMemory        *store.ScriptMemory         `json:"memory_script,omitempty"`
	LeaseTTL            int                         `json:"lease_ttl_turns,omitempty"`
	Loaded              []string                    `json:"loaded,omitempty"`
	SkillMounts         map[string]api.MountedSkill `json:"skill_mounts,omitempty"`
	Unloaded            []string                    `json:"unloaded,omitempty"`
	Used                []string                    `json:"used,omitempty"`
	Mounted             []string                    `json:"mounted,omitempty"`
}

type viewState struct {
	Turn    int
	Leases  map[string]SkillLease
	Mounted map[string]bool
}

func newView() *viewState {
	return &viewState{Leases: make(map[string]SkillLease), Mounted: make(map[string]bool)}
}

func (v *viewState) nextTurn() {
	v.Turn++
	clear(v.Mounted)
	for name, lease := range v.Leases {
		if v.Turn-lease.LastUsedTurn >= lease.LeaseTTLTurns {
			delete(v.Leases, name)
		}
	}
}

func (v *viewState) apply(callID string, a activity, ttl int) {
	if a.LeaseTTL > 0 {
		ttl = a.LeaseTTL
	}
	for _, name := range a.Used {
		if lease, ok := v.Leases[name]; ok && lease.Mount == a.SkillMounts[name] {
			lease.LastUsedTurn = v.Turn
			v.Leases[name] = lease
		}
	}
	for _, name := range a.Loaded {
		v.Leases[name] = SkillLease{LoadedAtTurn: v.Turn, LastUsedTurn: v.Turn, LeaseTTLTurns: ttl, LoadCallID: callID, SourceSeq: a.sourceSeq, Mount: a.SkillMounts[name]}
	}
	for _, name := range a.Unloaded {
		delete(v.Leases, name)
	}
	for _, name := range a.Mounted {
		v.Mounted[name] = true
	}
}

type declarations interface {
	DeclaredTools(string) []string
}

func (h *DynamicHarness) definitions(ctx context.Context, s harness.Session, p HarnessProfile) ([]providers.ToolDefinition, error) {
	_, defs, err := h.plan(ctx, s, p, newView(), false)
	return defs, err
}

func (h *DynamicHarness) plan(ctx context.Context, s harness.Session, p HarnessProfile, state *viewState, call bool) (context.Context, []providers.ToolDefinition, error) {
	if !telemetry.Enabled() {
		return h.buildPlan(ctx, s, p, state, call)
	}
	active, span := telemetry.Start(ctx, "plan", telemetry.Operation("plan"))
	stepCtx, defs, err := h.buildPlan(active, s, p, state, call)
	span.SetAttributes(attribute.Int("lamp.plan.available_tools", len(defs)))
	telemetry.End(span, err)
	// The tool generation is needed for dispatch. The completed planning
	// span must not become the parent of later model or tool operations.
	return trace.ContextWithSpan(stepCtx, trace.SpanFromContext(ctx)), defs, err
}

func (h *DynamicHarness) buildPlan(ctx context.Context, s harness.Session, p HarnessProfile, state *viewState, call bool) (context.Context, []providers.ToolDefinition, error) {
	if err := h.checkAgentRevision(ctx, s, p); err != nil {
		return ctx, nil, err
	}
	g := &generation{scoped: p.scoped, mcpServers: p.mcpServers, allowed: p.ToolNames}
	if p.scoped {
		g.denied = make(map[string]bool)
	}
	ctx = context.WithValue(ctx, generationKey{}, g)
	available, registered, err := h.listAvailable(ctx, s, p, g.denied)
	if err != nil {
		return ctx, nil, err
	}
	if call {
		unavailableOnCall := func(d providers.ToolDefinition) bool {
			return d.Name == "run_skill_script" || hands.PersonalTool(d.Name)
		}
		available = slices.DeleteFunc(available, unavailableOnCall)
		registered = slices.DeleteFunc(registered, unavailableOnCall)
	}
	byName := make(map[string]tools.Descriptor)
	var catalog []tools.Descriptor
	eagerCount := len(available)
	if !call && h.cfg.CodeMode != nil && p.CodeModeEnabled && p.grants("run_tool_script") {
		eagerCount++
	}
	loadAll := eagerCount <= h.cfg.ActiveToolThreshold
	isShadow, err := shadowTool(ctx, s, "")
	if err != nil {
		return ctx, nil, err
	}
	if !loadAll && !isShadow {
		switch source := h.cfg.Tools.(type) {
		case tools.ScopedCatalog:
			catalog, err = source.CatalogFor(ctx, s.Owner, registered)
		case tools.Catalog:
			catalog, err = source.Catalog(ctx, s.Owner)
		}
	}
	if err != nil {
		return ctx, nil, err
	}
	for _, d := range catalog {
		byName[d.Name] = d
	}
	mount := make(map[string]bool)
	for name := range state.Mounted {
		mount[name] = true
	}
	if claims, ok := h.skillRegistry(p).(declarations); ok {
		for name := range visibleLeases(state, p) {
			for _, tool := range claims.DeclaredTools(name) {
				mount[tool] = true
			}
		}
	}
	// Under threshold preserve existing discoverability and the exact provider schemas.
	seen := make(map[string]bool)
	var defs []providers.ToolDefinition
	for _, d := range available {
		if seen[d.Name] {
			return ctx, nil, fmt.Errorf("%w: duplicate tool name %q", api.ErrInvalid, d.Name)
		}
		seen[d.Name] = true
		m := byName[d.Name]
		if loadAll || builtin(d.Name) || m.AlwaysLoaded || slices.Contains(p.eagerTools, d.Name) || mount[d.Name] {
			defs = append(defs, d)
			continue
		}
		m.Name = d.Name
		if m.Summary == "" {
			m.Summary = d.Description
		}
		m.Summary = strings.Join(strings.Fields(m.Summary), " ")
		runes := []rune(m.Summary)
		if len(runes) > 160 {
			m.Summary = string(runes[:159]) + "…"
		}
		g.deferred = append(g.deferred, m)
	}
	slices.SortFunc(g.deferred, func(a, b tools.Descriptor) int {
		return strings.Compare(a.Name, b.Name)
	})
	if len(g.deferred) > 0 && p.grants("search_tools") {
		var b strings.Builder
		b.WriteString("Search this authorized catalog to mount matching schemas for this turn.\n")
		for _, d := range g.deferred {
			fmt.Fprintf(&b, "%s: %s\n", d.Name, d.Summary)
		}
		defs = append(defs, providers.ToolDefinition{Name: "search_tools", Description: b.String(), Parameters: json.RawMessage(`{"type":"object","required":["query"],"properties":{"query":{"type":"string","minLength":1,"maxLength":256},"limit":{"type":"integer","minimum":1,"maximum":16}},"additionalProperties":false}`)})
	}
	if !call {
		defs, err = h.addCodeMode(s, p, defs)
		if ctx.Value(interactiveRunKey{}) == true && !h.cfg.DisableUserQuestions {
			defs = append(defs, askUserTool)
		}
	}
	slices.SortFunc(defs, func(a, b providers.ToolDefinition) int { return strings.Compare(a.Name, b.Name) })
	return ctx, defs, err
}

func searchTools(ctx context.Context, arguments string) (json.RawMessage, error) {
	var q struct {
		Query string `json:"query"`
		Limit int    `json:"limit"`
	}
	if err := builtins.ParseArgs(arguments, &q); err != nil {
		return nil, err
	}
	g, _ := ctx.Value(generationKey{}).(*generation)
	if g == nil {
		return nil, api.ErrForbidden
	}
	exact := strings.ToLower(strings.TrimSpace(q.Query))
	if g.scoped && (g.denied[exact] || builtin(exact) && !slices.Contains(g.allowed, exact)) {
		return nil, api.ErrUnauthorizedForAgent
	}
	if g.scoped && strings.HasPrefix(exact, "mcp_") {
		namespace, _, qualified := strings.Cut(strings.TrimPrefix(exact, "mcp_"), "__")
		if namespace != "" && !slices.ContainsFunc(g.mcpServers, func(s string) bool { return strings.EqualFold(s, namespace) }) {
			return nil, api.ErrUnauthorizedForAgent
		}
		if qualified && !slices.ContainsFunc(g.allowed, func(name string) bool { return strings.HasPrefix(strings.ToLower(name), exact) }) {
			return nil, api.ErrUnauthorizedForAgent
		}
	}
	if q.Limit == 0 {
		q.Limit = 5
	}
	terms := strings.Fields(strings.ToLower(q.Query))
	if len(terms) == 0 || q.Limit < 1 || q.Limit > 16 {
		return nil, api.ErrInvalid
	}
	var names []string
	for _, d := range g.deferred {
		if strings.EqualFold(q.Query, d.Name) {
			names = []string{d.Name}
			break
		}
	}
	if len(names) == 0 {
		for _, d := range g.deferred {
			hay := strings.ToLower(d.Name + " " + d.Summary)
			if !slices.ContainsFunc(terms, func(t string) bool {
				return !strings.Contains(hay, t)
			}) {
				names = append(names, d.Name)
				if len(names) == q.Limit {
					break
				}
			}
		}
	}
	return json.Marshal(struct {
		Mounted []string `json:"mounted"`
	}{names})
}

// A script runs one fresh synchronous VM per invocation. Its private slice
// records successful nested calls for the same skill-use accounting as native calls.
func noteTool(ctx context.Context, name string) {
	if notes, ok := ctx.Value(notesKey{}).(*[]string); ok {
		*notes = append(*notes, name)
	}
}

func (h *DynamicHarness) recordActivity(ctx context.Context, p HarnessProfile, c providers.ToolCall, raw json.RawMessage, used []string, verified bool) {
	g, _ := ctx.Value(generationKey{}).(*generation)
	if g == nil {
		return
	}
	var a activity
	switch c.Name {
	case "load_skills":
		a.LeaseTTL = h.cfg.LeaseTTLTurns
		var q struct {
			Skills []struct {
				Name string `json:"skill_name"`
			} `json:"skills"`
		}
		_ = json.Unmarshal([]byte(c.Arguments), &q)
		for _, x := range q.Skills {
			if slices.Contains(p.SkillNames, x.Name) {
				a.Loaded = append(a.Loaded, x.Name)
			}
		}
	case "unload_skills", "search_tools":
		_ = json.Unmarshal(raw, &a)
	case "run_skill_script", "inspect_skill_script":
		var q struct {
			Skill string `json:"skill"`
		}
		_ = json.Unmarshal([]byte(c.Arguments), &q)
		a.Used = append(a.Used, q.Skill)
	}
	// This marker is derived from the dispatch outcome, never the tool body.
	a.VerifiedTool = ""
	// Replayed inner calls use the same host-side record as fresh work.
	// Privacy survives the loss of workflow verification in tainted turns.
	a.ScriptMemory = nil
	if c.Name == "run_tool_script" && slices.ContainsFunc(used, memory.PrivateTool) {
		a.ScriptMemory = &store.ScriptMemory{}
	}
	a.PrivateMemoryResult = memory.PrivateTool(c.Name) || a.ScriptMemory != nil
	if verified {
		a.VerifiedTool = c.Name
	}
	if decl, ok := h.skillRegistry(p).(declarations); ok {
		for _, name := range p.SkillNames {
			tools := decl.DeclaredTools(name)
			if slices.Contains(tools, c.Name) || slices.ContainsFunc(used, func(n string) bool {
				return slices.Contains(tools, n)
			}) {
				a.Used = append(a.Used, name)
			}
		}
	}
	if a.VerifiedTool != "" || a.PrivateMemoryResult || len(a.Loaded)+len(a.Used)+len(a.Mounted)+len(a.Unloaded) > 0 {
		if p.scoped && len(a.Loaded)+len(a.Used) > 0 {
			a.SkillMounts = make(map[string]api.MountedSkill)
			for _, names := range [][]string{a.Loaded, a.Used} {
				for _, name := range names {
					if m, ok := p.skillMounts[name]; ok {
						a.SkillMounts[name] = m
					}
				}
			}
		}
		g.receipts.Store(c.ID, a)
	}
}

func receipt(ctx context.Context, id string) activity {
	g, _ := ctx.Value(generationKey{}).(*generation)
	if g != nil {
		if a, ok := g.receipts.Load(id); ok {
			return a.(activity)
		}
	}
	return activity{}
}
