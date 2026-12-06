package registry

import (
	"fmt"
	"maps"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/providers"
)

var toolName = regexp.MustCompile("^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$")
var mcpServer = regexp.MustCompile("^[A-Za-z][A-Za-z0-9-]{0,19}$")

func validText(s string, max int) bool {
	return len(s) <= max && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

// checkExpectedVersion compares an optional publication precondition under the write lock.
func checkExpectedVersion(current int, expected []int) error {
	if len(expected) == 0 {
		return nil
	}
	if len(expected) != 1 || expected[0] <= 0 {
		return api.ErrInvalid
	}
	if current != expected[0] {
		return api.ErrConflict
	}
	return nil
}
func validateInstall(id string, o InstallOptions) error {
	if api.IsSystemAgentID(id) {
		return ErrUnauthorizedForAgent
	}
	if !api.ValidAgentID(id) || o.ExpectedVersion < 0 || !validText(o.CustomPersonaOverride, 8192) {
		return fmt.Errorf("%w: invalid agent binding", api.ErrInvalid)
	}
	return nil
}
func sortedNames(in []string, valid func(string) bool) ([]string, error) {
	if len(in) > 256 {
		return nil, fmt.Errorf("%w: too many agent policy names", api.ErrInvalid)
	}
	names := append([]string{}, in...)
	for _, name := range names {
		if !valid(name) {
			return nil, fmt.Errorf("%w: invalid agent policy name", api.ErrInvalid)
		}
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}

// NormalizeToolNames validates exact tool identifiers used in grants and approval policies.
func NormalizeToolNames(names []string) ([]string, error) {
	return sortedNames(names, toolName.MatchString)
}

// NormalizeEgressDomains only accepts exact hosts. Return a fresh canonical
// list so callers cannot mutate the policy held by the registry.
func NormalizeEgressDomains(domains []string) ([]string, error) {
	if len(domains) > ifc.MaxTrustedDomains {
		return nil, fmt.Errorf("%w: too many allowed egress domains", api.ErrInvalid)
	}
	out := make([]string, len(domains))
	for i, host := range domains {
		domain, ok := ifc.NormalizeDomain(host)
		if !ok {
			return nil, fmt.Errorf("%w: invalid allowed egress domain", api.ErrInvalid)
		}
		out[i] = domain
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

func cloneVersion(v Version) Version {
	if v.DelegationContract != nil {
		c := *v.DelegationContract
		c.InputSchema = slices.Clone(c.InputSchema)
		c.OutputSchema = slices.Clone(c.OutputSchema)
		v.DelegationContract = &c
	}
	if v.SpecialistBadge != nil {
		b := *v.SpecialistBadge
		v.SpecialistBadge = &b
	}
	v.ModelRoleOverrides = maps.Clone(v.ModelRoleOverrides)
	v.ToolPolicy.AlwaysLoadedTools = slices.Clone(v.ToolPolicy.AlwaysLoadedTools)
	v.ToolPolicy.AllowedTools = slices.Clone(v.ToolPolicy.AllowedTools)
	v.ToolPolicy.AllowedMCPServers = slices.Clone(v.ToolPolicy.AllowedMCPServers)
	v.ToolPolicy.ConnectorScopes = maps.Clone(v.ToolPolicy.ConnectorScopes)
	for provider, scopes := range v.ToolPolicy.ConnectorScopes {
		v.ToolPolicy.ConnectorScopes[provider] = slices.Clone(scopes)
	}
	v.MountedSkills = slices.Clone(v.MountedSkills)
	v.HandoffAgentIDs = slices.Clone(v.HandoffAgentIDs)
	v.AllowedEgressDomains = slices.Clone(v.AllowedEgressDomains)
	v.RemoteTools = slices.Clone(v.RemoteTools)
	for i := range v.RemoteTools {
		v.RemoteTools[i].Headers = maps.Clone(v.RemoteTools[i].Headers)
		v.RemoteTools[i].ParametersSchema = slices.Clone(v.RemoteTools[i].ParametersSchema)
	}
	return v
}

// prepareVersion normalizes an unnumbered publication. Version numbers and timestamps belong to the store.
func prepareVersion(id string, v Version) (Version, error) {
	if !api.ValidAgentID(id) || v.AgentID != "" && v.AgentID != id || v.Version != 0 || !v.CreatedAt.IsZero() {
		return Version{}, fmt.Errorf("%w: invalid publication identity", api.ErrInvalid)
	}
	if !validText(v.SystemPrompt, 64<<10) || strings.TrimSpace(v.SystemPrompt) == "" {
		return Version{}, fmt.Errorf("%w: system prompt is required", api.ErrInvalid)
	}
	v = cloneVersion(v)
	if v.SpecialistBadge != nil && !api.IsSystemAgentID(id) {
		return Version{}, ErrUnauthorizedForAgent
	}
	if api.IsSystemAgentID(id) && v.DelegationContract == nil {
		return Version{}, api.ErrInvalid
	}
	if err := normalizeContract(v.DelegationContract); err != nil {
		return Version{}, err
	}
	l := quota.Limits{AgentDailyTokens: v.HarnessDefaults.DailyTokenQuota, MaxRunTokens: v.HarnessDefaults.MaxRunTokens,
		MaxRunSteps: v.HarnessDefaults.MaxRunSteps, MaxRunToolCalls: v.HarnessDefaults.MaxRunToolCalls}
	if err := l.Validate(); err != nil {
		return Version{}, err
	}
	if len(v.RemoteTools) > 32 {
		return Version{}, fmt.Errorf("%w: at most 32 remote tools", api.ErrInvalid)
	}
	if v.RemoteTools == nil {
		v.RemoteTools = []api.RemoteToolSpec{}
	}
	slices.SortFunc(v.RemoteTools, func(a, b api.RemoteToolSpec) int { return strings.Compare(a.Name, b.Name) })
	var remoteSchemas tools.SchemaCache
	for i, t := range v.RemoteTools {
		if err := api.ValidateRemoteToolSpec(t); err != nil || i > 0 && t.Name == v.RemoteTools[i-1].Name || tools.ReservedName(t.Name) {
			return Version{}, fmt.Errorf("%w: invalid remote tool binding", api.ErrInvalid)
		}
		if err := remoteSchemas.ValidateDefinition(providers.ToolDefinition{Name: t.Name, Parameters: t.ParametersSchema}); err != nil {
			return Version{}, err
		}
	}
	v.AgentID = id
	if v.HarnessDefaults.MaxRecentTurns == 0 {
		v.HarnessDefaults.MaxRecentTurns = 10
	}
	if v.HarnessDefaults.MaxSteps == 0 {
		v.HarnessDefaults.MaxSteps = 8
	}
	if v.HarnessDefaults.MaxRecentTurns < 1 || v.HarnessDefaults.MaxRecentTurns > 1000 || v.HarnessDefaults.MaxSteps < 1 || v.HarnessDefaults.MaxSteps > 1000 {
		return Version{}, fmt.Errorf("%w: invalid blueprint limits", api.ErrInvalid)
	}
	if v.SandboxPolicy == "" {
		v.SandboxPolicy = NoSandbox
	}
	if v.MemoryPolicy == "" {
		v.MemoryPolicy = NoMemory
	}
	if v.IFCPolicy == "" {
		v.IFCPolicy = api.IFCStrictHITL
	}
	if !api.ValidIFCPolicy(v.IFCPolicy) {
		return Version{}, fmt.Errorf("%w: invalid IFC policy", api.ErrInvalid)
	}
	if !slices.Contains([]string{NoSandbox, EphemeralOnly, PersonalComputer, ClientEdge, HybridEdgeCloud}, v.SandboxPolicy) ||
		!slices.Contains([]string{NoMemory, AgentOnly, GlobalAndAgent}, v.MemoryPolicy) {
		return Version{}, fmt.Errorf("%w: invalid sandbox or memory policy", api.ErrInvalid)
	}
	if v.ModelRoleOverrides == nil {
		v.ModelRoleOverrides = map[string]providers.Role{}
	}
	if tier := v.HarnessDefaults.ModelTier; tier != "" {
		role := v.ModelRoleOverrides["chat"]
		if !tier.Valid() || api.IsSystemAgentID(id) || role != "" && role != providers.DotChat {
			return Version{}, fmt.Errorf("%w: model tier requires a dot.chat route", api.ErrInvalid)
		}
	}
	for driver, role := range v.ModelRoleOverrides {
		switch driver {
		case "chat":
			if role != providers.DotChat && role != providers.Worker && role != providers.Judge && role != providers.Compactor {
				return Version{}, fmt.Errorf("%w: unsupported chat role", api.ErrInvalid)
			}
		case "realtime":
			if role != providers.DotRealtime {
				return Version{}, fmt.Errorf("%w: unsupported realtime role", api.ErrInvalid)
			}
		default:
			return Version{}, fmt.Errorf("%w: unsupported model role override", api.ErrInvalid)
		}
	}
	p := &v.ToolPolicy
	var err error
	if v.AllowedEgressDomains, err = NormalizeEgressDomains(v.AllowedEgressDomains); err != nil {
		return Version{}, err
	}
	if p.AlwaysLoadedTools, err = NormalizeToolNames(p.AlwaysLoadedTools); err != nil {
		return Version{}, err
	}
	if p.AllowedTools, err = NormalizeToolNames(p.AllowedTools); err != nil {
		return Version{}, err
	}
	if p.AllowedMCPServers, err = sortedNames(p.AllowedMCPServers, mcpServer.MatchString); err != nil {
		return Version{}, err
	}
	if len(p.ConnectorScopes) > 5 {
		return Version{}, fmt.Errorf("%w: too many connector providers", api.ErrInvalid)
	}
	for provider, scopes := range p.ConnectorScopes {
		if !api.ValidConnectorProvider(provider) || len(scopes) == 0 {
			return Version{}, fmt.Errorf("%w: invalid connector grant", api.ErrInvalid)
		}
		p.ConnectorScopes[provider], err = api.NormalizeConnectorScopes(scopes)
		if err != nil {
			return Version{}, err
		}
	}
	if v.HandoffAgentIDs, err = normalizeHandoffs(v.HandoffAgentIDs); err != nil {
		return Version{}, err
	}
	if grantsSelf(v.HandoffAgentIDs, id) {
		return Version{}, fmt.Errorf("%w: self handoff", api.ErrInvalid)
	}
	if len(v.MountedSkills) > 128 {
		return Version{}, fmt.Errorf("%w: too many mounted skills", api.ErrInvalid)
	}
	if v.MountedSkills == nil {
		v.MountedSkills = []MountedSkill{}
	}
	slices.SortFunc(v.MountedSkills, func(a, b MountedSkill) int { return strings.Compare(a.SkillName, b.SkillName) })
	for i, m := range v.MountedSkills {
		if !skillbundle.ValidName(m.SkillName) || !skillbundle.ValidDigest(m.BundleDigest) || i > 0 && v.MountedSkills[i-1].SkillName == m.SkillName {
			return Version{}, fmt.Errorf("%w: invalid or duplicate pinned skill", api.ErrInvalid)
		}
	}
	return v, nil
}

func prepareCreate(owner api.Scope, d Definition, v Version) (Definition, Version, error) {
	if err := owner.Validate(); err != nil {
		return Definition{}, Version{}, err
	}
	if api.IsSystemAgentID(d.ID) || d.Visibility == PublicPlatform {
		return Definition{}, Version{}, ErrUnauthorizedForAgent
	}
	if d.Visibility == "" {
		d.Visibility = Private
	}
	if d.Archetype == "" {
		d.Archetype = TaskSpecialist
	}
	if d.OwnerUserID != "" || d.LatestVersion != 0 || d.Status != "" || !d.CreatedAt.IsZero() || !d.UpdatedAt.IsZero() || d.Visibility != Public && d.Visibility != Private ||
		d.Archetype != TaskSpecialist && d.Archetype != Companion {
		return Definition{}, Version{}, fmt.Errorf("%w: invalid agent definition", api.ErrInvalid)
	}
	if slices.Contains([]string{DefaultAgentID, "deep-researcher", "computer-operator"}, d.ID) {
		return Definition{}, Version{}, ErrUnauthorizedForAgent
	}
	v, err := prepareVersion(d.ID, v)
	if err != nil {
		return Definition{}, Version{}, err
	}
	d.OwnerUserID = owner.UserID
	d.Status = Active
	d.LatestVersion = 1
	v.Version = 1
	return d, v, nil
}
func prepareSeeds(seeds []Seed) ([]Seed, error) {
	out := make([]Seed, 0, len(seeds))
	seen := map[string]bool{}
	for _, s := range seeds {
		d, v := s.Definition, s.Version
		if v.SpecialistBadge != nil {
			return nil, fmt.Errorf("%w: benchmark evidence comes from a promotion", api.ErrInvalid)
		}
		if d.LatestVersion < 0 || v.Version < 0 || max(d.LatestVersion, v.Version) > math.MaxInt32 ||
			d.LatestVersion != 0 && v.Version != 0 && d.LatestVersion != v.Version {
			return nil, fmt.Errorf("%w: invalid system seed revision", api.ErrInvalid)
		}
		if api.IsSystemAgentID(d.ID) {
			if d.Visibility != PublicPlatform || d.Archetype != TaskSpecialist || d.OwnerUserID != "" && d.OwnerUserID != System {
				return nil, api.ErrInvalid
			}
			d.OwnerUserID = System
		} else if d.Visibility != System || d.OwnerUserID != "" {
			return nil, api.ErrInvalid
		}
		if seen[d.ID] || d.Archetype != TaskSpecialist && d.Archetype != Companion ||
			d.Status != "" && d.Status != Active || !d.CreatedAt.IsZero() || !d.UpdatedAt.IsZero() {
			return nil, fmt.Errorf("%w: invalid system seed", api.ErrInvalid)
		}
		seen[d.ID] = true
		revision := max(1, d.LatestVersion, v.Version)
		v.Version = 0
		v, err := prepareVersion(d.ID, v)
		if err != nil {
			return nil, err
		}
		d.LatestVersion, d.Status, v.Version = revision, Active, revision
		out = append(out, Seed{d, v})
	}
	return out, nil
}

// seedAdvances compares canonical policies after acquiring the definition's write lock.
func seedAdvances(incoming, current Version) (bool, error) {
	if incoming.Version != current.Version {
		return incoming.Version > current.Version, nil
	}
	incoming.CreatedAt = current.CreatedAt
	// Benchmark evidence is attached by a promotion and is never written by seeding.
	current.SpecialistBadge = nil
	if err := normalizeContract(current.DelegationContract); err != nil {
		return false, err
	}
	if !reflect.DeepEqual(current, incoming) {
		return false, fmt.Errorf("%w: builtin %s@%d has different published content", api.ErrConflict, incoming.AgentID, incoming.Version)
	}
	return false, nil
}
