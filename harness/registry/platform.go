package registry

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/providers"
)

// GrantsHandoff compares the requested channel, not merely the resolved
// revision. A pinned delegation cannot be changed into a floating one.
func GrantsHandoff(refs []string, id string, pin int) bool {
	for _, ref := range refs {
		base, n, err := api.ParseAgentReference(ref)
		if err == nil && base == id && n == pin {
			return true
		}
	}
	return false
}

func grantsSelf(refs []string, id string) bool {
	for _, ref := range refs {
		base, _, _ := api.ParseAgentReference(ref)
		if base == id {
			return true
		}
	}
	return false
}

func normalizeHandoffs(refs []string) ([]string, error) {
	if len(refs) > 256 {
		return nil, api.ErrInvalid
	}
	result := make([]string, 0, len(refs))
	seen := make(map[string]bool, len(refs))
	for _, ref := range refs {
		id, pin, err := api.ParseAgentReference(ref)
		if err != nil {
			return nil, err
		}
		// Bare and @stable represent the same channel. Canonicalize for storage and
		// seed comparisons, while preserving each separately authorized version pin.
		if pin == 0 {
			ref = id
		}
		if !seen[ref] {
			result = append(result, ref)
			seen[ref] = true
		}
	}
	slices.Sort(result)
	return result, nil
}

// Immutable schemas share a bounded cache across registry resolutions.
var contractSchemas tools.SchemaCache

func normalizeContract(c *api.DelegationContract) error {
	if c == nil {
		return nil
	}
	if c.MaxSummaryTokens == 0 {
		c.MaxSummaryTokens = 800
	}
	if c.MaxSummaryTokens < 1 || c.MaxSummaryTokens > 8192 {
		return fmt.Errorf("%w: summary token budget", api.ErrInvalid)
	}
	for _, schema := range []*json.RawMessage{&c.InputSchema, &c.OutputSchema} {
		if len(*schema) > 64<<10 || !json.Valid(*schema) {
			return api.ErrInvalid
		}
		var obj map[string]any
		dec := json.NewDecoder(bytes.NewReader(*schema))
		dec.UseNumber()
		if dec.Decode(&obj) != nil || obj["type"] != "object" {
			return fmt.Errorf("%w: expected object schema", api.ErrInvalid)
		}
		canonical, err := json.Marshal(obj)
		if err != nil {
			return api.ErrInvalid
		}
		if err := contractSchemas.ValidateDefinition(providers.ToolDefinition{Name: "specialist_contract", Parameters: canonical}); err != nil {
			return err
		}
		*schema = canonical
	}
	return nil
}

// A pin preserves its prompt, contract and approved behavior. The active
// release can revoke permissions and tighten constraints, never widen them.
func pinnedPlatformVersion(active, pin Version) Version {
	if active.Version == pin.Version {
		return cloneVersion(active)
	}
	v := cloneVersion(pin)
	intersect := func(granted, current []string) []string {
		return slices.DeleteFunc(granted, func(x string) bool { return !slices.Contains(current, x) })
	}
	v.ToolPolicy.AllowedTools = intersect(v.ToolPolicy.AllowedTools, active.ToolPolicy.AllowedTools)
	v.ToolPolicy.AlwaysLoadedTools = intersect(v.ToolPolicy.AlwaysLoadedTools, v.ToolPolicy.AllowedTools)
	v.ToolPolicy.AllowedMCPServers = intersect(v.ToolPolicy.AllowedMCPServers, active.ToolPolicy.AllowedMCPServers)
	v.ToolPolicy.ConnectorScopes = intersectConnectorScopes(v.ToolPolicy.ConnectorScopes, active.ToolPolicy.ConnectorScopes)
	v.HandoffAgentIDs = intersect(v.HandoffAgentIDs, active.HandoffAgentIDs)
	v.AllowedEgressDomains = intersect(v.AllowedEgressDomains, active.AllowedEgressDomains)
	v.MountedSkills = slices.DeleteFunc(v.MountedSkills, func(m MountedSkill) bool { return !slices.Contains(active.MountedSkills, m) })
	v.IFCPolicy = RestrictIFCPolicy(pin.IFCPolicy, active.IFCPolicy)
	v.BlockUnaligned = pin.BlockUnaligned || active.BlockUnaligned
	if pin.SandboxPolicy != active.SandboxPolicy {
		v.SandboxPolicy = NoSandbox
	}
	if pin.MemoryPolicy != active.MemoryPolicy {
		if active.MemoryPolicy == NoMemory || pin.MemoryPolicy == NoMemory {
			v.MemoryPolicy = NoMemory
		} else {
			v.MemoryPolicy = AgentOnly
		}
	}
	v.RemoteTools = nil
	a, b := &v.HarnessDefaults, active.HarnessDefaults
	a.CodeModeEnabled = a.CodeModeEnabled && b.CodeModeEnabled
	a.MaxRecentTurns = min(a.MaxRecentTurns, b.MaxRecentTurns)
	a.MaxSteps = min(a.MaxSteps, b.MaxSteps)
	a.SyncCallContext = a.SyncCallContext && b.SyncCallContext
	tighter := func(x, y int64) int64 {
		if x == 0 || y > 0 && y < x {
			return y
		}
		return x
	}
	a.MaxRunTokens = tighter(a.MaxRunTokens, b.MaxRunTokens)
	a.MaxRunSteps = tighter(a.MaxRunSteps, b.MaxRunSteps)
	a.MaxRunToolCalls = tighter(a.MaxRunToolCalls, b.MaxRunToolCalls)
	a.DailyTokenQuota = tighter(a.DailyTokenQuota, b.DailyTokenQuota)
	return v
}
