package registry

import (
	"context"
	_ "embed"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/catalog"
	"github.com/lamp-agent/lampos/harness/skills/bundler"
	"github.com/lamp-agent/lampos/providers"
)

const reportSkill = "lamp-research-report"
const inventorySkill = "lamp-workspace-inventory"

//go:embed builtin/lamp-research-report/SKILL.md
var reportGuide string

//go:embed builtin/lamp-research-report/references/input.md
var reportInput string

//go:embed builtin/lamp-research-report/scripts/report.py
var reportScript string

//go:embed builtin/lamp-workspace-inventory/SKILL.md
var inventoryGuide string

//go:embed builtin/lamp-workspace-inventory/references/output.md
var inventoryOutput string

//go:embed builtin/lamp-workspace-inventory/scripts/inventory.py
var inventoryScript string

// BuiltinSkillPackages returns a fresh copy of the release's trusted packages.
func BuiltinSkillPackages() map[string]map[string]string {
	packages := map[string]map[string]string{
		reportSkill:    {"SKILL.md": reportGuide, "references/input.md": reportInput, "scripts/report.py": reportScript},
		inventorySkill: {"SKILL.md": inventoryGuide, "references/output.md": inventoryOutput, "scripts/inventory.py": inventoryScript},
	}
	// All six embedded assets are text. This also canonicalizes the documentation
	// on checkouts with autocrlf; third-party bundle references remain byte-exact.
	for _, files := range packages {
		for name, content := range files {
			files[name] = strings.ReplaceAll(content, "\r\n", "\n")
		}
	}
	maps.Copy(packages, catalog.BuiltinSkillPackages())
	return packages
}

// Hash and validate immutable embedded assets once per process; every caller still
// receives its own copy of all mutable policy fields.
var builtinRelease = sync.OnceValues(buildBuiltinRelease)

func Builtins() ([]Seed, error) {
	release, err := builtinRelease()
	if err != nil {
		return nil, err
	}
	out := slices.Clone(release)
	for i := range out {
		out[i].Version = cloneVersion(out[i].Version)
	}
	return out, nil
}

func buildBuiltinRelease() ([]Seed, error) {
	mounts := make(map[string]MountedSkill)
	for name, files := range BuiltinSkillPackages() {
		archive, err := bundler.Build(context.Background(), name, files)
		if err != nil {
			return nil, fmt.Errorf("build system skill %s: %w", name, err)
		}
		mounts[name] = MountedSkill{SkillName: name, BundleDigest: archive.Digest, AutoExposeReferences: true}
	}
	dot := Version{
		AgentID: DefaultAgentID, Version: 1,
		SystemPrompt:       "You are Lumi, a personal companion for everyday tasks. Delegate research or workspace tasks to the appropriate specialist.",
		ModelRoleOverrides: map[string]providers.Role{},
		HarnessDefaults:    HarnessDefaults{MaxRecentTurns: 10, MaxSteps: 8, CodeModeEnabled: true, SyncCallContext: true},
		ToolPolicy: ToolPolicy{
			AlwaysLoadedTools: []string{"search_memory", "spawn_subagent"},
			AllowedTools:      []string{"canvas_create", "canvas_patch", "canvas_read", "generate_media", "plan_write", "plan_update", "schedule_wakeup", "list_wakeups", "cancel_wakeup", "spawn_swarm", "get_task_status", "read_artifact", "save_memory", "search_memory", "search_tools", "spawn_subagent", "unload_skills", "web_fetch", "web_search"},
			AllowedMCPServers: []string{},
		},
		MountedSkills: []MountedSkill{}, SandboxPolicy: PersonalComputer, MemoryPolicy: GlobalAndAgent,
		HandoffAgentIDs: []string{"computer-operator", "deep-researcher"},
	}
	research := Version{
		AgentID: "deep-researcher", Version: 1,
		SystemPrompt:       "Investigate the user's research question. Use original sources when available, link each substantive finding to evidence, and identify questions the sources leave open.",
		ModelRoleOverrides: map[string]providers.Role{"chat": providers.Worker},
		HarnessDefaults:    HarnessDefaults{MaxRecentTurns: 50, MaxSteps: 16, CodeModeEnabled: true},
		ToolPolicy: ToolPolicy{
			AlwaysLoadedTools: []string{"load_skills", "web_fetch", "web_search"},
			AllowedTools:      []string{"load_skills", "read_artifact", "run_skill_script", "run_tool_script", "save_memory", "search_memory", "search_tools", "unload_skills", "web_fetch", "web_search"},
			AllowedMCPServers: []string{},
		},
		MountedSkills: []MountedSkill{mounts[reportSkill]}, SandboxPolicy: EphemeralOnly, MemoryPolicy: AgentOnly,
		HandoffAgentIDs: []string{},
	}
	operator := Version{
		AgentID: "computer-operator", Version: 4,
		SystemPrompt:       "Help the user work with files, applications and browser pages on their personal computer. Keep task outputs in the session workspace and report the paths and checks performed.",
		ModelRoleOverrides: map[string]providers.Role{"chat": providers.Worker},
		HarnessDefaults:    HarnessDefaults{MaxRecentTurns: 50, MaxSteps: 16, CodeModeEnabled: true},
		ToolPolicy: ToolPolicy{
			AlwaysLoadedTools: []string{"computer_browser_snapshot", "computer_desktop_snapshot", "computer_terminal", "load_skills"},
			AllowedTools: []string{
				"computer_browser_click", "computer_browser_navigate", "computer_browser_screenshot", "computer_browser_snapshot", "computer_browser_type",
				"computer_browser_select", "computer_browser_press", "computer_browser_download", "computer_browser_extract",
				"computer_browser_hover", "computer_browser_scroll", "computer_desktop_snapshot", "computer_desktop_action",
				"computer_exec", "computer_install", "computer_terminal", "expose_port", "list_ports", "load_skills", "read_artifact", "run_skill_script",
				"run_tool_script", "save_memory", "search_memory", "search_tools", "unload_skills",
			},
			AllowedMCPServers: []string{},
		},
		MountedSkills: []MountedSkill{mounts[inventorySkill]}, SandboxPolicy: PersonalComputer, MemoryPolicy: AgentOnly,
		HandoffAgentIDs: []string{},
	}
	var seeds []Seed
	for _, version := range []Version{dot, research, operator} {
		archetype := TaskSpecialist
		if version.AgentID == DefaultAgentID {
			archetype = Companion
		}
		seeds = append(seeds, Seed{
			Definition: Definition{ID: version.AgentID, Archetype: archetype, Visibility: System, Status: Active, LatestVersion: version.Version},
			Version:    version,
		})
	}
	specs, err := catalog.Builtins()
	if err != nil {
		return nil, err
	}
	for _, sp := range specs {
		mount, ok := mounts[sp.SkillName]
		if !ok || mount.BundleDigest != sp.BundleDigest {
			return nil, fmt.Errorf("%w: missing specialist skill %s", api.ErrInvalid, sp.SkillName)
		}
		seeds = append(seeds, Seed{Definition: Definition{ID: sp.ID, Archetype: TaskSpecialist, Visibility: PublicPlatform, OwnerUserID: System, Status: Active, LatestVersion: sp.Version},
			Version: Version{AgentID: sp.ID, Version: sp.Version, SystemPrompt: sp.SystemPrompt, ModelRoleOverrides: map[string]providers.Role{"chat": providers.Worker},
				HarnessDefaults: HarnessDefaults{MaxRecentTurns: 10, MaxSteps: sp.MaxSteps, CodeModeEnabled: sp.CodeModeEnabled},
				ToolPolicy:      ToolPolicy{AllowedTools: sp.AllowedTools, AlwaysLoadedTools: sp.AlwaysLoadedTools},
				SandboxPolicy:   sp.SandboxPolicy, MemoryPolicy: sp.MemoryPolicy, MountedSkills: []MountedSkill{mount},
				DelegationContract: &api.DelegationContract{InputSchema: sp.InputSchema, OutputSchema: sp.OutputSchema, MaxSummaryTokens: sp.MaxSummaryTokens}}})
	}
	return prepareSeeds(seeds)
}
