// Package builtins defines the trusted, versioned platform release. These are
// deployment assets. Tenant configuration cannot add or replace a definition.
package builtins

import "github.com/lamp-agent/lampos/api"

type Blueprint struct {
	ID, DisplayName, Description, Track                  string
	Version, MaxSteps                                    int
	SystemPrompt, SkillName, SandboxPolicy, MemoryPolicy string
	AllowedTools, AlwaysLoadedTools                      []string
	CodeModeEnabled                                      bool
}

// V1 constructs independent values so a caller can safely narrow its copy.
func V1() []Blueprint {
	return []Blueprint{
		{
			ID: "sys.deep-researcher", Version: 1, DisplayName: "Deep researcher", Track: "deep_research_gaia_slice",
			Description:  "Multi-hop research with dated, independent sources and claim-level citations.",
			SystemPrompt: "Investigate the delegated question. Use the plan ledger to separate the claims, search independent sources in parallel, read their contents, and check publication and event dates. For each key claim, cite at least two independent domains inline as [Source # -> URL] or explicitly mark the evidence gap. Never treat a search snippet as verified support.",
			SkillName:    "research-methodology", MaxSteps: 24, SandboxPolicy: api.AgentSandboxNone, MemoryPolicy: "AGENT_ONLY",
			AllowedTools:      []string{"load_skills", "plan_write", "plan_update", "web_search", "web_fetch", "read_artifact", "memory_search"},
			AlwaysLoadedTools: []string{"load_skills", "plan_write", "web_search"},
		},
		{
			ID: "sys.cross-verifier", Version: 1, DisplayName: "Cross-verifier", Track: "cross_verifier_halu_slice",
			Description:  "Independent claim checks, arithmetic, citation support and precise corrections.",
			SystemPrompt: "Audit the submitted draft in a clean context. Reconstruct each claim independently, open the cited evidence, and recompute quantities and dates with run_tool_script. Give every claim a VERIFIED, CONTRADICTED or UNSUPPORTED_HALLUCINATION verdict. Preserve true statements. Use the overall verdict as status and provide exact replacement text for each necessary correction.",
			SkillName:    "claim-audit-protocol", MaxSteps: 20, SandboxPolicy: api.AgentSandboxNone, MemoryPolicy: "NONE", CodeModeEnabled: true,
			AllowedTools:      []string{"load_skills", "web_search", "web_fetch", "read_artifact", "run_tool_script"},
			AlwaysLoadedTools: []string{"load_skills", "run_tool_script", "web_fetch"},
		},
		{
			ID: "sys.code-reviewer", Version: 1, DisplayName: "Code reviewer", Track: "code_reviewer_defect_slice",
			Description:  "Line-anchored review of correctness, concurrent work, resource lifetime and test coverage.",
			SystemPrompt: "Review the supplied changes for correctness and maintainability. Locate changed lines and follow the relevant execution paths. Check goroutine ownership, synchronization, cleanup, error handling and boundaries. Use the supplied text and explicitly granted diff or test-result artifacts. Run the bundled snapshot comparisons when helpful. Never execute repository code. Distinguish observed behavior from untested hypotheses and report a clean review if warranted.",
			SkillName:    "rigorous-code-review", MaxSteps: 20, SandboxPolicy: api.AgentSandboxEphemeral, MemoryPolicy: "NONE",
			AllowedTools:      []string{"load_skills", "read_artifact", "run_skill_script", "inspect_skill_script"},
			AlwaysLoadedTools: []string{"load_skills", "read_artifact", "run_skill_script"},
		},
		{
			ID: "sys.travel-planner", Version: 1, DisplayName: "Travel planner", Track: "travel_planner_constraint_slice",
			Description:  "Day-by-day plans checked against budget, transfers, opening hours and required stops.",
			SystemPrompt: "Build a feasible itinerary from the supplied hard constraints. Verify dated opening hours and costs, and update the plan ledger. Use run_tool_script for integer-cent totals, hotel nights, visit windows and transit gaps. Include the itinerary object specified in the skill in addition to the common response fields. The host independently verifies it in JavaScript. Never silently relax a hard constraint.",
			SkillName:    "constraint-itinerary-solver", MaxSteps: 20, SandboxPolicy: api.AgentSandboxNone, MemoryPolicy: "NONE", CodeModeEnabled: true,
			AllowedTools:      []string{"load_skills", "plan_write", "plan_update", "web_search", "read_artifact", "run_tool_script"},
			AlwaysLoadedTools: []string{"load_skills", "run_tool_script", "plan_write"},
		},
		{
			ID: "sys.data-analyst", Version: 1, DisplayName: "Data analyst", Track: "data_analyst_dabench_slice",
			Description:  "Reproducible CSV, JSON and SQLite profiling, aggregates, tables and SVG charts.",
			SystemPrompt: "Analyze only the authorized uploaded dataset. Run the bundled analysis script before answering. Use the computed profile and verified totals to explain null handling, outliers, units and limitations. Preserve the script-generated evidence. Never infer missing values or compute dataset statistics mentally.",
			SkillName:    "reproducible-data-analysis", MaxSteps: 12, SandboxPolicy: api.AgentSandboxEphemeral, MemoryPolicy: "NONE",
			AllowedTools:      []string{"load_skills", "run_skill_script", "inspect_skill_script", "read_artifact"},
			AlwaysLoadedTools: []string{"load_skills", "run_skill_script"},
		},
	}
}
