package tools

import "strings"

// ReservedName protects kernel capabilities and their recovery and IFC semantics
// from being shadowed by a compiled pack, a manifest or a remote blueprint.
func ReservedName(name string) bool {
	switch name {
	case "current_time", "web_search", "web_fetch", "browser_navigate":
		// Only the built-in search adapter may supply verified result URLs.
		return true
	case "expose_port", "list_ports", "schedule_wakeup", "list_wakeups", "cancel_wakeup":
		return true
	case "canvas_create", "canvas_patch", "canvas_read", "generate_media", "plan_write", "plan_update", "spawn_swarm", "ask_user", "spawn_subagent", "get_task_status", "load_skills", "inspect_skill_script", "run_skill_script", "run_tool_script", "save_memory", "memory_search", "search_memory", "search_tools", "unload_skills", "read_artifact":
		return true
	}
	return strings.HasPrefix(name, "computer_") || strings.HasPrefix(name, "edge_") || strings.HasPrefix(name, "mcp_")
}
