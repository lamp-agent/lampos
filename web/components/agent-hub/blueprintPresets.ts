import type { AgentDefinition, Blueprint } from "../../lib/agents";

export interface BlueprintPreset {
  id: string;
  buttonLabel: string;
  summary: string;
  archetype: AgentDefinition["archetype"];
  memory_policy: Blueprint["memory_policy"];
  sandbox_policy: Blueprint["sandbox_policy"];
  code_mode_enabled?: boolean;
  sync_call_context?: boolean;
  allowed_tools: string[];
  system_prompt: string;
}

export const STARTER_PRESETS: readonly BlueprintPreset[] = [
  {
    id: "creative-studio",
    buttonLabel: "Use Creative Studio template",
    summary: "Generate media, compose interactive canvases, and iterate on visual artifacts.",
    archetype: "TASK_SPECIALIST",
    memory_policy: "AGENT_ONLY",
    sandbox_policy: "NONE",
    allowed_tools: [
      "generate_media",
      "canvas_create",
      "canvas_patch",
      "canvas_read",
      "read_artifact",
      "current_time",
      "search_tools",
      "load_skills",
      "unload_skills",
    ],
    system_prompt:
      "You are Creative Studio, a focused creative partner. Help users plan concepts, generate visual media, and build or refine interactive canvas artifacts step by step. Always inspect existing artifacts before editing them, keep aesthetics cohesive, and summarize key changes clearly.",
  },
  {
    id: "ambient-companion",
    buttonLabel: "Use Ambient Companion template",
    summary: "Remember user context, schedule proactive follow-ups, and delegate background tasks.",
    archetype: "COMPANION",
    memory_policy: "GLOBAL_AND_AGENT",
    sandbox_policy: "NONE",
    sync_call_context: true,
    allowed_tools: [
      "search_memory",
      "save_memory",
      "schedule_wakeup",
      "list_wakeups",
      "cancel_wakeup",
      "current_time",
      "web_fetch",
      "get_task_status",
      "spawn_subagent",
    ],
    system_prompt:
      "You are Ambient Companion, a calm and proactive personal assistant. Recall relevant preferences from memory, capture durable facts when asked, schedule timely follow-ups, and delegate longer research to subagents while keeping updates concise and considerate.",
  },
  {
    id: "autonomous-workspace",
    buttonLabel: "Use Autonomous Workspace template",
    summary: "Plan multi-step execution, script tools, preview services, and coordinate swarms.",
    archetype: "TASK_SPECIALIST",
    memory_policy: "AGENT_ONLY",
    sandbox_policy: "PERSONAL_COMPUTER",
    code_mode_enabled: true,
    allowed_tools: [
      "plan_write",
      "plan_update",
      "run_tool_script",
      "expose_port",
      "read_artifact",
      "web_fetch",
      "search_memory",
      "spawn_subagent",
      "spawn_swarm",
      "current_time",
    ],
    system_prompt:
      "You are Autonomous Workspace, a methodical execution agent. Break complex objectives into clear plans, run scripts safely in your workspace, verify results before finishing, expose preview ports when needed, and delegate parallel subtasks to subagents or swarms.",
  },
];

export interface ToolCategory {
  id: string;
  label: string;
  tools: readonly string[];
}

export const TOOL_CATEGORIES: readonly ToolCategory[] = [
  {
    id: "canvas-media",
    label: "Canvas & Media",
    tools: ["generate_media", "canvas_create", "canvas_patch", "canvas_read", "read_artifact"],
  },
  {
    id: "memory-proactive",
    label: "Memory & Proactive",
    tools: ["search_memory", "save_memory", "schedule_wakeup", "list_wakeups", "cancel_wakeup"],
  },
  {
    id: "planning-delegation",
    label: "Planning & Delegation",
    tools: ["plan_write", "plan_update", "spawn_subagent", "spawn_swarm", "get_task_status"],
  },
  {
    id: "computer-files",
    label: "Computer, Files & Browser",
    tools: [
      "expose_port",
      "edge_list_files",
      "edge_read_file",
      "edge_write_file",
      "edge_delete_file",
      "edge_exec_command",
      "edge_expose_port",
    ],
  },
  {
    id: "web-scripting",
    label: "Web & Scripting",
    tools: ["web_fetch", "run_tool_script", "search_tools", "load_skills", "unload_skills", "current_time"],
  },
];

export const MODEL_ROLE_DRIVERS = ["chat", "realtime"] as const;
export type ModelRoleDriver = (typeof MODEL_ROLE_DRIVERS)[number];

export const MODEL_ROLE_TARGETS: Record<ModelRoleDriver, readonly string[]> = {
  chat: ["dot.chat", "subagent.worker", "eval.judge", "dot.compactor"],
  realtime: ["dot.realtime"],
};

export const REMOTE_TOOL_TYPES = ["HTTP_WEBHOOK", "GRPC_DYNAMIC"] as const;
export const SIDE_EFFECT_CLASSES = ["READ_ONLY", "IDEMPOTENT", "EXTERNAL_MUTATION"] as const;
