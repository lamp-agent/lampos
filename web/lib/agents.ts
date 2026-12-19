import { api, jsonBody, type Session } from "./gateway";

export const defaultAgent = "dot-default";

export interface AgentDefinition {
  agent_id: string;
  owner_user_id?: string;
  visibility: "SYSTEM" | "PUBLIC_PLATFORM" | "PUBLIC" | "PRIVATE";
  archetype: "COMPANION" | "TASK_SPECIALIST";
  latest_version: number;
  status: string;
}

export interface AgentBinding {
  agent_id: string;
  custom_persona_override?: string;
  primary_session_id?: string;
}

export interface ImportedSkill {
  name: string;
  description: string;
  tools: string[] | null;
  sandbox: string;
  version?: string;
  status: string;
  bundle_digest?: string;
}

export interface RemoteTool {
  name: string;
  type?: string;
  description?: string;
  parameters_schema?: unknown;
  endpoint_url?: string;
  headers?: Record<string, string>;
  timeout_ms?: number;
  side_effect_class?: string;
  untrusted_output?: boolean;
  signing_secret?: string;
  grpc_target?: string;
  full_method?: string;
  descriptor_set_base64?: string;
  tls_enabled?: boolean;
}

export interface Blueprint {
  system_prompt: string;
  model_role_overrides: Record<string, string>;
  harness_defaults: { max_recent_turns: number; max_steps: number; code_mode_enabled: boolean; sync_call_context: boolean };
  tool_policy: { always_loaded_tools: string[]; allowed_tools: string[]; allowed_mcp_servers: string[] };
  mounted_skills: { skill_name: string; bundle_digest: string; auto_expose_references: boolean }[];
  sandbox_policy: "NONE" | "EPHEMERAL_ONLY" | "PERSONAL_COMPUTER" | "CLIENT_EDGE" | "HYBRID_EDGE_CLOUD";
  memory_policy: "GLOBAL_AND_AGENT" | "AGENT_ONLY" | "NONE";
  ifc_policy: "STRICT_HITL" | "CLEAN_ROOM_VERIFY_THEN_HITL" | "AUDIT_ONLY";
  block_unaligned: boolean;
  allowed_egress_domains: string[];
  remote_tools?: RemoteTool[];
  handoff_agent_ids: string[];
  delegation_contract?: { input_schema: unknown; output_schema: unknown; max_summary_tokens: number };
}

export interface AgentSnapshot {
  definition: AgentDefinition;
  version: Blueprint & { agent_id: string; version: number };
  binding: AgentBinding;
}

export function agentName(id: string) {
  if (id.startsWith("sys.")) return id;
  return id === defaultAgent ? "Lumi" : id.split("-").map(word => word[0]?.toUpperCase() + word.slice(1)).join(" ");
}

export function agentPath(id: string) { return "/agents/" + encodeURIComponent(id); }

export async function openAgentSession(agent: string, title: string, signal?: AbortSignal) {
  const session = await api<Session>(agentPath(agent) + "/sessions", { ...jsonBody(title ? { title } : {}), signal });
  if (!session.id || session.agent_id !== agent || !session.agent_version) throw new Error("Unexpected agent in session response.");
  return session;
}

export const sandboxLabels = {
  NONE: "No sandbox", EPHEMERAL_ONLY: "Ephemeral sandbox", PERSONAL_COMPUTER: "Personal computer",
  CLIENT_EDGE: "Paired local workspace", HYBRID_EDGE_CLOUD: "Paired local workspace and cloud browser",
};
export const edgeWorkspaceTools = ["edge_list_files", "edge_read_file", "edge_write_file", "edge_delete_file", "edge_exec_command", "edge_expose_port"];
export const memoryLabels = {
  NONE: "Disabled", AGENT_ONLY: "Agent memories", GLOBAL_AND_AGENT: "Global and agent memories",
};
