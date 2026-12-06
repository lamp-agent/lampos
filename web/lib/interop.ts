import { agentPath } from "./agents";
import { api, jsonBody, request } from "./gateway";

export type Starter = { name: string; description: string; template: string };
export type InteropConfig = {
  mcp_server_enabled: boolean;
  a2a_enabled: boolean;
  external_caller_trust_level: "TRUSTED_DELEGATE" | "UNTRUSTED_EXTERNAL";
  exposed_skills_summary: string[];
  rate_limit_rpm: number;
  prompts: Starter[];
};
export type Connection = { config: InteropConfig; origin: string };
export type MCPClient = "Cursor" | "Claude Code";

const bytes = (text: string) => new TextEncoder().encode(text).length;

export function configIssue(config: InteropConfig): string {
  const { exposed_skills_summary: summaries, prompts, rate_limit_rpm: rpm } = config;
  if (!Number.isInteger(rpm) || rpm < 1 || rpm > 10000) return "Choose a limit between 1 and 10,000 requests per minute.";
  if (summaries.length > 32 || summaries.some(s => !s.trim() || bytes(s) > 256))
    return "Use up to 32 skill summaries, each no longer than 256 UTF-8 bytes.";
  if (new Set(summaries).size !== summaries.length) return "Remove duplicate skill summaries.";
  if (prompts.length > 16 || prompts.some(p => !/^[a-zA-Z0-9_-]{1,64}$/.test(p.name)))
    return "Use up to 16 prompts. Names can contain up to 64 letters, numbers, underscores or hyphens.";
  if (new Set(prompts.map(p => p.name)).size !== prompts.length) return "Give each starter prompt a unique name.";
  if (prompts.some(p => !p.description.trim() || bytes(p.description) > 256 || !p.template.trim() || bytes(p.template) > 4096))
    return "Each prompt needs a description and a template. The limits are 256 and 4,096 UTF-8 bytes respectively.";
  return "";
}

// Only the BFF response can designate a different deployment origin. Never
// derive a client endpoint from user-authored card text or the BFF proxy path.
function gatewayOrigin(header: string | null) {
  if (!header) return window.location.origin;
  const url = new URL(header);
  if (!["http:", "https:"].includes(url.protocol) || url.username || url.password || url.pathname !== "/" || url.search || url.hash)
    throw new Error("Invalid gateway origin.");
  return url.origin;
}

export async function connection(agent: string, signal: AbortSignal, update?: InteropConfig): Promise<Connection> {
  const init = update ? { ...jsonBody(update), method: "PUT" } : {};
  const res = await request(agentPath(agent) + "/interop", { ...init, signal, redirect: "error" });
  const c: InteropConfig = await res.json();
  if (typeof c.mcp_server_enabled !== "boolean" || typeof c.a2a_enabled !== "boolean" ||
      !["UNTRUSTED_EXTERNAL", "TRUSTED_DELEGATE"].includes(c.external_caller_trust_level) ||
      !Array.isArray(c.prompts) || !Array.isArray(c.exposed_skills_summary) || configIssue(c)) {
    throw new Error("Unexpected connection settings.");
  }
  // Keep the editable form and every subsequent PUT limited to the public contract.
  const config: InteropConfig = {
    mcp_server_enabled: c.mcp_server_enabled, a2a_enabled: c.a2a_enabled,
    external_caller_trust_level: c.external_caller_trust_level,
    exposed_skills_summary: c.exposed_skills_summary, rate_limit_rpm: c.rate_limit_rpm,
    prompts: c.prompts.map(({ name, description, template }) => ({ name, description, template })),
  };
  return { config, origin: gatewayOrigin(res.headers.get("X-Lamp-Interop-Origin")) };
}

export function mcpSnippet(agent: string, origin: string, client: MCPClient) {
  // IDE-specific environment references are literal placeholders. The workspace
  // credential is never read here or included in snippets and clipboard text.
  const token = client === "Cursor" ? "${env:LAMP_ACCESS_TOKEN}" : "${LAMP_ACCESS_TOKEN}";
  return JSON.stringify({ mcpServers: { ["lamp-" + agent]: {
    ...(client === "Claude Code" && { type: "http" }),
    url: origin + "/mcp/v1/agents/" + encodeURIComponent(agent),
    headers: { Authorization: "Bearer " + token },
  } } }, null, 2);
}

export async function agentCard(agent: string, origin: string, signal: AbortSignal) {
  const card = await api<{ url: string; name: string; skills: unknown[] }>(agentPath(agent) + "/interop/card", { signal, redirect: "error" });
  const path = "/a2a/v1/agents/" + encodeURIComponent(agent);
  if ((card.url !== path && card.url !== origin + path) || typeof card.name !== "string" || !Array.isArray(card.skills))
    throw new Error("Unexpected agent card.");
  // Include only the public discovery fields. In particular, authentication
  // lists scheme names and must never relay a credential to the viewer.
  return JSON.stringify(card, [
    "name", "description", "url", "version", "capabilities", "streaming", "pushNotifications", "stateTransitionHistory",
    "authentication", "schemes", "defaultInputModes", "defaultOutputModes", "skills", "id", "tags",
  ], 2);
}
