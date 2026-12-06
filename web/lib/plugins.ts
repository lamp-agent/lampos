import { api, GatewayError, request } from "./gateway";

export const slots = {
  provider: "Providers", sandbox_driver: "Sandbox drivers", harness_middleware: "Middleware",
  tool_and_pack: "Tools & packs", trigger_adapter: "Trigger adapters", bff_enricher: "Card enrichers",
};

export type Plugin = {
  id: string; kind: keyof typeof slots; version: string; health: string; config_schema: unknown;
  timeout_ms?: number; failure_policy?: string; dependencies?: string[];
};
export type Extension = { id: string; version: string; tools?: string[]; enrichers?: string[]; triggers?: string[] };
export type Inventory = { plugins: Plugin[]; extensions: Extension[] };
export type PluginScope = { kind: "agent"; id: string } | { kind: "global" };
export const manifestLimit = 256 * 1024;

function query(scope: PluginScope) {
  return scope.kind === "global" ? "" : "?" + new URLSearchParams({ [scope.kind + "_id"]: scope.id });
}

const validID = (id: string) => typeof id === "string" && /^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$/.test(id);
const names = (v: unknown) => v == null || (Array.isArray(v) && v.every(s => typeof s === "string"));

export async function inventory(scope: PluginScope, signal: AbortSignal) {
  const data = await api<Inventory>("/plugins" + query(scope), { signal, redirect: "error" });
  if (!Array.isArray(data.plugins) || data.plugins.some(p => !p || typeof p.id !== "string" ||
      !Object.hasOwn(slots, p.kind) || typeof p.version !== "string" || typeof p.health !== "string" ||
      !names(p.dependencies) || (p.failure_policy != null && typeof p.failure_policy !== "string")) ||
      (data.extensions != null && (!Array.isArray(data.extensions) || data.extensions.some(p =>
        !p || !validID(p.id) || typeof p.version !== "string" || !names(p.tools) || !names(p.enrichers) || !names(p.triggers))))) {
    throw new Error("Unexpected plugin inventory.");
  }
  return { plugins: data.plugins, extensions: data.extensions ?? [] };
}

export async function changeExtension(scope: PluginScope, change: { manifest: string } | { remove: string }, signal: AbortSignal) {
  if (scope.kind === "global") throw new Error("A target is required.");
  const options: RequestInit = { signal, redirect: "error" };
  let res: Response;
  if ("remove" in change) {
    if (!validID(change.remove)) throw new Error("Invalid package ID.");
    res = await request("/plugins/" + encodeURIComponent(change.remove) + query(scope), { ...options, method: "DELETE" });
  } else {
    const body = change.manifest;
    const contentType = body.trimStart().startsWith("{") ? "application/json" : "application/yaml";
    res = await request("/plugins/install" + query(scope), { ...options, method: "POST", headers: { "Content-Type": contentType }, body });
  }
  await res.body?.cancel();
}

// Avoid echoing a manifest or remote response as an error in the inspector.
export function pluginError(e: unknown, write: boolean) {
  if (e instanceof GatewayError) {
    if (e.status === 401 || e.status === 403) return "You don’t have access to this plugin scope.";
    if (e.status === 404) return "This scope or extension is unavailable. Refresh to check the current list.";
    if (e.status === 409) return "This package conflicts with the current installation. Refresh before retrying.";
    if (write && (e.status === 400 || e.status === 422)) return "Check the manifest fields, package version and approved destinations.";
  }
  return write ? "Could not confirm the change. Refresh before trying again." : "Could not load plugins. Refresh to try again.";
}
