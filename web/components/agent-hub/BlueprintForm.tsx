import { useState } from "react";
import { api, errorMessage, GatewayError, jsonBody } from "../../lib/gateway";
import { agentPath, edgeWorkspaceTools, memoryLabels, sandboxLabels, type AgentDefinition, type AgentSnapshot, type Blueprint } from "../../lib/agents";
import { SpecialistPicker, splitHandoffs, validateHandoffs } from "./SpecialistPicker";
import { triagePrompt } from "./quality";

function names(input: FormData, key: string) {
  return [...new Set(String(input.get(key) || "").split(/[\s,]+/).filter(Boolean))];
}

export function BlueprintForm({ initial, onSaved, onCancel, signal }: {
  initial?: AgentSnapshot; onSaved: (id: string) => void; onCancel: () => void; signal: AbortSignal;
}) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [stale, setStale] = useState(false);
  const original = initial?.version;
  const [prompt, setPrompt] = useState(original?.system_prompt || "");
  const [handoffs, setHandoffs] = useState(() => original?.handoff_agent_ids?.join(", ") || "");
  const [sandbox, setSandbox] = useState<Blueprint["sandbox_policy"]>(original?.sandbox_policy || "NONE");
  async function submit(form: HTMLFormElement) {
    if (busy) return;
    setBusy(true); setError("");
    const fields = new FormData(form);
    const id = initial?.definition.agent_id || String(fields.get("id")).trim();
    try {
      const mounted = String(fields.get("skills") || "").split("\n").map(v => v.trim()).filter(Boolean).map(line => {
        const [skill_name, bundle_digest, flag, ...extra] = line.split(/\s+/);
        if (!/^[a-z0-9]+(-[a-z0-9]+)*$/.test(skill_name) || !/^sha256:[0-9a-f]{64}$/.test(bundle_digest || "") ||
            (flag && flag !== "references") || extra.length) throw new Error("Each skill needs its name and a SHA-256 digest, with optional references.");
        return { skill_name, bundle_digest, auto_expose_references: flag === "references" };
      });
      const always = names(fields, "always");
      const version: Blueprint = {
        system_prompt: String(fields.get("prompt")).trim(),
        model_role_overrides: original?.model_role_overrides || {},
        harness_defaults: { ...original?.harness_defaults, max_recent_turns: Number(fields.get("turns")), max_steps: Number(fields.get("steps")),
          code_mode_enabled: fields.has("code"), sync_call_context: fields.has("sync") },
        tool_policy: { allowed_tools: [...new Set([...names(fields, "tools"), ...always])], always_loaded_tools: always, allowed_mcp_servers: names(fields, "mcp") },
        mounted_skills: mounted,
        sandbox_policy: fields.get("sandbox") as Blueprint["sandbox_policy"],
        ifc_policy: fields.get("ifc") as Blueprint["ifc_policy"],
        block_unaligned: fields.has("block_unaligned"),
        allowed_egress_domains: names(fields, "egress"),
        remote_tools: original?.remote_tools?.map((tool, index) => ({
          ...tool, untrusted_output: fields.has("untrusted-" + index),
        })),
        memory_policy: fields.get("memory") as Blueprint["memory_policy"],
        handoff_agent_ids: validateHandoffs(splitHandoffs(handoffs)),
        delegation_contract: original?.delegation_contract,
      };
      const payload = initial ? version : { agent_id: id, archetype: fields.get("archetype") as AgentDefinition["archetype"], visibility: fields.get("visibility"), version };
      const request = jsonBody(payload);
      if (initial) {
        const headers = new Headers(request.headers);
        headers.set("If-Match", '"' + initial.version.version + '"');
        request.headers = headers;
      }
      await api(initial ? agentPath(id) + "/versions" : "/agents", { ...request, signal });
      if (!signal.aborted) onSaved(id);
    } catch (e) {
      if (!signal.aborted) {
        const changed = Boolean(initial && e instanceof GatewayError && (e.status === 409 || e.status === 412));
        setStale(changed);
        setError(changed ? "Another editor updated this blueprint. You can copy your draft before opening the current blueprint." : errorMessage(e));
      }
    }
    finally { if (!signal.aborted) setBusy(false); }
  }
  return <form className="blueprint-form" onSubmit={e => { e.preventDefault(); void submit(e.currentTarget); }}>
    <div className="hub-detail-head"><h2>{initial ? "Edit blueprint" : "Create an agent"}</h2><button className="text-btn" type="button" onClick={onCancel} disabled={busy}>Cancel</button></div>
    <fieldset disabled={busy}>
    {!initial && <>
      <label>Agent ID<input name="id" pattern="[a-z][a-z0-9]*(-[a-z0-9]+)*" maxLength={64} placeholder="project-editor" required/></label>
      <div className="form-pair"><label>Archetype<select aria-label="Archetype" name="archetype" defaultValue="TASK_SPECIALIST"><option value="TASK_SPECIALIST">Task specialist</option><option value="COMPANION">Companion</option></select></label>
      <label>Visibility<select aria-label="Visibility" name="visibility" defaultValue="PRIVATE"><option value="PRIVATE">Private</option><option value="PUBLIC">Public within tenant</option></select></label></div>
    </>}
    <label>System prompt<textarea name="prompt" aria-label="System prompt" rows={4} required maxLength={65536} value={prompt} onChange={e => setPrompt(e.target.value)} placeholder="Describe this agent’s role and how it should approach tasks."/></label>
    {!initial && (!prompt || prompt === triagePrompt) && <div className="studio-example">
      {!prompt && <button type="button" className="secondary" onClick={() => setPrompt(triagePrompt)}>Use support triage example</button>}
      <small>{prompt ? "Once created, open Quality Studio and choose the triage examples to test this agent." : "Try classifying support requests with three matching test cases in Quality Studio."}</small>
    </div>}
    <div className="form-pair"><label>Sandbox<select aria-label="Sandbox" name="sandbox" value={sandbox} onChange={e => setSandbox(e.target.value as Blueprint["sandbox_policy"])}>{Object.entries(sandboxLabels).map(([value, text]) => <option key={value} value={value}>{text}</option>)}</select></label>
      <label>Memory<select aria-label="Memory" name="memory" defaultValue={original?.memory_policy || "NONE"}>{Object.entries(memoryLabels).map(([value, text]) => <option key={value} value={value}>{text}</option>)}</select></label></div>
    <label>Allowed tools<input name="tools" defaultValue={original?.tool_policy.allowed_tools.join(", ")} placeholder="search_memory, web_search"/></label>
    {(sandbox === "CLIENT_EDGE" || sandbox === "HYBRID_EDGE_CLOUD") && <p className="muted">Paired workspace tools include <code>{edgeWorkspaceTools.join(", ")}</code>. The device owner enables writes, command execution and preview ports locally.</p>}
    <SpecialistPicker handoffs={splitHandoffs(handoffs)} onChange={ids => setHandoffs(ids.join(", "))}/>
    <details><summary>Skills and execution settings</summary><div className="advanced-fields">
      <label>Always-loaded tools<input name="always" defaultValue={original?.tool_policy.always_loaded_tools.join(", ")}/></label>
      <label>MCP server IDs<input name="mcp" defaultValue={original?.tool_policy.allowed_mcp_servers.join(", ")}/></label>
      <label>Mounted skills<textarea name="skills" rows={2} defaultValue={original?.mounted_skills.map(s => s.skill_name + " " + s.bundle_digest + (s.auto_expose_references ? " references" : "")).join("\n")}/>
        <small>One skill per line. Enter its name and sha256 digest. Append “references” to expose its reference documents.</small></label>
      <label>Handoff agent IDs<input name="handoffs" value={handoffs} onChange={e => setHandoffs(e.target.value)} placeholder="team-editor, sys.travel-planner@v1"/>
        <small>Separate references with commas. To grant several versions, list each pin or stable channel separately.</small></label>
      <label>Actions after reading external content<select name="ifc" defaultValue={original?.ifc_policy || "STRICT_HITL"}>
        <option value="STRICT_HITL">Require approval</option>
        <option value="CLEAN_ROOM_VERIFY_THEN_HITL">Verify intent before asking for approval</option>
        <option value="AUDIT_ONLY">Audit only</option>
      </select></label>
      <label>Allowed outbound domains<input name="egress" placeholder="reports.example.com" defaultValue={original?.allowed_egress_domains?.join(", ")}/>
        <small>Enter exact hostnames, separated by commas.</small></label>
      <label className="inline-check"><input name="block_unaligned" type="checkbox" defaultChecked={original?.block_unaligned}/>Block actions the verifier cannot match to the request</label>
      {original?.remote_tools?.map((tool, index) => <label key={tool.name} className="inline-check">
        <input name={"untrusted-" + index} type="checkbox" defaultChecked={tool.untrusted_output}/>Treat output from {tool.name} as untrusted
      </label>)}
      <div className="form-pair"><label>Recent turns<input name="turns" type="number" min={1} max={1000} required defaultValue={original?.harness_defaults.max_recent_turns || 10}/></label>
        <label>Maximum steps<input name="steps" type="number" min={1} max={1000} required defaultValue={original?.harness_defaults.max_steps || 8}/></label></div>
      <label className="inline-check"><input name="code" type="checkbox" defaultChecked={original?.harness_defaults.code_mode_enabled}/>Enable code mode</label>
      <label className="inline-check"><input name="sync" type="checkbox" defaultChecked={original?.harness_defaults.sync_call_context}/>Allow call context sync</label>
    </div></details>
    </fieldset>
    {error && <p className="error" role="alert">{error} {stale && initial &&
      <button type="button" className="text-btn" onClick={() => onSaved(initial.definition.agent_id)}>Open current blueprint</button>}</p>}
    <button className="primary" disabled={busy}>{busy ? "Saving…" : initial ? "Save blueprint" : "Create agent"}</button>
  </form>;
}
