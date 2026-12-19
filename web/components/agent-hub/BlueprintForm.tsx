import { useEffect, useState } from "react";
import { api, errorMessage, GatewayError, jsonBody } from "../../lib/gateway";
import {
  agentPath,
  edgeWorkspaceTools,
  memoryLabels,
  sandboxLabels,
  type AgentDefinition,
  type AgentSnapshot,
  type Blueprint,
  type ImportedSkill,
  type RemoteTool,
} from "../../lib/agents";
import {
  MODEL_ROLE_DRIVERS,
  MODEL_ROLE_TARGETS,
  REMOTE_TOOL_TYPES,
  SIDE_EFFECT_CLASSES,
  STARTER_PRESETS,
  TOOL_CATEGORIES,
  type BlueprintPreset,
  type ModelRoleDriver,
} from "./blueprintPresets";
import { SpecialistPicker, splitHandoffs, validateHandoffs } from "./SpecialistPicker";
import { triagePrompt } from "./quality";

function splitTokens(value: string): string[] {
  return [...new Set(value.split(/[\s,]+/).filter(Boolean))];
}

function names(input: FormData, key: string) {
  return splitTokens(String(input.get(key) || ""));
}

interface RemoteToolDraft {
  id: string;
  original?: RemoteTool;
  dirty: boolean;
  type: "HTTP_WEBHOOK" | "GRPC_DYNAMIC";
  sideEffectClass: "READ_ONLY" | "IDEMPOTENT" | "EXTERNAL_MUTATION";
  name: string;
  description: string;
  parametersSchemaText: string;
  endpointUrl: string;
  signingSecret: string;
  grpcTarget: string;
  fullMethod: string;
  tlsEnabled: boolean;
  untrustedOutput: boolean;
}

interface RoleOverrideDraft {
  id: string;
  role: string;
  value: string;
}

let draftSeq = 0;
function nextDraftId(prefix: string): string {
  draftSeq += 1;
  return `${prefix}-${draftSeq}`;
}

function formatSchema(schema: unknown): string {
  if (schema === undefined) return '{\n  "type": "object",\n  "properties": {}\n}';
  try {
    return JSON.stringify(schema, null, 2);
  } catch {
    return "{}";
  }
}

function initialRemoteTools(source?: RemoteTool[]): RemoteToolDraft[] {
  if (!source?.length) return [];
  return source.map(tool => ({
    id: nextDraftId("rt"),
    original: tool,
    dirty: false,
    type: tool.type === "GRPC_DYNAMIC" ? "GRPC_DYNAMIC" : "HTTP_WEBHOOK",
    sideEffectClass:
      tool.side_effect_class === "IDEMPOTENT" || tool.side_effect_class === "EXTERNAL_MUTATION"
        ? tool.side_effect_class
        : "READ_ONLY",
    name: tool.name,
    description: tool.description || "",
    parametersSchemaText: formatSchema(tool.parameters_schema),
    endpointUrl: tool.endpoint_url || "",
    signingSecret: tool.signing_secret || "",
    grpcTarget: tool.grpc_target || "",
    fullMethod: tool.full_method || "",
    tlsEnabled: Boolean(tool.tls_enabled),
    untrustedOutput: Boolean(tool.untrusted_output),
  }));
}

function initialRoleOverrides(source?: Record<string, string>): RoleOverrideDraft[] {
  if (!source) return [];
  return Object.entries(source).map(([role, value]) => ({
    id: nextDraftId("role"),
    role,
    value,
  }));
}

function parseMountedSkillLine(line: string) {
  const match = line.match(/^([a-z0-9]+(?:-[a-z0-9]+)*)(?:\s+|@)(sha256:[0-9a-f]{64})(?:\s+(references))?$/);
  if (!match) {
    throw new Error("Each skill needs its name and a SHA-256 digest, with optional references.");
  }
  return { skill_name: match[1], bundle_digest: match[2], auto_expose_references: match[3] === "references" };
}

function skillLineExists(lines: string[], name: string, digest: string): boolean {
  return lines.some(line => {
    const trimmed = line.trim();
    return (
      trimmed === `${name}@${digest}` ||
      trimmed.startsWith(`${name}@${digest} `) ||
      trimmed === `${name} ${digest}` ||
      trimmed.startsWith(`${name} ${digest} `)
    );
  });
}

export function BlueprintForm({ initial, onSaved, onCancel, signal }: {
  initial?: AgentSnapshot; onSaved: (id: string) => void; onCancel: () => void; signal: AbortSignal;
}) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [stale, setStale] = useState(false);
  const original = initial?.version;

  const [archetype, setArchetype] = useState<AgentDefinition["archetype"]>(initial?.definition.archetype || "TASK_SPECIALIST");
  const [prompt, setPrompt] = useState(original?.system_prompt || "");
  const [sandbox, setSandbox] = useState<Blueprint["sandbox_policy"]>(original?.sandbox_policy || "NONE");
  const [memory, setMemory] = useState<Blueprint["memory_policy"]>(original?.memory_policy || "NONE");
  const [allowedTools, setAllowedTools] = useState(() => original?.tool_policy.allowed_tools.join(", ") || "");
  const [skillsText, setSkillsText] = useState(() =>
    original?.mounted_skills.map(s => s.skill_name + " " + s.bundle_digest + (s.auto_expose_references ? " references" : "")).join("\n") || "",
  );
  const [handoffs, setHandoffs] = useState(() => original?.handoff_agent_ids?.join(", ") || "");
  const [codeMode, setCodeMode] = useState(Boolean(original?.harness_defaults.code_mode_enabled));
  const [syncCallContext, setSyncCallContext] = useState(Boolean(original?.harness_defaults.sync_call_context));

  const [importedSkills, setImportedSkills] = useState<ImportedSkill[]>([]);
  const [selectedImportedSkill, setSelectedImportedSkill] = useState("");

  const [remoteTools, setRemoteTools] = useState<RemoteToolDraft[]>(() => initialRemoteTools(original?.remote_tools));
  const [roleOverrides, setRoleOverrides] = useState<RoleOverrideDraft[]>(() => initialRoleOverrides(original?.model_role_overrides));

  useEffect(() => {
    const controller = new AbortController();
    api<{ items?: ImportedSkill[] } | ImportedSkill[]>("/skills", { signal: controller.signal })
      .then(result => {
        const list = Array.isArray(result) ? result : Array.isArray(result?.items) ? result.items : [];
        if (!controller.signal.aborted) {
          setImportedSkills(list);
          if (list.length > 0) setSelectedImportedSkill(prev => prev || list[0].name);
        }
      })
      .catch(() => {
        if (!controller.signal.aborted) setImportedSkills([]);
      });
    return () => controller.abort();
  }, []);

  const selectedToolList = splitTokens(allowedTools);
  const selectedToolSet = new Set(selectedToolList);

  function toggleTool(tool: string) {
    const next = selectedToolSet.has(tool)
      ? selectedToolList.filter(item => item !== tool)
      : [...selectedToolList, tool];
    setAllowedTools(next.join(", "));
  }

  function applyPreset(preset: BlueprintPreset) {
    setArchetype(preset.archetype);
    setMemory(preset.memory_policy);
    setSandbox(preset.sandbox_policy);
    setCodeMode(Boolean(preset.code_mode_enabled));
    setSyncCallContext(Boolean(preset.sync_call_context));
    setAllowedTools(preset.allowed_tools.join(", "));
    setPrompt(preset.system_prompt);
    setError("");
  }

  function addImportedSkill() {
    const skill = importedSkills.find(item => item.name === selectedImportedSkill);
    if (!skill?.bundle_digest) return;
    const entry = `${skill.name}@${skill.bundle_digest}`;
    const existingLines = skillsText.split("\n").map(line => line.trim()).filter(Boolean);
    if (skillLineExists(existingLines, skill.name, skill.bundle_digest)) return;
    setSkillsText([...existingLines, entry].join("\n"));
  }

  function updateRemoteTool(id: string, patch: Partial<Omit<RemoteToolDraft, "id" | "original">>) {
    setRemoteTools(prev => prev.map(row => (row.id === id ? { ...row, ...patch } : row)));
  }

  function addRemoteTool() {
    setRemoteTools(prev => [
      ...prev,
      {
        id: nextDraftId("rt"),
        dirty: true,
        type: "HTTP_WEBHOOK",
        sideEffectClass: "READ_ONLY",
        name: "",
        description: "",
        parametersSchemaText: '{\n  "type": "object",\n  "properties": {}\n}',
        endpointUrl: "",
        signingSecret: "",
        grpcTarget: "",
        fullMethod: "",
        tlsEnabled: false,
        untrustedOutput: true,
      },
    ]);
  }

  function removeRemoteTool(id: string) {
    setRemoteTools(prev => prev.filter(row => row.id !== id));
  }

  function addRoleOverride() {
    const used = new Set(roleOverrides.map(r => r.role.trim()));
    const nextDriver = MODEL_ROLE_DRIVERS.find(d => !used.has(d));
    if (!nextDriver) return;
    setRoleOverrides(prev => [
      ...prev,
      { id: nextDraftId("role"), role: nextDriver, value: MODEL_ROLE_TARGETS[nextDriver][0] },
    ]);
  }

  function updateRoleOverride(id: string, patch: Partial<Pick<RoleOverrideDraft, "role" | "value">>) {
    setRoleOverrides(prev => prev.map(row => (row.id === id ? { ...row, ...patch } : row)));
  }

  function changeRoleDriver(id: string, driver: string) {
    const targets = MODEL_ROLE_TARGETS[driver as ModelRoleDriver];
    setRoleOverrides(prev =>
      prev.map(row => {
        if (row.id !== id) return row;
        const nextVal = targets && !targets.includes(row.value) ? targets[0] : row.value;
        return { ...row, role: driver, value: nextVal };
      }),
    );
  }

  function removeRoleOverride(id: string) {
    setRoleOverrides(prev => prev.filter(row => row.id !== id));
  }

  async function submit(form: HTMLFormElement) {
    if (busy) return;
    setBusy(true); setError("");
    const fields = new FormData(form);
    const id = initial?.definition.agent_id || String(fields.get("id")).trim();
    try {
      const mounted = skillsText.split("\n").map(v => v.trim()).filter(Boolean).map(parseMountedSkillLine);

      const builtRoles: Record<string, string> = {};
      for (const row of roleOverrides) {
        const role = row.role.trim();
        const value = row.value.trim();
        if (!role && !value) continue;
        if (!role || !value) throw new Error("Each model role override needs both a driver and a target role.");
        if (role in builtRoles) throw new Error(`Duplicate model role override for "${role}".`);
        builtRoles[role] = value;
      }

      let builtRemoteTools: RemoteTool[] | undefined;
      if (original?.remote_tools !== undefined || remoteTools.length > 0) {
        builtRemoteTools = remoteTools.map(row => {
          if (!row.dirty && row.original) {
            if (row.untrustedOutput === Boolean(row.original.untrusted_output)) {
              return { ...row.original };
            }
            return { ...row.original, untrusted_output: row.untrustedOutput };
          }
          const name = row.name.trim();
          const description = row.description.trim();
          if (!name) throw new Error("Each business remote tool needs a name.");
          if (!description) throw new Error(`Remote tool "${name}" needs a description.`);
          let schema: unknown;
          try {
            schema = JSON.parse(row.parametersSchemaText || "{}");
          } catch {
            throw new Error(`Remote tool "${name}" has invalid JSON parameters schema.`);
          }
          if (!schema || typeof schema !== "object" || Array.isArray(schema) || (schema as { type?: unknown }).type !== "object") {
            throw new Error(`Remote tool "${name}" parameters schema must be a JSON object with "type": "object".`);
          }
          const base: RemoteTool = {
            ...(row.original || {}),
            type: row.type,
            side_effect_class: row.sideEffectClass,
            name,
            description,
            parameters_schema: schema,
            untrusted_output: row.untrustedOutput,
          };
          if (row.type === "HTTP_WEBHOOK") {
            const endpointUrl = row.endpointUrl.trim();
            const signingSecret = row.signingSecret.trim();
            if (!/^https?:\/\/[^?#\s]+$/i.test(endpointUrl)) {
              throw new Error(`Remote tool "${name}" needs an HTTP or HTTPS endpoint URL without query or fragment.`);
            }
            if (!/^[A-Z][A-Z0-9_]{0,95}$/.test(signingSecret)) {
              throw new Error(`Remote tool "${name}" signing secret reference must match [A-Z][A-Z0-9_]*.`);
            }
            delete base.grpc_target;
            delete base.full_method;
            delete base.tls_enabled;
            delete base.descriptor_set_base64;
            base.endpoint_url = endpointUrl;
            base.signing_secret = signingSecret;
          } else {
            const grpcTarget = row.grpcTarget.trim();
            const fullMethod = row.fullMethod.trim();
            if (!grpcTarget || !grpcTarget.includes(":")) {
              throw new Error(`Remote tool "${name}" needs a gRPC target in host:port format.`);
            }
            if (!fullMethod || !fullMethod.includes("/")) {
              throw new Error(`Remote tool "${name}" needs a gRPC full method (package.Service/Method).`);
            }
            delete base.endpoint_url;
            delete base.signing_secret;
            base.grpc_target = grpcTarget;
            base.full_method = fullMethod;
            if (row.tlsEnabled) base.tls_enabled = true;
            else delete base.tls_enabled;
          }
          return base;
        });
      }

      const always = names(fields, "always");
      const version: Blueprint = {
        system_prompt: String(fields.get("prompt")).trim(),
        model_role_overrides: builtRoles,
        harness_defaults: {
          ...original?.harness_defaults,
          max_recent_turns: Number(fields.get("turns")),
          max_steps: Number(fields.get("steps")),
          code_mode_enabled: codeMode,
          sync_call_context: syncCallContext,
        },
        tool_policy: {
          allowed_tools: [...new Set([...splitTokens(allowedTools), ...always])],
          always_loaded_tools: always,
          allowed_mcp_servers: names(fields, "mcp"),
        },
        mounted_skills: mounted,
        sandbox_policy: sandbox,
        ifc_policy: fields.get("ifc") as Blueprint["ifc_policy"],
        block_unaligned: fields.has("block_unaligned"),
        allowed_egress_domains: names(fields, "egress"),
        remote_tools: builtRemoteTools,
        memory_policy: memory,
        handoff_agent_ids: validateHandoffs(splitHandoffs(handoffs)),
        delegation_contract: original?.delegation_contract,
      };
      const payload = initial ? version : {
        agent_id: id,
        archetype,
        visibility: fields.get("visibility"),
        version,
      };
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

  const chosenSkill = importedSkills.find(item => item.name === selectedImportedSkill);
  const chosenSkillHasDigest = Boolean(chosenSkill?.bundle_digest);

  return <form className="blueprint-form" onSubmit={e => { e.preventDefault(); void submit(e.currentTarget); }}>
    <div className="hub-detail-head"><h2>{initial ? "Edit blueprint" : "Create an agent"}</h2><button className="text-btn" type="button" onClick={onCancel} disabled={busy}>Cancel</button></div>
    <fieldset disabled={busy}>
    {!initial && <>
      <label>Agent ID<input name="id" pattern="[a-z][a-z0-9]*(-[a-z0-9]+)*" maxLength={64} placeholder="project-editor" required/></label>
      <div className="form-pair"><label>Archetype<select aria-label="Archetype" name="archetype" value={archetype} onChange={e => setArchetype(e.target.value as AgentDefinition["archetype"])}><option value="TASK_SPECIALIST">Task specialist</option><option value="COMPANION">Companion</option></select></label>
      <label>Visibility<select aria-label="Visibility" name="visibility" defaultValue="PRIVATE"><option value="PRIVATE">Private</option><option value="PUBLIC">Public within tenant</option></select></label></div>
    </>}
    <label>System prompt<textarea name="prompt" aria-label="System prompt" rows={4} required maxLength={65536} value={prompt} onChange={e => setPrompt(e.target.value)} placeholder="Describe this agent’s role and how it should approach tasks."/></label>
    {!initial && <div className="studio-example bp-presets">
      {!prompt && <button type="button" className="secondary" onClick={() => setPrompt(triagePrompt)}>Use support triage example</button>}
      {STARTER_PRESETS.map(preset => (
        <button key={preset.id} type="button" className="secondary" title={preset.summary} onClick={() => applyPreset(preset)}>
          {preset.buttonLabel}
        </button>
      ))}
      {(!prompt || prompt === triagePrompt) && (
        <small>{prompt ? "Once created, open Quality Studio and choose the triage examples to test this agent." : "Try a starter template or classify support requests in Quality Studio."}</small>
      )}
    </div>}
    <div className="form-pair"><label>Sandbox<select aria-label="Sandbox" name="sandbox" value={sandbox} onChange={e => setSandbox(e.target.value as Blueprint["sandbox_policy"])}>{Object.entries(sandboxLabels).map(([value, text]) => <option key={value} value={value}>{text}</option>)}</select></label>
      <label>Memory<select aria-label="Memory" name="memory" value={memory} onChange={e => setMemory(e.target.value as Blueprint["memory_policy"])}>{Object.entries(memoryLabels).map(([value, text]) => <option key={value} value={value}>{text}</option>)}</select></label></div>
    <label>Allowed tools<textarea name="tools" aria-label="Allowed tools" rows={2} value={allowedTools} onChange={e => setAllowedTools(e.target.value)} placeholder="search_memory, web_fetch"/></label>
    <details className="bp-tools-picker">
      <summary>Pick built-in tools{selectedToolList.length > 0 ? ` (${selectedToolList.length} selected)` : ""}</summary>
      <div className="bp-tool-groups">
        {TOOL_CATEGORIES.map(category => (
          <div key={category.id} className="bp-tool-group">
            <span className="bp-tool-group-label">{category.label}</span>
            <div className="bp-tool-chips">
              {category.tools.map(tool => {
                const active = selectedToolSet.has(tool);
                return (
                  <button
                    key={tool}
                    type="button"
                    aria-pressed={active}
                    className="bp-tool-chip"
                    onClick={() => toggleTool(tool)}
                  >
                    {tool}
                  </button>
                );
              })}
            </div>
          </div>
        ))}
      </div>
    </details>
    {(sandbox === "CLIENT_EDGE" || sandbox === "HYBRID_EDGE_CLOUD") && <p className="muted">Paired workspace tools include <code>{edgeWorkspaceTools.join(", ")}</code>. The device owner enables writes, command execution and preview ports locally.</p>}
    <SpecialistPicker handoffs={splitHandoffs(handoffs)} onChange={ids => setHandoffs(ids.join(", "))}/>
    <details><summary>Skills and execution settings</summary><div className="advanced-fields">
      <label>Always-loaded tools<input name="always" defaultValue={original?.tool_policy.always_loaded_tools.join(", ")}/></label>
      <label>MCP server IDs<input name="mcp" defaultValue={original?.tool_policy.allowed_mcp_servers.join(", ")}/></label>
      <label>Mounted skills<textarea name="skills" aria-label="Mounted skills" rows={2} value={skillsText} onChange={e => setSkillsText(e.target.value)}/>
        <small>One skill per line. Enter its name and sha256 digest (space or @ separator). Append “references” to expose its reference documents.</small></label>
      {importedSkills.length > 0 ? (
        <div className="bp-skill-picker">
          <div className="bp-skill-picker-row">
            <select aria-label="Imported skill" value={selectedImportedSkill} onChange={e => setSelectedImportedSkill(e.target.value)}>
              {importedSkills.map(skill => (
                <option key={skill.name} value={skill.name}>
                  {skill.name}{skill.version ? ` (v${skill.version})` : ""}{skill.bundle_digest ? "" : " — no digest"}
                </option>
              ))}
            </select>
            <button type="button" className="secondary" disabled={!chosenSkillHasDigest} onClick={addImportedSkill}>
              Add imported skill
            </button>
          </div>
          {chosenSkill?.description && <small className="bp-hint">{chosenSkill.description}</small>}
          {!chosenSkillHasDigest && <small className="bp-hint">This skill has no bundle digest yet and cannot be pinned.</small>}
        </div>
      ) : (
        <small className="bp-hint">No imported skills yet. Import a SKILL.md package to pin it here.</small>
      )}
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
      <div className="form-pair"><label>Recent turns<input name="turns" type="number" min={1} max={1000} required defaultValue={original?.harness_defaults.max_recent_turns || 10}/></label>
        <label>Maximum steps<input name="steps" type="number" min={1} max={1000} required defaultValue={original?.harness_defaults.max_steps || 8}/></label></div>
      <label className="inline-check"><input name="code" type="checkbox" checked={codeMode} onChange={e => setCodeMode(e.target.checked)}/>Enable code mode</label>
      <label className="inline-check"><input name="sync" type="checkbox" checked={syncCallContext} onChange={e => setSyncCallContext(e.target.checked)}/>Allow call context sync</label>
    </div></details>
    <details className="bp-builder">
      <summary>Business remote tools{remoteTools.length > 0 ? ` (${remoteTools.length})` : ""}</summary>
      <div className="bp-builder-body">
        {remoteTools.map((tool, index) => (
          <div key={tool.id} className="bp-card-row">
            <div className="bp-row-head">
              <strong>{tool.name || `Remote tool ${index + 1}`}</strong>
              <button type="button" className="text-btn" onClick={() => removeRemoteTool(tool.id)}>Remove</button>
            </div>
            <div className="form-pair">
              <label>Tool name<input value={tool.name} onChange={e => updateRemoteTool(tool.id, { name: e.target.value, dirty: true })} placeholder="lookup_invoice"/></label>
              <label>Description<input value={tool.description} onChange={e => updateRemoteTool(tool.id, { description: e.target.value, dirty: true })} placeholder="Look up an invoice by ID"/></label>
            </div>
            <div className="form-pair">
              <label>Transport type<select value={tool.type} onChange={e => updateRemoteTool(tool.id, { type: e.target.value as RemoteToolDraft["type"], dirty: true })}>
                {REMOTE_TOOL_TYPES.map(t => <option key={t} value={t}>{t === "HTTP_WEBHOOK" ? "HTTP webhook" : "gRPC dynamic"}</option>)}
              </select></label>
              <label>Side-effect class<select value={tool.sideEffectClass} onChange={e => updateRemoteTool(tool.id, { sideEffectClass: e.target.value as RemoteToolDraft["sideEffectClass"], dirty: true })}>
                {SIDE_EFFECT_CLASSES.map(c => <option key={c} value={c}>{c}</option>)}
              </select></label>
            </div>
            {tool.type === "HTTP_WEBHOOK" ? (
              <div className="form-pair">
                <label>Endpoint URL<input value={tool.endpointUrl} onChange={e => updateRemoteTool(tool.id, { endpointUrl: e.target.value, dirty: true })} placeholder="https://api.example.com/tools/lookup"/></label>
                <label>Signing secret ref<input value={tool.signingSecret} onChange={e => updateRemoteTool(tool.id, { signingSecret: e.target.value, dirty: true })} placeholder="BUSINESS_WEBHOOK_SECRET"/></label>
              </div>
            ) : (
              <>
                <div className="form-pair">
                  <label>gRPC target<input value={tool.grpcTarget} onChange={e => updateRemoteTool(tool.id, { grpcTarget: e.target.value, dirty: true })} placeholder="orders.internal:443"/></label>
                  <label>Full method<input value={tool.fullMethod} onChange={e => updateRemoteTool(tool.id, { fullMethod: e.target.value, dirty: true })} placeholder="orders.v1.OrderService/GetOrder"/></label>
                </div>
                <label className="inline-check">
                  <input type="checkbox" checked={tool.tlsEnabled} onChange={e => updateRemoteTool(tool.id, { tlsEnabled: e.target.checked, dirty: true })}/>
                  Enable TLS for {tool.name || `tool ${index + 1}`}
                </label>
              </>
            )}
            <label>Parameters schema (JSON)<textarea className="bp-mono" rows={3} spellCheck={false} value={tool.parametersSchemaText} onChange={e => updateRemoteTool(tool.id, { parametersSchemaText: e.target.value, dirty: true })}/></label>
            <label className="inline-check">
              <input name={"untrusted-" + index} type="checkbox" checked={tool.untrustedOutput} onChange={e => updateRemoteTool(tool.id, { untrustedOutput: e.target.checked })}/>
              Treat output from {tool.name || `tool ${index + 1}`} as untrusted
            </label>
          </div>
        ))}
        {remoteTools.length === 0 && <small className="bp-hint">No business remote tools configured.</small>}
        <button type="button" className="secondary bp-add-btn" onClick={addRemoteTool}>Add remote tool</button>
      </div>
    </details>
    <details className="bp-builder">
      <summary>Model role overrides{roleOverrides.length > 0 ? ` (${roleOverrides.length})` : ""}</summary>
      <div className="bp-builder-body">
        {roleOverrides.map(row => {
          const driverOptions: string[] = [...MODEL_ROLE_DRIVERS];
          if (row.role && !driverOptions.includes(row.role)) driverOptions.push(row.role);
          const knownTargets = MODEL_ROLE_TARGETS[row.role as ModelRoleDriver] || [];
          const targetOptions: string[] = [...knownTargets];
          if (row.value && !targetOptions.includes(row.value)) targetOptions.push(row.value);
          return (
            <div key={row.id} className="bp-role-row">
              <label>Driver<select value={row.role} onChange={e => changeRoleDriver(row.id, e.target.value)}>
                {driverOptions.map(d => {
                  const taken = roleOverrides.some(other => other.id !== row.id && other.role === d);
                  return <option key={d} value={d} disabled={taken}>{d}</option>;
                })}
              </select></label>
              <label>Target role<select value={row.value} onChange={e => updateRoleOverride(row.id, { value: e.target.value })}>
                {targetOptions.map(t => <option key={t} value={t}>{t}</option>)}
              </select></label>
              <button type="button" className="text-btn" onClick={() => removeRoleOverride(row.id)}>Remove</button>
            </div>
          );
        })}
        {roleOverrides.length === 0 && <small className="bp-hint">Uses deployment defaults for all model roles.</small>}
        <button
          type="button"
          className="secondary bp-add-btn"
          disabled={MODEL_ROLE_DRIVERS.every(d => roleOverrides.some(r => r.role === d))}
          onClick={addRoleOverride}
        >
          Add role override
        </button>
      </div>
    </details>
    </fieldset>
    {error && <p className="error" role="alert">{error} {stale && initial &&
      <button type="button" className="text-btn" onClick={() => onSaved(initial.definition.agent_id)}>Open current blueprint</button>}</p>}
    <button className="primary" disabled={busy}>{busy ? "Saving…" : initial ? "Save blueprint" : "Create agent"}</button>
  </form>;
}
