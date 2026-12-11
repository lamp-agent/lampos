import { useEffect, useRef, useState, type FormEvent } from "react";
import { api, errorMessage, GatewayError, jsonBody } from "../../lib/gateway";
import { Icon } from "../workbench/Symbol";

const coreFields = [
  ["identity", "Identity"],
  ["preferences", "Preferences"],
  ["active_projects", "Active projects"],
  ["communication_style", "Communication style"],
  ["constraints", "Constraints"],
] as const;

type CoreSlots = Record<typeof coreFields[number][0], string>;
type MarkdownFormat = "user_md" | "soul_md";
type AgentOption = { id: string; label: string };

interface CoreBlock {
  agent_id: string;
  core_slots: CoreSlots;
  version: number;
  token_count: number;
  max_tokens: number;
}

const coreLimit = 4096;
const importLimit = 16 * 1024;
const goEscapes: Record<string, string> = {
  "<": "\\u003c", ">": "\\u003e", "&": "\\u0026", "\u2028": "\\u2028", "\u2029": "\\u2029",
};

function normalizedSlots(draft: CoreSlots): CoreSlots {
  return {
    identity: normalize(draft.identity),
    preferences: normalize(draft.preferences),
    active_projects: normalize(draft.active_projects),
    communication_style: normalize(draft.communication_style),
    constraints: normalize(draft.constraints),
  };
}

function normalize(value: string) {
  return value.replace(/\r\n?/g, "\n").replace(/^\p{White_Space}+|\p{White_Space}+$/gu, "");
}

function coreBytes(slots: CoreSlots) {
  // Match the escaping used by the gateway's JSON encoder.
  return new TextEncoder().encode(JSON.stringify(slots).replace(/[<>&\u2028\u2029]/g, match => goEscapes[match])).byteLength;
}

export function CoreProfile({ agents, notify }: { agents: AgentOption[]; notify: (message: string) => void }) {
  const [agent, setAgent] = useState("");
  return (
    <section className="studio-panel memory-panel" aria-labelledby="core-profile-heading">
      <div className="memory-panel-heading">
        <div>
          <h2 id="core-profile-heading">Core Profile</h2>
          <p>Identity and standing instructions shared with your agents.</p>
        </div>
        <Icon name="brain" size={21} />
      </div>
      <ProfileEditor key={agent} agent={agent} agents={agents} onAgent={setAgent} notify={notify} />
    </section>
  );
}

function ProfileEditor({ agent, agents, onAgent, notify }: {
  agent: string;
  agents: AgentOption[];
  onAgent: (id: string) => void;
  notify: (message: string) => void;
}) {
  const [profile, setProfile] = useState<CoreBlock>();
  const [draft, setDraft] = useState<CoreSlots>();
  const [reload, setReload] = useState(0);
  const [pending, setPending] = useState(false);
  const [problem, setProblem] = useState("");
  const [conflict, setConflict] = useState(false);
  const [importOpen, setImportOpen] = useState(false);
  const path = "/memory/core?" + new URLSearchParams({ agent_id: agent });

  useEffect(() => {
    const controller = new AbortController();
    api<CoreBlock>(path, { signal: controller.signal }).then(block => {
      if (controller.signal.aborted) return;
      setProfile(block);
      setDraft(block.core_slots);
    }).catch(err => {
      if (!controller.signal.aborted) setProblem(errorMessage(err));
    });
    return () => controller.abort();
  }, [path, reload]);

  const canonical = draft && normalizedSlots(draft);
  const dirty = Boolean(canonical && profile && coreFields.some(([field]) => canonical[field] !== profile.core_slots[field]));
  const bytes = dirty && canonical ? coreBytes(canonical) : (profile?.token_count ?? 0);
  const limit = profile?.max_tokens || coreLimit;
  const overLimit = bytes > limit;

  function reloadProfile() {
    setProfile(undefined);
    setDraft(undefined);
    setConflict(false);
    setProblem("");
    setReload(value => value + 1);
  }

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!profile || !canonical || !dirty || pending || conflict || overLimit) return;
    setPending(true);
    setProblem("");
    try {
      const block = await api<CoreBlock>("/memory/core", {
        ...jsonBody({ agent_id: agent, expected_version: profile.version, core_slots: canonical }),
        method: "PUT",
      });
      setProfile(block);
      setDraft(block.core_slots);
      notify("Core profile saved.");
    } catch (err) {
      if (err instanceof GatewayError && err.status === 409) setConflict(true);
      else setProblem(errorMessage(err));
    } finally {
      setPending(false);
    }
  }

  async function exportProfile(format: MarkdownFormat) {
    setPending(true);
    setProblem("");
    try {
      const params = new URLSearchParams({ format, agent_id: agent });
      const file = await api<{ filename: string; markdown: string }>("/memory/core/export?" + params);
      const url = URL.createObjectURL(new Blob([file.markdown], { type: "text/markdown;charset=utf-8" }));
      const link = document.createElement("a");
      link.href = url;
      link.download = file.filename;
      document.body.append(link);
      link.click();
      link.remove();
      window.setTimeout(() => URL.revokeObjectURL(url), 1000);
    } catch (err) {
      setProblem(errorMessage(err));
    } finally {
      setPending(false);
    }
  }

  return (
    <>
      <label className="studio-field memory-scope">
        <span>Profile scope</span>
        <select value={agent} onChange={event => onAgent(event.target.value)} disabled={pending}>
          <option value="">User Global</option>
          {agents.map(option => <option value={option.id} key={option.id}>{option.label} · Agent-Scoped</option>)}
        </select>
      </label>
      {problem && <p className="memory-error" role="alert">{problem}</p>}
      {draft && profile ? (
        <form className="memory-profile-form" onSubmit={save}>
          <div className="memory-meter" data-warning={bytes > limit * 0.85}>
            <div><span>Profile size</span><output>{bytes.toLocaleString()} / {limit.toLocaleString()} B</output></div>
            <progress aria-label="Core profile size" value={Math.min(bytes, limit)} max={limit} />
            {overLimit && <p role="status">Shorten the profile to fit within 4 KiB.</p>}
          </div>
          <div className="memory-profile-fields">
            {coreFields.map(([field, label]) => (
              <label className="studio-field" key={field}>
                <span>{label}</span>
                <textarea rows={2} value={draft[field]} disabled={pending}
                  onChange={event => setDraft({ ...draft, [field]: event.target.value })} />
              </label>
            ))}
          </div>
          {conflict && (
            <div className="memory-conflict" role="alert">
              <p>This profile changed elsewhere. Reload the saved profile to replace this draft and continue.</p>
              <button className="studio-button" type="button" onClick={reloadProfile}><Icon name="refresh" size={15} />Reload saved profile</button>
            </div>
          )}
          <div className="memory-actions">
            <button className="studio-button" data-variant="primary" type="submit" disabled={!dirty || pending || conflict || overLimit}>
              <Icon name="check" size={15} /> Save profile
            </button>
          </div>
        </form>
      ) : problem ? (
        <button className="studio-button" type="button" onClick={reloadProfile}>Retry profile</button>
      ) : <p className="memory-empty" role="status">Loading profile…</p>}
      {profile && <div className="memory-markdown memory-actions">
        <button className="studio-button" type="button" disabled={pending} onClick={() => void exportProfile("user_md")}><Icon name="download" size={15} /> Export USER.md</button>
        <button className="studio-button" type="button" disabled={pending} onClick={() => void exportProfile("soul_md")}><Icon name="download" size={15} /> Export SOUL.md</button>
        <button className="studio-button" type="button" disabled={pending} onClick={() => setImportOpen(true)}><Icon name="upload" size={15} /> Import Markdown</button>
      </div>}
      {importOpen && <ImportProfile agent={agent} scope={agents.find(option => option.id === agent)?.label ?? "User Global"}
        onClose={() => setImportOpen(false)} onImport={block => {
          setProfile(block);
          setDraft(block.core_slots);
          setConflict(false);
          setProblem("");
          setImportOpen(false);
          notify("Core profile imported.");
        }} />}
    </>
  );
}

function ImportProfile({ agent, scope, onClose, onImport }: {
  agent: string;
  scope: string;
  onClose: () => void;
  onImport: (profile: CoreBlock) => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [format, setFormat] = useState<MarkdownFormat>("user_md");
  const [content, setContent] = useState("");
  const [problem, setProblem] = useState("");
  const [pending, setPending] = useState(false);
  const [reading, setReading] = useState(false);
  const overLimit = new TextEncoder().encode(content).byteLength > importLimit;

  useEffect(() => {
    const element = dialog.current;
    if (element && !element.open) element.showModal();
  }, []);

  async function readFile(file: File) {
    setProblem("");
    if (file.size > importLimit) {
      setProblem("Choose a Markdown file of 16 KiB or less.");
      return;
    }
    setReading(true);
    try {
      const text = await file.text();
      if (file.name.toLowerCase() === "soul.md") setFormat("soul_md");
      if (file.name.toLowerCase() === "user.md") setFormat("user_md");
      setContent(text);
    } catch (err) {
      setProblem(errorMessage(err));
    } finally {
      setReading(false);
    }
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!content.trim() || overLimit || pending || reading) return;
    setPending(true);
    setProblem("");
    try {
      const block = await api<CoreBlock>("/memory/core/import", jsonBody({ format, agent_id: agent, content }));
      dialog.current?.close();
      onImport(block);
    } catch (err) {
      setProblem(errorMessage(err));
      setPending(false);
    }
  }

  return (
    <dialog className="studio-dialog memory-dialog" ref={dialog} aria-labelledby="memory-import-title"
      onCancel={event => { if (pending) event.preventDefault(); }} onClose={onClose}>
      <h2 id="memory-import-title">Import USER.md or SOUL.md</h2>
      <p>Import replaces the core profile for {scope}.</p>
      <form onSubmit={submit}>
        <label className="studio-field"><span>File format</span>
          <select value={format} disabled={pending || reading} onChange={event => setFormat(event.target.value as MarkdownFormat)}>
            <option value="user_md">USER.md</option><option value="soul_md">SOUL.md</option>
          </select>
        </label>
        <label className="studio-field"><span>Markdown file</span>
          <input type="file" accept=".md,.markdown,text/markdown,text/plain" disabled={pending || reading}
            onChange={event => { const file = event.target.files?.[0]; if (file) void readFile(file); }} />
        </label>
        <label className="studio-field"><span>Markdown content</span>
          <textarea rows={7} value={content} disabled={pending || reading} onChange={event => setContent(event.target.value)} />
        </label>
        {overLimit && <p className="memory-error" role="alert">Markdown must be 16 KiB or less.</p>}
        {problem && <p className="memory-error" role="alert">{problem}</p>}
        <div className="memory-actions">
          <button className="studio-button" type="button" disabled={pending} onClick={() => dialog.current?.close()}>Cancel</button>
          <button className="studio-button" data-variant="primary" type="submit" disabled={pending || reading || overLimit || !content.trim()}>
            {pending ? "Importing…" : "Import profile"}
          </button>
        </div>
      </form>
    </dialog>
  );
}
