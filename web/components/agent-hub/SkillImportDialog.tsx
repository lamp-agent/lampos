import { useEffect, useLayoutEffect, useRef, useState, type FormEvent } from "react";
import { api, errorMessage, GatewayError, jsonBody } from "../../lib/gateway";

const maxBytes = 64 * 1024;

type Draft = { name: string; content: string };
type Metadata = { name: string; description: string; tools: string[] | null; sandbox: string };
export type SkillImportReceipt = { name: string; bundle_digest?: string };
type Preview =
  | { draft: Draft; metadata: Metadata }
  | { draft: Draft; error: string; retryable: boolean };

export function SkillImportDialog({ onCancel, onImported }: {
  onCancel: () => void;
  onImported: (receipt: SkillImportReceipt) => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const submission = useRef<AbortController | null>(null);
  const [draft, setDraft] = useState<Draft>({ name: "", content: "" });
  const [preview, setPreview] = useState<Preview | null>(null);
  const [attempt, setAttempt] = useState(0);
  const [overwrite, setOverwrite] = useState(false);
  const [reading, setReading] = useState(false);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const overLimit = draft.content.length > maxBytes || new TextEncoder().encode(draft.content).byteLength > maxBytes;
  const current = preview?.draft === draft ? preview : null;
  const metadata = current && "metadata" in current ? current.metadata : null;

  useLayoutEffect(() => {
    const element = dialog.current;
    element?.showModal();
    return () => { element?.close(); submission.current?.abort(); };
  }, []);

  useEffect(() => {
    if (!draft.content.trim() || overLimit) return;
    const controller = new AbortController();
    const timer = window.setTimeout(async () => {
      try {
        const metadata = await api<Metadata>("/skills/import?preview=true", {
          ...jsonBody({ ...draft, overwrite: false }), signal: controller.signal,
        });
        if (!controller.signal.aborted) setPreview({ draft, metadata });
      } catch (cause) {
        if (!controller.signal.aborted) setPreview({
          draft, error: errorMessage(cause), retryable: !(cause instanceof GatewayError) || cause.status >= 500 || cause.status === 429,
        });
      }
    }, 350);
    return () => { window.clearTimeout(timer); controller.abort(); };
  }, [draft, overLimit, attempt]);

  async function readFile(file: File) {
    setError("");
    setDraft({ name: "", content: "" });
    if (!/\.md$/i.test(file.name) || file.size > maxBytes) {
      setError("Choose a .md file of 64 KiB or less.");
      return;
    }
    setReading(true);
    try {
      const content = new TextDecoder("utf-8", { fatal: true }).decode(await file.arrayBuffer());
      setDraft({ name: /^skill\.md$/i.test(file.name) ? "" : file.name.slice(0, -3), content });
    } catch {
      setError("Couldn’t read this file as UTF-8 Markdown.");
    } finally {
      setReading(false);
    }
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!metadata || reading || submission.current) return;
    const controller = new AbortController();
    submission.current = controller;
    setPending(true);
    setError("");
    try {
      const result = await api<SkillImportReceipt>("/skills/import", {
        ...jsonBody({ ...draft, overwrite }), signal: controller.signal,
      });
      if (!controller.signal.aborted) onImported(result);
    } catch (cause) {
      if (!controller.signal.aborted) setError(cause instanceof GatewayError && cause.status === 409
        ? "This skill already exists. Select “Replace existing skill” to update it." : errorMessage(cause));
    } finally {
      submission.current = null;
      if (!controller.signal.aborted) setPending(false);
    }
  }

  return (
    <dialog ref={dialog} className="studio-dialog skill-import-dialog" aria-labelledby="skill-import-title"
      onCancel={event => { event.preventDefault(); if (!pending) onCancel(); }}>
      <h2 id="skill-import-title">Import SKILL.md</h2>
      <form onSubmit={submit}>
        <fieldset disabled={pending || reading}>
          <label className="studio-field">Markdown file
            <input type="file" accept=".md,text/markdown" onChange={event => {
              const file = event.currentTarget.files?.[0];
              if (file) void readFile(file);
            }}/>
          </label>
          <label className="studio-field">Markdown content
            <textarea placeholder="Paste SKILL.md here or choose a file above." rows={7} spellCheck={false}
              value={draft.content} onChange={event => { setError(""); setDraft({ ...draft, content: event.target.value }); }}/>
          </label>
          <label className="studio-field">Fallback name
            <input placeholder="Used when the frontmatter has no name" value={draft.name} spellCheck={false}
              onChange={event => { setError(""); setDraft({ ...draft, name: event.target.value }); }}/>
          </label>
        </fieldset>
        {overLimit && <p className="error" role="alert">Markdown must fit within 64 KiB.</p>}
        {!overLimit && draft.content.trim() && <section className="skill-import-preview" aria-label="Skill preview">
          <h3>Skill preview</h3>
          {metadata && <>
            <strong>{metadata.name}</strong>
            <p>{metadata.description}</p>
            <dl>
              <div><dt>Tools</dt><dd>{metadata.tools?.join(", ") || "None"}</dd></div>
              <div><dt>Sandbox</dt><dd>{metadata.sandbox}</dd></div>
            </dl>
          </>}
          {current && "error" in current && <p role="status">{current.error} {current.retryable &&
            <button type="button" className="text-btn" onClick={() => { setPreview(null); setAttempt(value => value + 1); }}>Retry preview</button>}
          </p>}
          {!current && <p role="status">Checking Markdown…</p>}
        </section>}
        <label className="skill-import-replace">
          <input type="checkbox" checked={overwrite} disabled={pending || reading}
            onChange={event => { setError(""); setOverwrite(event.target.checked); }}/>
          Replace existing skill
        </label>
        {error && <p className="error" role="alert">{error}</p>}
        <div className="skill-import-actions">
          <button type="button" className="secondary" onClick={onCancel} disabled={pending}>Cancel</button>
          <button type="submit" className="primary" disabled={!metadata || reading || pending}>{pending ? "Importing…" : "Import skill"}</button>
        </div>
      </form>
    </dialog>
  );
}
