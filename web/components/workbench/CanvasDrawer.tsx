import { useCallback, useEffect, useRef, useState } from "react";
import { api, errorMessage, GatewayError, jsonBody } from "../../lib/gateway";
import {
  canvasPath,
  checkedDocument,
  selectedLines,
  withinCanvasLimit,
  type CanvasDoc,
  type CanvasLink,
} from "../../lib/canvas";
import { CanvasPreview } from "./CanvasPreview";
import { CanvasDiff, CanvasHistory } from "./CanvasHistory";
import { Icon } from "./Symbol";

type Editor = { base: CanvasDoc; draft: string; incoming?: CanvasDoc };
const tabs = ["Edit", "Preview", "History"] as const;
export function CanvasDrawer({
  session,
  link,
  hint,
  active,
  archived,
  onDirty,
  onClose,
  onSent,
}: {
  session: string;
  link: CanvasLink;
  hint: number;
  active: boolean;
  archived: boolean;
  onDirty: (dirty: boolean) => void;
  onClose: () => void;
  onSent: () => void;
}) {
  const [editor, setEditor] = useState<Editor | null>(null);
  const [tab, setTab] = useState<(typeof tabs)[number]>("Edit");
  const [error, setError] = useState(""),
    [notice, setNotice] = useState("");
  const [busy, setBusy] = useState(false),
    [reload, setReload] = useState(0);
  const [selection, setSelection] = useState<ReturnType<typeof selectedLines>>(null);
  const [instruction, setInstruction] = useState("");
  const [compare, setCompare] = useState(false);
  const job = useRef<AbortController | null>(null);
  const sendKey = useRef({ body: "", key: "" });
  const path = canvasPath(session, link.id);
  const dirty = !!editor && editor.base.content !== editor.draft;
  const receive = useCallback((doc: CanvasDoc) => {
    setEditor((old) => {
      if (old && doc.current_revision <= (old.incoming || old.base).current_revision) return old;
      if (old && old.draft !== old.base.content && old.draft !== doc.content)
        return { ...old, incoming: doc };
      return { base: doc, draft: doc.content };
    });
  }, []);
  useEffect(() => {
    const c = new AbortController();
    void api<CanvasDoc>(path, { signal: c.signal, cache: "no-store" })
      .then((doc) => {
        if (!c.signal.aborted) receive(checkedDocument(doc, session, link.id));
      })
      .catch((e) => {
        if (!c.signal.aborted) {
          setError(errorMessage(e));
          if (e instanceof GatewayError && [401, 403, 404].includes(e.status)) setEditor(null);
        }
      });
    return () => c.abort();
  }, [path, session, link.id, hint, reload, receive]);
  useEffect(() => () => job.current?.abort(), []);
  useEffect(() => {
    onDirty(dirty);
    return () => onDirty(false);
  }, [dirty, onDirty]);
  useEffect(() => {
    setSelection(null);
  }, [editor?.base.current_revision, editor?.incoming?.current_revision]);
  useEffect(() => {
    if (!dirty) return;
    function leave(e: BeforeUnloadEvent) {
      e.preventDefault();
      e.returnValue = "";
    }
    window.addEventListener("beforeunload", leave);
    return () => window.removeEventListener("beforeunload", leave);
  }, [dirty]);
  async function save(content: string) {
    if (!editor || editor.incoming || archived || job.current) return;
    if (!withinCanvasLimit(content)) {
      setError("Canvas limit: 128 KiB of UTF-8 text and 2,048 lines.");
      return;
    }
    const c = new AbortController();
    job.current = c;
    setBusy(true);
    setError("");
    setNotice("");
    try {
      const saved = checkedDocument(
        await api<CanvasDoc>(path, {
          ...jsonBody({ expected_revision: editor.base.current_revision, content }),
          method: "PUT",
          signal: c.signal,
        }),
        session,
        link.id,
      );
      if (c.signal.aborted) return;
      setEditor((old) =>
        old?.incoming && old.incoming.current_revision > saved.current_revision
          ? { base: old.incoming, draft: old.incoming.content }
          : { base: saved, draft: saved.content },
      );
      setSelection(null);
      setCompare(false);
      setNotice("Saved v" + saved.current_revision + ".");
      setTab("Edit");
    } catch (e) {
      if (!c.signal.aborted) {
        setError(errorMessage(e));
        setReload((n) => n + 1);
      }
    } finally {
      if (!c.signal.aborted) {
        setBusy(false);
        job.current = null;
      }
    }
  }
  async function ask() {
    if (!editor || !selection || !instruction.trim() || dirty || editor.incoming || archived || job.current)
      return;
    const c = new AbortController();
    job.current = c;
    setBusy(true);
    setError("");
    setNotice("");
    try {
      const body = {
        text: instruction.trim(),
        mode: active ? "queue" : "auto",
        canvas_selection: { canvas_id: link.id, base_revision: editor.base.current_revision, ...selection },
      };
      const serialized = JSON.stringify(body);
      if (sendKey.current.body !== serialized)
        sendKey.current = { body: serialized, key: crypto.randomUUID() };
      const init = jsonBody(body),
        headers = new Headers(init.headers);
      headers.set("Idempotency-Key", sendKey.current.key);
      await api("/sessions/" + encodeURIComponent(session) + "/messages", {
        ...init,
        headers,
        signal: c.signal,
      });
      if (!c.signal.aborted) {
        setInstruction("");
        setSelection(null);
        setNotice(active ? "Question queued." : "Question sent.");
        sendKey.current = { body: "", key: "" };
        onSent();
      }
    } catch (e) {
      if (!c.signal.aborted) {
        setError(errorMessage(e));
        if (e instanceof GatewayError && [409, 412].includes(e.status)) setReload((n) => n + 1);
      }
    } finally {
      if (!c.signal.aborted) {
        job.current = null;
        setBusy(false);
      }
    }
  }
  const head = editor?.incoming || editor?.base;
  function select(input: HTMLTextAreaElement) {
    if (dirty || editor?.incoming || archived) {
      setSelection(null);
      return;
    }
    const s = selectedLines(input.value, input.selectionStart, input.selectionEnd);
    if (s && (s.end_line - s.start_line >= 100 || new TextEncoder().encode(s.selected_text).length > 8192)) {
      setSelection(null);
      setNotice("Select up to 100 lines and 8 KiB of text.");
      return;
    }
    setSelection(s);
  }
  return (
    <aside className="canvas-drawer" aria-label="Co-editing canvas">
      <header>
        <div>
          <small>Canvas {head && "· v" + head.current_revision}</small>
          <h2>{head?.title || link.title}</h2>
        </div>
        <button className="icon-btn" aria-label="Close canvas" onClick={onClose}>
          <Icon name="close" />
        </button>
      </header>
      {error && (
        <p role="alert" className="error">
          {error}{" "}
          <button
            className="text-btn"
            onClick={() => {
              setError("");
              setReload((n) => n + 1);
            }}
          >
            Refresh canvas
          </button>
        </p>
      )}
      {notice && <p role="status">{notice}</p>}
      {!editor && !error && <p role="status">Opening canvas…</p>}
      {editor && head && (
        <>
          <nav aria-label="Canvas views">
            {tabs.map((t) => (
              <button key={t} aria-pressed={tab === t} onClick={() => setTab(t)}>
                {t}
              </button>
            ))}
          </nav>
          {editor.incoming && (
            <section className="canvas-conflict">
              <strong>
                Revision v{head.current_revision} arrived while you edited v{editor.base.current_revision}.
              </strong>
              <button className="text-btn" onClick={() => setCompare(!compare)}>
                {compare ? "Hide comparison" : "Compare latest with draft"}
              </button>
              {compare && (
                <>
                  <CanvasDiff before={head.content} after={editor.draft} />
                  <button
                    className="secondary"
                    onClick={() => {
                      setEditor({ ...editor, base: head, incoming: undefined });
                      setTab("Edit");
                      setCompare(false);
                      setError("");
                      setNotice("Review and save your draft against v" + head.current_revision + ".");
                    }}
                  >
                    Keep my draft and edit against v{head.current_revision}
                  </button>
                  <button
                    className="text-btn"
                    onClick={() => {
                      if (window.confirm("Discard your unsaved draft and load the latest revision?")) {
                        setEditor({ base: head, draft: head.content });
                        setCompare(false);
                        setError("");
                      }
                    }}
                  >
                    Discard draft and load latest
                  </button>
                </>
              )}
            </section>
          )}
          {tab === "Edit" && (
            <>
              <label className="canvas-source-label">
                {head.language || head.kind}
                <textarea
                  aria-label="Canvas source"
                  spellCheck={false}
                  value={editor.draft}
                  readOnly={archived || busy}
                  onSelect={(e) => select(e.currentTarget)}
                  onChange={(e) => {
                    const draft = e.target.value;
                    setEditor((old) => (old ? { ...old, draft } : old));
                    setNotice("");
                    setSelection(null);
                  }}
                />
              </label>
              <div className="canvas-row">
                <small>
                  {dirty
                    ? "Unsaved changes"
                    : "v" + editor.base.current_revision + " · " + editor.base.updated_by.toLowerCase()}
                </small>
                <span className="spacer" />
                {!archived && (
                  <button
                    className="primary"
                    disabled={busy || !dirty || !!editor.incoming}
                    onClick={() => void save(editor.draft)}
                  >
                    Save canvas
                  </button>
                )}
              </div>
              {!archived && !selection && (
                <p className="muted">
                  {dirty
                    ? "Save your edits to ask about specific lines."
                    : "Highlight lines to ask the agent about them."}
                </p>
              )}
              {selection && !archived && (
                <form
                  className="canvas-question"
                  onSubmit={(e) => {
                    e.preventDefault();
                    void ask();
                  }}
                >
                  <label>
                    Ask about lines {selection.start_line}–{selection.end_line}
                    <textarea
                      aria-label="Selection instruction"
                      value={instruction}
                      disabled={busy}
                      onChange={(e) => setInstruction(e.target.value)}
                      placeholder="What should change?"
                    />
                  </label>
                  <button className="secondary" disabled={busy || !instruction.trim() || !!editor.incoming}>
                    {active ? "Queue selection question" : "Ask about selection"}
                  </button>
                </form>
              )}
            </>
          )}
          {tab === "Preview" && (
            <div className="canvas-preview">
              <CanvasPreview source={editor.draft} kind={head.kind} language={head.language} />
            </div>
          )}
          {tab === "History" && (
            <CanvasHistory
              key={head.current_revision}
              current={head}
              requested={link.revision}
              canRestore={!dirty && !busy && !archived && !editor.incoming}
              onRestore={(v) => void save(v)}
            />
          )}
        </>
      )}
    </aside>
  );
}
