import { useEffect, useMemo, useState } from "react";
import { api, errorMessage } from "../../lib/gateway";
import { canvasPath, checkedDocument, lineDiff, type CanvasDoc } from "../../lib/canvas";

export function CanvasDiff({ before, after }: { before: string; after: string }) {
  const changes = useMemo(() => lineDiff(before, after), [before, after]);
  return (
    <pre className="canvas-diff" aria-label="Line differences">
      {changes.map((v, i) => (
        <span className={v.type} key={i}>
          {v.type === "added" ? "+ " : v.type === "removed" ? "− " : "  "}
          {v.text}
          {"\n"}
        </span>
      ))}
    </pre>
  );
}
interface Revision {
  revision: number;
  author_type: string;
  patch_summary?: string;
}
export function CanvasHistory({
  current,
  requested,
  canRestore,
  onRestore,
}: {
  current: CanvasDoc;
  requested: number;
  canRestore: boolean;
  onRestore: (text: string) => void;
}) {
  const [rows, setRows] = useState<Revision[]>([]);
  const [page, setPage] = useState(0),
    [more, setMore] = useState(false);
  const [selected, setSelected] = useState(Math.min(requested, current.current_revision));
  const [pair, setPair] = useState<{ previous: CanvasDoc | null; doc: CanvasDoc } | null>(null);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);
  const { session_id: sid, canvas_id: id } = current;
  useEffect(() => {
    const c = new AbortController();
    setLoading(true);
    setError("");
    void api<{ revisions: Revision[] }>(
      canvasPath(sid, id, true) + "&limit=25" + (page ? "&before=" + page : ""),
      { signal: c.signal },
    )
      .then((result) => {
        if (
          !Array.isArray(result.revisions) ||
          result.revisions.some(
            (r) => !Number.isSafeInteger(r.revision) || r.revision < 1 || (page && r.revision >= page),
          )
        )
          throw new Error("Invalid canvas history.");
        if (!c.signal.aborted) {
          setRows((list) => (page ? [...list, ...result.revisions] : result.revisions));
          setMore((result.revisions.at(-1)?.revision || 0) > 1);
        }
      })
      .catch((e) => {
        if (!c.signal.aborted) setError(errorMessage(e));
      })
      .finally(() => {
        if (!c.signal.aborted) setLoading(false);
      });
    return () => c.abort();
  }, [id, sid, page]);
  useEffect(() => {
    const c = new AbortController();
    setPair(null);
    setError("");
    async function at(rev: number) {
      return checkedDocument(
        await api<CanvasDoc>(canvasPath(sid, id) + "&revision=" + rev, { signal: c.signal }),
        sid,
        id,
        rev,
      );
    }
    async function previous() {
      if (selected === 1) return null;
      const result = await api<{ revisions: Revision[] }>(
        canvasPath(sid, id, true) + "&limit=1&before=" + selected,
        { signal: c.signal },
      );
      const rev = result.revisions[0]?.revision;
      if (rev == null) return null;
      if (!Number.isSafeInteger(rev) || rev < 1 || rev >= selected)
        throw new Error("Unexpected prior revision.");
      return at(rev);
    }
    void Promise.all([at(selected), previous()])
      .then(([doc, previous]) => {
        if (!c.signal.aborted) setPair({ previous, doc });
      })
      .catch((e) => {
        if (!c.signal.aborted) setError(errorMessage(e));
      });
    return () => c.abort();
  }, [id, sid, selected]);
  const options = rows.some((r) => r.revision === selected)
    ? rows
    : [{ revision: selected, author_type: "" }, ...rows];
  return (
    <section className="canvas-history">
      <div className="canvas-row">
        <label>
          Revision{" "}
          <select
            aria-label="Canvas revision"
            value={selected}
            onChange={(e) => setSelected(Number(e.target.value))}
          >
            {options.map((r) => (
              <option key={r.revision} value={r.revision}>
                v{r.revision}
                {r.author_type && " · " + r.author_type.toLowerCase()}
              </option>
            ))}
          </select>
        </label>
        {more && (
          <button className="text-btn" disabled={loading} onClick={() => setPage(rows.at(-1)!.revision)}>
            Older revisions
          </button>
        )}
      </div>
      {error && (
        <p className="error" role="alert">
          {error}
        </p>
      )}
      {pair && (
        <>
          <h3>
            {pair.previous ? "v" + pair.previous.current_revision + " → v" + selected : "Initial revision"}
          </h3>
          <p>{rows.find((r) => r.revision === selected)?.patch_summary}</p>
          <CanvasDiff before={pair.previous?.content || ""} after={pair.doc.content} />
          {selected !== current.current_revision && (
            <button className="secondary" disabled={!canRestore} onClick={() => onRestore(pair.doc.content)}>
              Restore v{selected} as a new revision
            </button>
          )}
        </>
      )}
    </section>
  );
}
