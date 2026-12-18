import { useEffect, useId, useRef, useState, type FormEvent } from "react";
import { AudioLines, FileText, Files, Paperclip, Quote, Scan } from "lucide-react";
import {
  createMemoryEvidence, errorMessage, listMemoryEvidence, type EvidenceAnchor, type EvidenceLocation,
} from "../../lib/gateway";

const sources = {
  document_page: { label: "Document page", icon: FileText },
  image_region: { label: "Image region", icon: Scan },
  audio_video_span: { label: "Audio or video clip", icon: AudioLines },
  artifact_chunk: { label: "Artifact", icon: Paperclip },
};

function timestamp(ms: number) {
  const minutes = Math.floor(ms / 60000);
  const seconds = String(Math.floor(ms / 1000) % 60).padStart(2, "0");
  const fraction = ms % 1000 ? "." + String(ms % 1000).padStart(3, "0") : "";
  return `${minutes}:${seconds}${fraction}`;
}

const percent = (n: number) => Number((n * 100).toFixed(2)) + "%";

function locator(anchor: EvidenceAnchor) {
  switch (anchor.modality) {
    case "document_page": return "Page " + anchor.page_number;
    case "image_region": return anchor.bbox_json.slice(2).map(percent).join(" × ");
    case "audio_video_span": return timestamp(anchor.start_ms) + "–" + timestamp(anchor.end_ms);
    case "artifact_chunk": return anchor.content_sha256.slice(0, 8);
  }
}

function SourceDetails({ anchor }: { anchor: EvidenceAnchor }) {
  const box = anchor.modality === "image_region" && anchor.bbox_json;
  return (
    <div className="memory-inspector memory-evidence-detail">
      <strong>{anchor.title || sources[anchor.modality].label} · {locator(anchor)}</strong>
      {box && <div className="memory-region">
        <svg viewBox="0 0 100 100" aria-hidden="true">
          <rect x={100 * box[0]} y={100 * box[1]} width={100 * box[2]} height={100 * box[3]} />
        </svg>
        <span>Left {percent(box[0])} · Top {percent(box[1])}<br />Width {percent(box[2])} · Height {percent(box[3])}</span>
      </div>}
      {anchor.quote_excerpt && <blockquote>{anchor.quote_excerpt}</blockquote>}
      <dl>
        <div><dt>Source</dt><dd>{anchor.artifact_uri}</dd></div>
        <div><dt>SHA-256</dt><dd><code>{anchor.content_sha256}</code></dd></div>
        <div><dt>Evidence ID</dt><dd><code>{anchor.evidence_id}</code></dd></div>
      </dl>
    </div>
  );
}

export function MemoryEvidence({ memoryID, count, readOnly }: { memoryID: string; count: number; readOnly: boolean }) {
  const [active, setActive] = useState(false);
  const [adding, setAdding] = useState(false);
  const [items, setItems] = useState<EvidenceAnchor[]>();
  const [selected, setSelected] = useState("");
  const [problem, setProblem] = useState("");
  const [revision, setRevision] = useState(0);
  const total = items?.length ?? count;
  const detail = items?.find(anchor => anchor.evidence_id === selected);

  useEffect(() => {
    if (!active) return;
    const controller = new AbortController();
    setProblem("");
    setItems(undefined);
    listMemoryEvidence(memoryID, controller.signal).then(result => {
      if (!controller.signal.aborted) setItems(result.items ?? []);
    }).catch(err => {
      if (!controller.signal.aborted) setProblem(errorMessage(err));
    });
    return () => controller.abort();
  }, [active, memoryID, revision]);

  return (
    <div className="memory-evidence">
      <div className="memory-actions">
        {(total > 0 || active) && <button type="button" className="studio-badge" aria-expanded={active}
          onClick={() => setActive(!active)}>
          <Files size={14} aria-hidden /> {total === 1 ? "1 source" : total + " sources"}
        </button>}
        {!readOnly && <button type="button" className="studio-badge" onClick={() => setAdding(true)}>
          <Paperclip size={14} aria-hidden /> Attach evidence
        </button>}
      </div>
      {active && (problem ? <div className="memory-actions">
        <span role="alert" className="memory-error">{problem}</span>
        <button type="button" className="studio-badge" onClick={() => setRevision(n => n + 1)}>Retry sources</button>
      </div> : !items ? <span role="status">Loading sources…</span> : items.length === 0 ? <span>No sources attached.</span> : <>
        <div className="memory-actions" role="group" aria-label="Evidence sources">
          {items.map(anchor => {
            const { icon: Icon, label } = sources[anchor.modality];
            const pressed = detail === anchor;
            return <button key={anchor.evidence_id} type="button" className="studio-badge" aria-pressed={pressed}
              onClick={() => setSelected(pressed ? "" : anchor.evidence_id)}>
              <Icon size={14} aria-hidden />
              <span>{anchor.title || label} · {locator(anchor)}</span>
              {anchor.quote_excerpt && <Quote size={12} aria-hidden />}
            </button>;
          })}
        </div>
        {detail && <SourceDetails anchor={detail} />}
      </>)}
      {adding && !readOnly && <AttachEvidence memoryID={memoryID} onClose={() => setAdding(false)} onCreate={anchor => {
        setSelected(anchor.evidence_id);
        setActive(true);
        setRevision(n => n + 1);
      }} />}
    </div>
  );
}

function readLocation(modality: EvidenceLocation["modality"], form: FormData): EvidenceLocation {
  switch (modality) {
    case "document_page": return { modality, page_number: Number(form.get("page")) };
    case "image_region": {
      const [x, y, w, h] = ["Left", "Top", "Width", "Height"].map(name => Number(form.get(name)) / 100);
      if (x + w > 1 || y + h > 1) throw new Error("Keep the selected region inside the image.");
      return { modality, bbox_json: [x, y, w, h] };
    }
    case "audio_video_span": {
      const start_ms = Math.round(Number(form.get("start")) * 1000);
      const end_ms = Math.round(Number(form.get("end")) * 1000);
      if (start_ms >= end_ms) throw new Error("Choose an end time after the start.");
      return { modality, start_ms, end_ms };
    }
    case "artifact_chunk": return { modality };
  }
}

function AttachEvidence({ memoryID, onClose, onCreate }: {
  memoryID: string;
  onClose: () => void;
  onCreate: (anchor: EvidenceAnchor) => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const heading = useId();
  const [modality, setModality] = useState<EvidenceLocation["modality"]>("document_page");
  const [digest, setDigest] = useState("");
  const [reading, setReading] = useState(false);
  const [pending, setPending] = useState(false);
  const [problem, setProblem] = useState("");

  useEffect(() => { dialog.current?.showModal(); }, []);

  async function hashFile(file: File) {
    setProblem("");
    setDigest("");
    if (file.size > 64 * 1024 * 1024) {
      setProblem("For files over 64 MiB, paste the SHA-256 hash.");
      return;
    }
    setReading(true);
    try {
      const bytes = await crypto.subtle.digest("SHA-256", await file.arrayBuffer());
      setDigest(Array.from(new Uint8Array(bytes), n => n.toString(16).padStart(2, "0")).join(""));
    } catch {
      setProblem("Couldn’t calculate the hash. Paste the SHA-256 hash instead.");
    } finally {
      setReading(false);
    }
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (pending || reading) return;
    const form = new FormData(event.currentTarget);
    const value = (name: string) => String(form.get(name) ?? "").trim();
    setProblem("");
    setPending(true);
    try {
      const uri = value("uri");
      const bytes = (s: string) => new TextEncoder().encode(s).length;
      if (bytes(uri) > 2048) throw new Error("Use a source address of 2 KiB or less.");
      if (bytes(value("title")) > 256) throw new Error("Shorten the title to 256 bytes or less.");
      if (bytes(value("quote")) > 2048) throw new Error("Shorten the quote to 2 KiB or less.");
      if (!URL.canParse(uri) || !/^(artifact|https):\/\/[^/?#@\s]+(\/[^?#\s]*)?$/.test(uri)) {
        throw new Error("Enter an artifact:// or https:// address without credentials, query parameters or fragments.");
      }
      const anchor = await createMemoryEvidence({
        ...readLocation(modality, form), memory_id: memoryID, artifact_uri: uri,
        title: value("title"), content_sha256: digest.toLowerCase(), quote_excerpt: value("quote"),
      });
      dialog.current?.close();
      onCreate(anchor);
    } catch (err) {
      setProblem(errorMessage(err));
      setPending(false);
    }
  }

  return (
    <dialog className="studio-dialog memory-dialog" ref={dialog} aria-labelledby={heading}
      onCancel={event => { if (pending) event.preventDefault(); }} onClose={onClose}>
      <h2 id={heading}>Attach evidence</h2>
      <form onSubmit={submit}>
        <label className="studio-field"><span>Source type</span>
          <select value={modality} disabled={pending} onChange={event => setModality(event.target.value as EvidenceLocation["modality"])}>
            {Object.entries(sources).map(([key, source]) => <option value={key} key={key}>{source.label}</option>)}
          </select>
        </label>
        <label className="studio-field"><span>Source title (optional)</span>
          <input name="title" maxLength={256} placeholder="Quarterly review" disabled={pending} />
        </label>
        <label className="studio-field"><span>Source URI</span>
          <input name="uri" required maxLength={2048} placeholder="artifact://… or https://…" disabled={pending} />
        </label>
        {modality === "document_page" && <label className="studio-field"><span>Page number</span>
          <input type="number" required min={1} max={2147483647} name="page" disabled={pending} />
        </label>}
        {modality === "image_region" && <div className="memory-composer-fields">
          {["Left", "Top", "Width", "Height"].map((name, i) => <label className="studio-field" key={name}><span>{name} (%)</span>
            <input type="number" required min={i < 2 ? 0 : 0.01} step="0.01" max={100} name={name} disabled={pending} />
          </label>)}
        </div>}
        {modality === "audio_video_span" && <div className="memory-composer-fields">
          <label className="studio-field"><span>Start (seconds)</span>
            <input type="number" required min={0} step="0.001" name="start" disabled={pending} />
          </label>
          <label className="studio-field"><span>End (seconds)</span>
            <input type="number" required min="0.001" step="0.001" name="end" disabled={pending} />
          </label>
        </div>}
        <label className="studio-field"><span>Quote (optional)</span>
          <textarea name="quote" rows={2} maxLength={2048} disabled={pending} />
        </label>
        <label className="studio-field"><span>SHA-256 hash</span>
          <input required pattern="[a-fA-F0-9]{64}" placeholder="Paste 64 hexadecimal characters" disabled={pending || reading}
            value={digest} onChange={event => setDigest(event.target.value.trim())} />
        </label>
        <label className="studio-field"><span>Or calculate the hash from a local file</span>
          <input type="file" disabled={pending || reading} onChange={event => {
            const file = event.target.files?.[0];
            if (file) void hashFile(file);
          }} />
        </label>
        {problem && <p className="memory-error" role="alert">{problem}</p>}
        <div className="memory-actions">
          <button type="button" className="studio-button" disabled={pending} onClick={() => dialog.current?.close()}>Cancel</button>
          <button type="submit" className="studio-button" data-variant="primary" disabled={pending || reading}>
            {reading ? "Calculating hash…" : pending ? "Attaching…" : "Attach source"}
          </button>
        </div>
      </form>
    </dialog>
  );
}
