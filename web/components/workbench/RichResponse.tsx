import { Children, isValidElement, useCallback, useEffect, useRef, useState, type ReactNode } from "react";
import Markdown from "react-markdown";
import { api, errorMessage } from "../../lib/gateway";
import type { AssistantTurn, Block } from "../../lib/view";
import { Icon } from "./Symbol";
import { MissionControl } from "./MissionControl";
import { canvasID,type CanvasLink } from "../../lib/canvas";
import { ImageLightbox,WaveformPlayer } from "./MediaPlayer";

function CodeBlock({ children }: { children?: ReactNode }) {
  const code = Children.toArray(children)[0];
  const props = isValidElement<{ className?: string; children?: ReactNode }>(code) ? code.props : {};
  const language = props.className?.match(/(?:^|\s)language-([^\s]+)/)?.[1] || "text";
  const source = String(props.children ?? "").replace(/\n$/, "");
  const [copied, setCopied] = useState("");
  const [preview, setPreview] = useState(false);
  const output = language === "html" || language === "json";
  let formatted = source;
  if (preview && language === "json") {
    try { formatted = JSON.stringify(JSON.parse(source), null, 2); } catch { formatted = "Incomplete JSON"; }
  }
  return <div className="code-block"><div className="code-tools"><span>{language}</span><span className="spacer"/>
    {output && <button type="button" aria-pressed={preview} onClick={() => setPreview(!preview)}>{preview ? "Source" : "Preview"}</button>}
    <button type="button" onClick={async () => { try { await navigator.clipboard.writeText(source); setCopied("Copied"); } catch { setCopied("Copy failed"); } }}>{copied || "Copy"}</button></div>
    {preview && language === "html" ? <iframe title="Code preview" sandbox="" referrerPolicy="no-referrer"
      srcDoc={previewHTML(source)}/>
      : <pre><code>{formatted}</code></pre>}</div>;
}

export function previewHTML(source: string, styles = false) {
  const template = document.createElement("template");
  template.innerHTML = source;
  const allowed = new Set("div p span section article h1 h2 h3 h4 h5 h6 strong em b i u s br hr ul ol li table thead tbody tr th td pre code blockquote details summary".split(" "));
  if(styles) for(const name of ["main","header","footer","nav","aside","style","figure","figcaption","label","small"])allowed.add(name);
  for (const element of template.content.querySelectorAll("*")) {
    if (!allowed.has(element.localName) || element.namespaceURI !== "http://www.w3.org/1999/xhtml") { element.remove(); continue; }
    for (const attribute of Array.from(element.attributes)) if(!styles || !["style","id","class"].includes(attribute.name))element.removeAttribute(attribute.name);
  }
  const policy="default-src 'none'; base-uri 'none'; form-action 'none'"+(styles?"; style-src 'unsafe-inline'":"");
  return '<meta http-equiv="Content-Security-Policy" content="'+policy+'">'+template.innerHTML;
}

export function Narrative({ text }: { text: string }) {
  return <div className="narrative"><Markdown skipHtml components={{
    pre: CodeBlock,
    img: ({ alt }) => <span>{alt || "Image"}</span>,
    a: ({ href, children }) => /^(https?:\/\/|mailto:)/i.test(href || "") ? <a href={href} target="_blank" rel="noopener noreferrer">{children}</a> : <span>{children}</span>,
  }}>{text}</Markdown></div>;
}

type Slot = Extract<Block, { type: "slot" }>;
function value(p: Record<string, unknown>, key: string) { return typeof p[key] === "string" ? p[key] as string : ""; }

function FilePreview({ url, pdf, title, expired }: { url: string; pdf: boolean; title: string; expired: () => void }) {
  const [content, setContent] = useState<string | null>(null);
  const [error, setError] = useState("");
  useEffect(() => {
    const c = new AbortController();
    let blob = "";
    setContent(null); setError("");
    void (async () => {
      const response = await fetch(url, { credentials: "omit", referrerPolicy: "no-referrer", signal: c.signal });
      if (response.status === 401 || response.status === 403) { expired(); return; }
      if (!response.ok || !response.body) throw new Error("Preview unavailable.");
      const limit = pdf ? 32 * 1024 * 1024 : 32 * 1024;
      const tooLarge = () => new Error("This PDF exceeds the 32 MiB preview limit. Download it to read the full document.");
      if (pdf && Number(response.headers.get("Content-Length")) > limit) { await response.body.cancel(); throw tooLarge(); }
      const reader = response.body.getReader();
      const chunks: Uint8Array<ArrayBuffer>[] = [];
      let length = 0;
      try {
        for (;;) {
          const { value, done } = await reader.read();
          if (done) break;
          if (pdf && length + value.length > limit) throw tooLarge();
          const part = value.slice(0, limit - length);
          chunks.push(part); length += part.length;
          if (!pdf && length === limit) break;
        }
      } finally { await reader.cancel().catch(() => {}); }
      const file = new Blob(chunks, { type: pdf ? "application/pdf" : "text/plain" });
      if (pdf && await file.slice(0, 5).text() !== "%PDF-") throw new Error("Invalid PDF document.");
      if (pdf) blob = URL.createObjectURL(file);
      const display = pdf ? blob : await file.text();
      if (!c.signal.aborted) setContent(display);
      else if (blob) URL.revokeObjectURL(blob);
    })().catch(e => { if (!c.signal.aborted) setError(errorMessage(e)); });
    return () => { c.abort(); if (blob) URL.revokeObjectURL(blob); };
  }, [url, pdf, expired]);
  if (error) return <p className="error" role="alert">{error}</p>;
  if (content === null) return <p role="status">Loading preview…</p>;
  return pdf ? <iframe title={"PDF preview · " + title} src={content} referrerPolicy="no-referrer"/>
    : <pre className="file-excerpt" aria-label="File preview">{content}</pre>;
}

function Artifact({ block, session }: { block: Slot; session: string }) {
  const props = block.props || {};
  const title = value(props, "title") || value(props, "caption") || block.component;
  const access = value(props, "access_path");
  const artifact = value(props, "artifact_id");
  const path = "/sessions/" + encodeURIComponent(session) + "/artifacts/" + encodeURIComponent(artifact) + "/access";
  const [url, setURL] = useState("");
  const [attempt, setAttempt] = useState(0);
  const [error, setError] = useState("");
  const [expanded, setExpanded] = useState(false);
  const [failed,setFailed]=useState(false);
  const controller = useRef<AbortController | undefined>(undefined);
  const retried = useRef(false);
  const expires = useRef(0);
  const resolve = useCallback(async () => {
    const c = new AbortController();
    controller.current?.abort(); controller.current = c;
    try {
      if (!artifact || access !== "/bff/v1" + path) throw new Error("Invalid attachment reference.");
      const result = await api<{ url: string; expires_at: string }>(path, { signal: c.signal });
      const address = new URL(result.url, location.origin);
      const loopback = ["localhost", "127.0.0.1", "[::1]"].includes(address.hostname);
      if (address.username || address.password || !(address.protocol === "https:" || address.protocol === "http:" && loopback)) throw new Error("Invalid attachment address.");
      if (c.signal.aborted) return;
      expires.current = Date.parse(result.expires_at);
      if (!(expires.current > Date.now())) throw new Error("The attachment link has expired.");
      setURL(address.href); setError("");
      return address.href;
    } catch (err) { if (!c.signal.aborted) { setError(errorMessage(err)); setURL(""); } }
  }, [path, artifact, access]);
  useEffect(() => {
    retried.current = false; setURL(""); setError(""); setFailed(false); void resolve();
    return () => controller.current?.abort();
  }, [resolve]);
  const failure = useCallback(() => {
    if (retried.current) { setFailed(true); setError("The preview could not be loaded."); return; }
    retried.current = true; void resolve().then(fresh => { if (fresh) setAttempt(n => n + 1); });
  }, [resolve]);
  const mime = value(props, "mime_type").toLowerCase();
  const pdf = block.component === "pdf" && mime === "application/pdf";
  const preview = pdf || block.component === "file" && ["text/csv", "text/plain", "application/csv"].includes(mime.split(";")[0]);
  const size = typeof props.size_bytes === "number" ? new Intl.NumberFormat(undefined, { style: "unit", unit: "kilobyte", maximumFractionDigits: 1 }).format(props.size_bytes / 1000) : "";
  const width=typeof props.width==="number" && props.width>0?props.width:undefined,height=typeof props.height==="number" && props.height>0?props.height:undefined;
  const dimensions=width && height ? width+" × "+height : "";
  const duration=typeof props.duration_ms==="number" && props.duration_ms>0 ? (props.duration_ms/1000).toLocaleString()+" s" : "";
  return <figure className="artifact-card">
    {url && !failed && block.component === "image" && /^(image\/(png|jpeg|webp|gif|avif))$/.test(mime) && <ImageLightbox key={attempt} url={url} title={value(props,"caption") || title || "Image"} width={width} height={height} failed={failure}/>}
    {url && !failed && block.component === "audio" && mime.startsWith("audio/") && <WaveformPlayer key={attempt} url={url} title={title || "Audio"} size={Number(props.size_bytes)} failed={failure}/>}
    {url && !failed && block.component === "video" && mime.startsWith("video/") && <video key={attempt} src={url} controls playsInline preload="metadata" width={width} height={height} onError={failure}/>}
    <figcaption><strong>{title}</strong>{value(props, "caption") && value(props, "caption") !== title && <span>{value(props, "caption")}</span>}
      <small>{[mime, size,dimensions,duration].filter(Boolean).join(" · ")}</small></figcaption>
    {url && <div className="rich-actions">{preview && <button className="text-btn" aria-expanded={expanded} onClick={() => setExpanded(!expanded)}>{expanded ? "Close preview" : pdf ? "Preview PDF" : "Preview text"}</button>}
    <a target="_blank" rel="noopener noreferrer" referrerPolicy="no-referrer" href={url} onClick={e => {
      if (expires.current > Date.now() + 2000) return;
      e.preventDefault();
      void resolve().then(fresh => {
        if (!fresh) return;
        const link = document.createElement("a");
        link.href = fresh; link.download = title || artifact; link.rel = "noreferrer"; link.click();
      });
    }} download>Download</a></div>}
    {expanded && url && preview && <FilePreview key={attempt} url={url} title={title || artifact} pdf={pdf} expired={failure}/>}
    {error && <p className="error" role="alert">{error} <button className="text-btn" onClick={() => { retried.current = false;setFailed(false);void resolve().then(u=>{if(u)setAttempt(n=>n+1);}); }}>Retry</button></p>}
  </figure>;
}

function Card({ block, session,onCanvas }: { block: Slot; session: string;onCanvas:(link:CanvasLink)=>void }) {
  const props = block.props || {};
  if (!block.component) return <div className="slot-skeleton" role="status" aria-label={"Loading " + block.kind}><i/><span>Loading {block.kind}…</span></div>;
  if(block.component==="canvas"){
    const id=value(props,"canvas_id"), revision=props.revision,title=value(props,"title") || "Canvas";
    if(props.session_id!==session || !canvasID.test(id) || typeof revision!=="number" || !Number.isSafeInteger(revision) || revision<1)
      return <aside className="rich-card muted">Canvas unavailable</aside>;
    return <section className="rich-card canvas-card"><small>{value(props,"kind")} · v{revision}</small><strong>{title}</strong>
      <button className="text-btn" onClick={()=>onCanvas({id,revision,title})}>Open canvas</button></section>;
  }
  if (["image", "video", "audio", "pdf", "file"].includes(block.component)) return <Artifact block={block} session={session}/>;
  if (block.component === "tool_result") return <details className="rich-card"><summary>{value(props,"tool_name") || "Tool result"}</summary><pre>{JSON.stringify(props.result, null, 2)}</pre></details>;
  if (block.component === "business") return <section className="rich-card"><strong>{value(props,"title")}</strong>
    {value(props,"description") && <p>{value(props,"description")}</p>}
    {Array.isArray(props.fields) && <dl>{props.fields.map((f: unknown, i: number) => {
      if (!f || typeof f !== "object" || !("label" in f) || !("value" in f)) return null;
      return <div key={i}><dt>{String(f.label)}</dt><dd>{String(f.value)}</dd></div>;
    })}</dl>}</section>;
  return <aside className="rich-card muted"><strong>{value(props,"title") || "Card unavailable"}</strong>{value(props,"reason") && <p>{value(props,"reason")}</p>}</aside>;
}

export function RichResponse({ turn, session, agent, onCanvas, fallbackText }: {
  turn: AssistantTurn; session: string; agent: string; onCanvas: (link: CanvasLink) => void; fallbackText?: string;
}) {
  if (!turn.steps.some(s => s.blocks.length) && !turn.expiredSteers?.length && !turn.plan && !turn.swarms?.length && !turn.previews?.length && !turn.checkpoints?.length) return null;
  return <article className="message assistant" aria-label={turn.finished ? "Agent response" : "Streaming response"}>
    <div className="message-header"><span className="assistant-badge" aria-hidden="true"><Icon name="dot" size={12}/></span><strong>{agent}</strong></div>
    {turn.checkpoints?.map(c=><small className="receipt" key={c.id}>{c.files} {c.files===1?"file":"files"} changed · +{c.added} / −{c.deleted}</small>)}
    <MissionControl turn={turn} session={session} report={(id, title) =>
      <Artifact session={session} block={{ type: "slot", id, kind: "file", component: "file",
        props: { title, mime_type: "text/plain", artifact_id: id, access_path: "/bff/v1/sessions/" + encodeURIComponent(session) + "/artifacts/" + encodeURIComponent(id) + "/access" } }}/>}/>
    {turn.steps.map(step => <div className="response-step" key={step.step}>{step.blocks.map((b, i) => {
      if (b.type === "slot") return <Card key={b.id} block={b} session={session} onCanvas={onCanvas}/>;
      if (b.type === "tool") return <span key={b.id} className="receipt"><Icon name="terminal" size={13}/>{b.name} · {b.status}</span>;
      if (b.type === "summary") return <details key={i} className="summary-block"><summary>Thinking summary</summary><p>{b.text}</p></details>;
      return <Narrative key={i} text={b.text}/>;
    })}</div>)}
    {fallbackText && !turn.steps.some(step => step.blocks.some(block => block.type === "text" && block.text)) &&
      <p dir="auto">{fallbackText}</p>}
    {turn.expiredSteers?.map(s => <aside key={s.id} className="rich-card"><strong>Steering instruction expired</strong><p>{s.text}</p><small>The run ended before it could use this instruction.</small></aside>)}</article>;
}
