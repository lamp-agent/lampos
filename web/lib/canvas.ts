export const canvasID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
export type CanvasKind = "markdown" | "code" | "html" | "mermaid" | "svg";
export interface CanvasDoc {
  canvas_id: string;
  session_id: string;
  title: string;
  kind: CanvasKind;
  language?: string;
  current_revision: number;
  content: string;
  updated_by: string;
}
export interface CanvasLink {
  id: string;
  revision: number;
  title: string;
}
export function canvasPath(session: string, id: string, history = false) {
  return (
    "/canvases/" +
    encodeURIComponent(id) +
    (history ? "/revisions" : "") +
    "?session_id=" +
    encodeURIComponent(session)
  );
}
export function checkedDocument(doc: CanvasDoc, session: string, id: string, revision?: number) {
  if (
    doc.canvas_id !== id ||
    doc.session_id !== session ||
    !Number.isSafeInteger(doc.current_revision) ||
    doc.current_revision < 1 ||
    (revision != null && revision !== doc.current_revision) ||
    typeof doc.content !== "string" ||
    !withinCanvasLimit(doc.content) ||
    typeof doc.title !== "string" ||
    !["USER", "AGENT"].includes(doc.updated_by) ||
    !["markdown", "code", "html", "mermaid", "svg"].includes(doc.kind)
  )
    throw new Error("Unexpected canvas document.");
  return doc;
}
export function selectedLines(text: string, start: number, end: number) {
  if (end <= start) return null;
  const startLine = text.slice(0, start).split("\n").length;
  const endLine = text.slice(0, end - 1).split("\n").length;
  const selected = text
    .split("\n")
    .slice(startLine - 1, endLine)
    .join("\n");
  return { start_line: startLine, end_line: endLine, selected_text: selected };
}
export function withinCanvasLimit(content: string) {
  return content.split("\n").length <= 2048 && new TextEncoder().encode(content).length <= 128 * 1024;
}

// Revisions are limited to 2048 lines. The longest-common-subsequence table
// keeps separated edits separate, including edits around duplicate lines.
export function lineDiff(oldText: string, newText: string) {
  const a = oldText.split("\n"),
    b = newText.split("\n"),
    width = b.length + 1;
  const table = new Uint16Array((a.length + 1) * width);
  for (let i = a.length - 1; i >= 0; i--)
    for (let j = b.length - 1; j >= 0; j--) {
      const at = i * width + j;
      table[at] = a[i] === b[j] ? 1 + table[at + width + 1] : Math.max(table[at + 1], table[at + width]);
    }
  const parts: { type: "unchanged" | "added" | "removed"; text: string }[] = [];
  let i = 0,
    j = 0;
  while (i < a.length || j < b.length) {
    if (i < a.length && j < b.length && a[i] === b[j]) {
      parts.push({ type: "unchanged", text: a[i++] });
      j++;
    } else if (i < a.length && (j === b.length || table[(i + 1) * width + j] >= table[i * width + j + 1]))
      parts.push({ type: "removed", text: a[i++] });
    else parts.push({ type: "added", text: b[j++] });
  }
  return parts;
}
