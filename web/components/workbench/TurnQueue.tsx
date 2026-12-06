import { useEffect, useRef, useState } from "react";
import { api, errorMessage, type QueuedTurn } from "../../lib/gateway";

export function TurnQueue({ session, items, canSteer, onChange }: { session: string; items: QueuedTurn[]; canSteer: boolean; onChange: () => void }) {
  const [edit, setEdit] = useState("");
  const [text, setText] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const controller = useRef<AbortController | null>(null);
  useEffect(() => () => controller.current?.abort(), []);
  async function change(id: string, method: "PATCH" | "DELETE" | "POST", updates?: object) {
    if (controller.current) return;
    const c = new AbortController(); controller.current = c; setBusy(true); setError("");
    const path = "/sessions/" + encodeURIComponent(session) + "/queue/" + encodeURIComponent(id);
    try {
      await api(path + (method === "POST" ? "/promote-to-steer" : ""), {
        method, headers: updates ? { "Content-Type": "application/json" } : {}, body: updates && JSON.stringify(updates), signal: c.signal,
      });
      if (!c.signal.aborted) { setEdit(""); onChange(); }
    } catch (err) { if (!c.signal.aborted) { setError(errorMessage(err)); onChange(); } }
    finally { controller.current = null; if (!c.signal.aborted) setBusy(false); }
  }
  if (!items.length) return null;
  return <section className="turn-queue" aria-label="Queued prompts"><h3>Queued prompts <span>{items.length}</span></h3>
    <ol>{items.map((item, i) => <li key={item.id}><div className="queued-content">
      {edit === item.id ? <label>Edit queued prompt<textarea value={text} onChange={e => setText(e.target.value)}/></label> : <p>{item.text}</p>}
      {item.attachment_count > 0 && <small>{item.attachment_count} attached</small>}</div>
      <div className="queue-actions">{edit === item.id ? <>
        <button disabled={busy || !text.trim() && !item.attachment_count} onClick={() => void change(item.id, "PATCH", { text: text.trim() })}>Save</button>
        <button onClick={() => setEdit("")}>Cancel edit</button>
      </> : <>
        <button aria-label={"Move prompt " + (i + 1) + " up"} disabled={busy || i === 0} onClick={() => void change(item.id, "PATCH", { position: i })}>↑</button>
        <button aria-label={"Move prompt " + (i + 1) + " down"} disabled={busy || i === items.length - 1} onClick={() => void change(item.id, "PATCH", { position: i + 2 })}>↓</button>
        <button disabled={busy} onClick={() => { setEdit(item.id); setText(item.text); }}>Edit</button>
        <button disabled={busy || !canSteer} onClick={() => void change(item.id, "POST")}>Steer now</button>
        <button disabled={busy} onClick={() => void change(item.id, "DELETE")}>Delete</button>
      </>}</div></li>)}</ol>
    {error && <p role="alert" className="error">{error}</p>}</section>;
}
