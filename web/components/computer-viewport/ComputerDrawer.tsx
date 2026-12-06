import { useCallback, useEffect, useRef, useState } from "react";
import { api, errorMessage } from "../../lib/gateway";
import { Icon } from "../workbench/Symbol";
import type { Activity } from "../workbench/useConversation";

interface Computer { state: string; id: string }
interface Lease { lease_id: string; url: string; subprotocols: string[] }

export function ComputerDrawer({ sessionId, logs, onClose }: { sessionId: string; logs: Activity[]; onClose: () => void }) {
  const sessionQuery = "?session_id=" + encodeURIComponent(sessionId);
  const [computer, setComputer] = useState<Computer | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [lease, setLease] = useState<Lease | null>(null);
  const [online, setOnline] = useState(false);
  const frame = useRef<HTMLDivElement>(null);
  const alive = useRef(false);
  const release = useCallback((ticket: Lease) => api<void>("/me/computer/leases/" + encodeURIComponent(ticket.lease_id) + sessionQuery, {
    method: "DELETE", signal: AbortSignal.timeout(4000),
  }).catch(() => {}), [sessionQuery]);
  useEffect(() => {
    alive.current = true;
    const abort = new AbortController();
    async function load() {
      try {
        const value = await api<Computer>("/computer" + sessionQuery, { signal: abort.signal });
        if (!abort.signal.aborted) { setComputer(value); }
      } catch (e) { if (!abort.signal.aborted) setError(errorMessage(e)); }
    }
    void load();
    const timer = setInterval(() => void load(), 8000);
    return () => { alive.current = false; abort.abort(); clearInterval(timer); };
  }, [sessionQuery]);
  useEffect(() => {
    if (!lease) return;
    let closed = false, stop: (() => void) | undefined;
    setOnline(false);
    void (async () => {
      const { default: RFB } = await import("@novnc/novnc");
      if (!frame.current || closed) return;
      const url = new URL(lease.url, window.location.origin);
      if (url.origin !== window.location.origin || !url.pathname.startsWith("/bff/v1/me/computer/stream/")) throw new Error("Unexpected desktop address.");
      url.protocol = location.protocol === "https:" ? "wss:" : "ws:";
      const rfb = new RFB(frame.current, url.href, { wsProtocols: lease.subprotocols });
      rfb.scaleViewport = true;
      rfb.resizeSession = false;
      rfb.addEventListener("connect", () => { if (!closed) setOnline(true); });
      rfb.addEventListener("disconnect", () => {
        stop = undefined;
        if (!closed) { setError("Desktop connection ended."); setLease(null); }
      });
      stop = () => rfb.disconnect();
    })().catch(e => { if (!closed) { setError(errorMessage(e)); setLease(null); } });
    return () => {
      closed = true;
      // Closing the socket also consumes its lease. Revoke it first so the
      // explicit release and the transport shutdown cannot race each other.
      void release(lease).finally(() => stop?.());
    };
  }, [lease, release]);

  async function action(name: "wake" | "pause" | "takeover") {
    setBusy(true); setError("");
    try {
      if (name === "takeover") {
        const result = await api<Lease>("/me/computer/takeover" + sessionQuery, { method: "POST" });
        if (alive.current) setLease(result); else await release(result);
      } else {
        setLease(null);
        const result = await api<Computer>("/computer/" + name + sessionQuery, { method: "POST" });
        if (alive.current) setComputer(result);
      }
    } catch (e) { if (alive.current) setError(errorMessage(e)); }
    finally { if (alive.current) setBusy(false); }
  }
  return <aside className="computer side-panel" aria-label="Cloud computer">
    <div className="section-head"><Icon name="desktop"/><h2>Cloud computer</h2><button className="icon-btn" aria-label="Close cloud computer" onClick={onClose}><Icon name="close"/></button></div>
    <div className="computer-screen" aria-label="Desktop takeover display" ref={frame} hidden={!lease}/>
    {!lease && <div className="computer-console"><Icon name="terminal" size={36}/><span>Personal desktop</span></div>}
    <div className="computer-detail"><span className="mini-label">Status</span><strong>{lease ? (online ? "Connected" : "Connecting") : computer?.state || "Unavailable"}</strong></div>
    {error && <p className="error" role="alert">{error}</p>}
    <div className="actions">{computer?.state === "RUNNING" ? <>
      <button className="primary" disabled={busy} onClick={() => lease ? setLease(null) : void action("takeover")}>{lease ? "Release control" : "Take control"}</button>
      <button className="secondary" disabled={busy} onClick={() => void action("pause")}>Pause</button>
    </> : <button className="primary" disabled={busy || !computer} onClick={() => void action("wake")}><Icon name="power"/>Wake computer</button>}</div>
    <h3 className="mini-label">Session activity</h3><ul className="action-log">{logs.map(x => <li key={x.id}><Icon name="terminal" size={14}/>{x.label}</li>)}</ul>
    {!logs.length && <p className="muted">Computer actions from this conversation appear here.</p>}
  </aside>;
}
