import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { Cable, Check, Copy, KeyRound, Plus, RefreshCw } from "lucide-react";
import { api, GatewayError, jsonBody } from "../../lib/gateway";
import { byteLength, creatorError, dateLabel } from "./quality";

type App = {
  app_id: string; name: string; agent_id: string; revision: number; status: "ACTIVE" | "DISABLED";
  created_at: string; updated_at: string; canary_enabled?: boolean;
};
const root = "/developer/apps";
const hex = (value: Uint8Array) => Array.from(value, b => b.toString(16).padStart(2,"0")).join("");
async function generateKey() {
  if (!crypto.subtle) throw new Error("Open the workbench over HTTPS or localhost to generate a key.");
  const value = hex(crypto.getRandomValues(new Uint8Array(32)));
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(value));
  return { value, hash: hex(new Uint8Array(digest)) };
}

function KeyReceipt({ name, value, dismiss }: { name: string; value: string; dismiss: () => void }) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [visible, setVisible] = useState(false);
  const [message, setMessage] = useState("");
  useLayoutEffect(() => {
    const node = dialog.current!;
    node.showModal();
    return () => node.close();
  }, []);
  async function copy() {
    try {
      await navigator.clipboard.writeText(value);
      setMessage("Copied. Clear the clipboard and its history after storing the key.");
    } catch {
      setVisible(true); setMessage("Clipboard unavailable. Select the key and copy it manually.");
    }
  }
  return <dialog className="creator-key" ref={dialog} aria-labelledby="app-key-title" onCancel={dismiss}>
    <KeyRound size={24}/>
    <h2 id="app-key-title">Save your key for {name}</h2>
    <p>This is the only time the key is available. Store it in a server-side secret manager. Closing this dialog discards your copy.</p>
    {visible && <textarea aria-label="Business app key" readOnly rows={3} spellCheck={false}
      value={value} onFocus={e => e.target.select()}/>}
    <div className="agent-actions">
      <button className="primary" onClick={() => void copy()}><Copy size={15}/> Copy key</button>
      <button className="secondary" aria-pressed={visible} onClick={() => setVisible(!visible)}>{visible ? "Hide key" : "Reveal key"}</button>
      <button className="text-btn" onClick={dismiss}>Dismiss key</button>
    </div>
    <p role="status">{message}</p>
  </dialog>;
}

export function BusinessApps({ agent }: { agent: string }) {
  const [apps, setApps] = useState<App[]>();
  const [name, setName] = useState("");
  const [canary, setCanary] = useState(false);
  const [confirm, setConfirm] = useState<{ action: "disable" | "rotate"; app: App }>();
  const [receipt, setReceipt] = useState<{name:string;value:string}>();
  const [busy,setBusy] = useState(false);
  const [error,setError] = useState("");
  const [message,setMessage] = useState("");
  const [refresh,setRefresh] = useState(0);
  const assigned = apps?.find(item => item.status === "ACTIVE" && item.canary_enabled);
  const inFlight = useRef(false);
  const lifetime = useRef<AbortController | null>(null);
  useEffect(() => {
    const c = new AbortController();
    lifetime.current = c;
    setError(""); setApps(undefined); setConfirm(undefined);
    void api<{apps: App[] | null}>(root,{ signal:c.signal }).then(data => {
      if (c.signal.aborted) return;
      if (data.apps !== null && !Array.isArray(data.apps)) throw new Error("Could not verify the connected apps.");
      setApps((data.apps || []).filter(app => app.agent_id === agent));
    }).catch(e => { if (!c.signal.aborted) setError(creatorError(e)); });
    return () => c.abort();
  },[agent,refresh]);

  async function save(change?: typeof confirm) {
    const signal = lifetime.current?.signal;
    if (!apps || !signal || signal.aborted || inFlight.current || receipt) return;
    if (!change && (!name.trim() || byteLength(name.trim()) > 200 || /[\u0000-\u001f\u007f]/.test(name))) {
      setError("Use a name of 1–200 bytes without control characters."); return;
    }
    inFlight.current = true; setBusy(true); setError(""); setMessage("");
    const app = change?.app;
    const path = app ? root + "/" + encodeURIComponent(app.app_id) : root;
    const revision = app ? { "If-Match": '"' + app.revision + '"' } : undefined;
    try {
      if (change?.action === "disable") {
        await api(path,{method:"DELETE",headers:revision,signal});
        if (signal.aborted) return;
        setMessage(change.app.name + " disabled."); setRefresh(n => n+1);
      } else {
        const key = await generateKey();
        if (signal.aborted) return;
        const body = { api_key_sha256: key.hash, ...(!app && { agent_id:agent, name:name.trim(), canary_enabled:canary && !assigned }) };
        const result = await api<App>(app ? path + "/rotate" : path, {
          ...jsonBody(body), headers:{ "Content-Type":"application/json", ...revision }, signal,
        });
        if (signal.aborted) return;
        if (result.agent_id !== agent || result.status !== "ACTIVE" || !result.app_id ||
          (app && (result.app_id !== app.app_id || result.revision <= app.revision))) {
          throw new Error("Could not verify the updated application.");
        }
        setApps([result,...apps.filter(row => row.app_id !== result.app_id)]);
        setReceipt({ name:result.name, value:key.value });
        if (!app) { setName(""); setCanary(false); }
      }
    } catch (e) {
      if (!signal.aborted) {
        setError(e instanceof GatewayError ? creatorError(e) : "Could not confirm the change. Refresh the app list and rotate the key if needed.");
        if (!(e instanceof GatewayError) || [409,412,428].includes(e.status) || e.status >= 500) setApps(undefined);
      }
    } finally {
      inFlight.current = false;
      if (!signal.aborted) { setBusy(false); setConfirm(undefined); }
    }
  }

  return <section className="creator-studio" aria-label="Business apps">
    <div className="studio-line"><h3>Business apps</h3>
      <button className="text-btn" disabled={busy} onClick={() => setRefresh(n=>n+1)}><RefreshCw size={14}/> Refresh apps</button></div>
    <div className="studio-intro">
      <Cable size={24}/><h3>Connect your service</h3>
      <p>Each app calls <strong>{agent}</strong> from your backend. Its key is generated here. Only a fingerprint is sent during setup.</p>
      {apps && <form onSubmit={e => {e.preventDefault();void save();}}>
        <label>App name<input required value={name} disabled={busy} maxLength={200} placeholder="Customer support" onChange={e => setName(e.target.value)}/></label>
        <label className="studio-check"><input type="checkbox" checked={canary && !assigned} onChange={e => setCanary(e.target.checked)} disabled={busy || !!assigned}/>
          Allow this app to participate in canary trials</label>
        <small>{assigned ? assigned.name + " already uses this agent’s canary slot. New apps use the stable version."
          : "Canary trials may route users to an experimental version. Changing this choice requires a new app."}</small>
        <button className="primary" disabled={busy || !name.trim()}><Plus size={15}/> Create app</button>
      </form>}
    </div>
    {error && <p role="alert" className="error">{error}</p>}
    {!apps && !error && <p role="status">Checking applications…</p>}
    {message && <p role="status">{message}</p>}
    {apps && !apps.length && <p>No apps are connected to this agent.</p>}
    {apps?.map(app => <article key={app.app_id} aria-label={app.name} className="studio-app">
      <div className="studio-line"><strong>{app.name}</strong><span className="version-tag">
        {app.status === "DISABLED" ? "Disabled" : app.canary_enabled ? "Canary allowed" : "Stable only"}
      </span></div>
      <code>{app.app_id}</code>
      <small>Revision {app.revision} · Updated {dateLabel(app.updated_at)}</small>
      {app.status === "ACTIVE" && (confirm?.app.app_id === app.app_id ?
        <div className="studio-confirm">
          <p>{confirm.action === "rotate" ? "The current key will stop working immediately. Update your backend with the new key."
            : "Disabling this app is permanent. Requests using its key will stop working."}</p>
          <button className="secondary" disabled={busy} onClick={() => void save(confirm)}>{confirm.action === "rotate" ? "Replace key" : "Disable permanently"}</button>
          <button className="text-btn" disabled={busy} onClick={() => setConfirm(undefined)}>Cancel</button>
        </div> : <div className="agent-actions">
          <button className="secondary" disabled={busy} onClick={() => setConfirm({ action:"rotate",app })}><KeyRound size={14}/> Rotate key</button>
          <button className="text-btn" disabled={busy} onClick={() => setConfirm({ action:"disable",app })}>Disable app</button>
        </div>)}
    </article>)}
    <details className="studio-api"><summary>Server integration example</summary>
      <p>Send requests to the Gateway from your backend over HTTPS. Keep the key out of browser code. Assign a stable user ID for each customer.</p>
      <pre>{"POST /v1/agent-api/agents/" + encodeURIComponent(agent) + "/messages\nX-Lamp-App-Key: <server secret>\nX-Lamp-User-ID: customer-7\nContent-Type: application/json\n\n" +
        JSON.stringify({external_session_key:"customer-7:room-1",external_message_id:"msg-1",upsert_session:true,text:"Hello"},null,2)}</pre>
      <p><Check size={14}/> Reuse the message ID only for retries. Use the same headers to read the returned run and session.</p>
      <pre>{"GET /v1/agent-api/runs/{run_id}\nGET /v1/agent-api/sessions/{session_id}/events"}</pre>
    </details>
    {receipt && <KeyReceipt {...receipt} dismiss={() => setReceipt(undefined)}/>}
  </section>;
}
