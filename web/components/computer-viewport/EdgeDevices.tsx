import { useCallback, useEffect, useRef, useState } from "react";
import { api, errorMessage, jsonBody } from "../../lib/gateway";
import { Icon } from "../workbench/Symbol";

interface PairInfo { device_name: string; os_arch: string; key_fingerprint: string; expires_at: string }
interface Mount { mount_id: string; device_id: string; alias: string; root_path_display: string; exec_policy: string; capabilities?: { read: boolean; write?: boolean; exec?: boolean; preview_ports?: number[] }; status: string; online: boolean }
interface Device { device_id: string; device_name: string; os_arch: string; status: string; online: boolean; last_seen_at?: string; mounts: Mount[] | null }
interface Target { target_edge_device_id?: string; target_mount_id?: string }

function mountAccess(mount: Mount): string | null {
  if (mount.exec_policy === "READ_ONLY") return "Read-only";
  const caps = mount.capabilities;
  if (mount.exec_policy !== "LOCAL_OPT_IN" || !caps?.read) return null;
  const access = ["Read files"];
  if (caps.write) access.push("Write and delete files");
  if (caps.exec) access.push("Approved commands");
  if (caps.preview_ports?.length) access.push("Preview ports " + caps.preview_ports.join(", "));
  return access.length > 1 ? access.join(" · ") : null;
}

function PairDevice({ onPaired }: { onPaired: () => void }) {
  const [code, setCode] = useState("");
  const [device, setDevice] = useState<PairInfo | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const request = useRef<AbortController | null>(null);
  useEffect(() => () => request.current?.abort(), []);
  useEffect(() => {
    if (!device) return;
    const timer = setTimeout(() => { setDevice(null); setError("The pairing code expired. Request a new code on your device."); },
      Math.max(0, Date.parse(device.expires_at) - Date.now()));
    return () => clearTimeout(timer);
  }, [device]);
  async function submit() {
    if (request.current) return;
    const c = new AbortController(); request.current = c;
    setBusy(true); setError("");
    try {
      const user_code = code.trim();
      if (device) {
        if (!(Date.parse(device.expires_at) > Date.now())) throw new Error("The pairing code expired.");
        await api("/edge/pair/approve", { ...jsonBody({ user_code, key_fingerprint: device.key_fingerprint }), signal: c.signal });
        if (!c.signal.aborted) { setCode(""); setDevice(null); onPaired(); }
      } else {
        const info = await api<PairInfo>("/edge/pair/lookup", { ...jsonBody({ user_code }), signal: c.signal });
        if (!info.device_name || !info.os_arch || !/^[a-f0-9]{64}$/.test(info.key_fingerprint) || !(Date.parse(info.expires_at) > Date.now())) throw new Error("The device returned an incomplete or expired pairing request.");
        if (!c.signal.aborted) setDevice(info);
      }
    } catch (e) {
      if (!c.signal.aborted) { setDevice(null); setError(errorMessage(e)); }
    } finally { if (!c.signal.aborted) { request.current = null; setBusy(false); } }
  }
  return <form className="edge-pair" onSubmit={e => { e.preventDefault(); void submit(); }}>
    <h3>Pair a device</h3>
    <label>Pairing code <span>From <code>lamp-edge login</code> on your device</span>
      <input autoComplete="off" autoCapitalize="characters" spellCheck={false} maxLength={32} value={code}
        readOnly={!!device} disabled={busy} onChange={e => { setCode(e.target.value); setError(""); }} required/></label>
    {device && <div className="edge-identity">
      <strong>{device.device_name}</strong><span>{device.os_arch}</span>
      <p>Compare this key fingerprint with the one shown by your device.</p><code>{device.key_fingerprint}</code>
    </div>}
    {error && <p className="error" role="alert">{error}</p>}
    <div className="actions"><button className={device ? "primary" : "secondary"} disabled={busy || !code.trim()}>{device ? "Approve pairing" : "Look up device"}</button>
      {device && <button type="button" className="text-btn" disabled={busy} onClick={() => { setDevice(null); setCode(""); }}>Cancel pairing</button>}</div>
  </form>;
}

export function EdgeDevices({ session, title, allowAttach, onClose }: { session: string; title: string; allowAttach: boolean; onClose: () => void }) {
  const dialog = useRef<HTMLDialogElement>(null);
  const data = useRef<AbortController | null>(null);
  const action = useRef<AbortController | null>(null);
  const keepAccess = useRef<HTMLButtonElement>(null);
  const [devices, setDevices] = useState<Device[] | null>(null);
  const [binding, setBinding] = useState<Target | null>(null);
  const [loadError, setLoadError] = useState("");
  const [message, setMessage] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [confirm, setConfirm] = useState<{device: Device; mount?: Mount} | null>(null);
  const path = "/sessions/" + encodeURIComponent(session) + "/edge-mount";
  const reload = useCallback(async () => {
    data.current?.abort();
    const c = new AbortController(); data.current = c;
    const [list, target] = await Promise.allSettled([
      api<{ items: Device[] | null }>("/edge/devices", { signal: c.signal }),
      api<Target>(path, { signal: c.signal }),
    ]);
    if (c.signal.aborted) return;
    data.current = null;
    setDevices(list.status === "fulfilled" ? list.value.items || [] : null);
    setBinding(target.status === "fulfilled" ? target.value : null);
    setLoadError(list.status === "rejected" ? errorMessage(list.reason) : target.status === "rejected" ? errorMessage(target.reason) : "");
  }, [path]);
  useEffect(() => {
    dialog.current?.showModal(); void reload();
    const timer = setInterval(() => { if (!action.current && !data.current) void reload(); }, 10000);
    return () => { clearInterval(timer); data.current?.abort(); action.current?.abort(); };
  }, [reload]);
  useEffect(() => { if (confirm) keepAccess.current?.focus(); }, [confirm]);
  async function change(endpoint: string, init: RequestInit, success: string) {
    if (action.current) return;
    const c = new AbortController(); action.current = c;
    data.current?.abort(); setBusy(true); setMessage(""); setError("");
    try {
      await api(endpoint, { ...init, signal: c.signal });
      if (!c.signal.aborted) setMessage(success);
    } catch (e) { if (!c.signal.aborted) setError(errorMessage(e)); }
    finally {
      if (!c.signal.aborted) { setConfirm(null); await reload(); action.current = null; setBusy(false); }
    }
  }
  const boundDevice = devices?.find(d => d.device_id === binding?.target_edge_device_id);
  const boundMount = boundDevice?.mounts?.find(m => m.mount_id === binding?.target_mount_id);
  return <dialog className="edge-devices" ref={dialog} aria-labelledby="edge-title" onClose={onClose}>
    <header className="section-head"><Icon name="devices"/><h2 id="edge-title">Local devices</h2>
      <button type="button" className="icon-btn" aria-label="Close local devices" onClick={() => dialog.current?.close()}><Icon name="close"/></button></header>
    <section className="edge-target"><h3>Workspace for {title}</h3>
      {binding === null ? <span>{loadError ? "Session binding unavailable" : "Loading session binding…"}</span> : binding.target_mount_id ?
        <div className="edge-row"><span><strong>{boundMount?.alias || "Attached workspace"}</strong>{boundDevice && " · " + boundDevice.device_name}</span>
          <button className="secondary" disabled={busy} onClick={() => void change(path, { method: "DELETE" }, "Workspace detached.")}>Detach</button></div> :
        <span>No workspace attached</span>}
      {!allowAttach && <p>Attach a workspace in a directly opened session whose Agent allows paired workspace tools.</p>}
    </section>
    <section aria-label="Paired devices"><div className="edge-row"><h3>Paired devices</h3><button className="text-btn" disabled={busy} onClick={() => void reload()}>Refresh devices</button></div>
    {loadError && <p className="error" role="alert">{loadError}</p>}
    {devices === null && !loadError && <p>Loading devices…</p>}
    {devices?.length === 0 && <p>No devices paired yet.</p>}
    {devices?.map(d => <article className="edge-device" key={d.device_id}>
      <div className="edge-row"><div><h4>{d.device_name}</h4><small>{d.os_arch}</small></div>
        <span className="edge-presence" data-online={d.status === "ACTIVE" && d.online}>{d.status === "REVOKED" ? "Revoked" : d.status !== "ACTIVE" ? "Unavailable" : d.online ? "Online" : "Offline"}</span></div>
      {d.last_seen_at && <small>Last seen <time dateTime={d.last_seen_at}>{new Date(d.last_seen_at).toLocaleString()}</time></small>}
      {d.status === "ACTIVE" && !d.mounts?.length && <p>No workspaces shared.</p>}
      <ul>{d.mounts?.map(m => {
        const access = mountAccess(m);
        const available = d.status === "ACTIVE" && d.online && m.device_id === d.device_id && m.status === "ACTIVE" && m.online && access !== null;
        const attached = binding?.target_edge_device_id === d.device_id && binding?.target_mount_id === m.mount_id;
        return <li key={m.mount_id}><div><strong>{m.alias}</strong>{m.root_path_display && m.root_path_display !== m.alias && <code>{m.root_path_display}</code>}
          <small>{m.status === "REVOKED" ? "Revoked" : access ?? "Unsupported access policy"}{m.status === "ACTIVE" && !m.online && " · Offline"}</small></div>
          <div className="edge-mount-actions"><button className="secondary" disabled={busy || !allowAttach || !available || !binding || attached}
            aria-label={attached ? m.alias + " attached" : "Attach " + m.alias} onClick={() => void change(path, {
              ...jsonBody({ target_edge_device_id: d.device_id, target_mount_id: m.mount_id }), method: "PUT" }, "Workspace attached.")}>{attached ? "Attached" : "Attach"}</button>
          {d.status === "ACTIVE" && m.status === "ACTIVE" && <button className="text-btn" disabled={busy}
            aria-label={"Revoke workspace " + m.alias} onClick={() => setConfirm({ device: d, mount: m })}>Revoke</button>}</div></li>;
      })}</ul>
      {d.status === "ACTIVE" && <button className="text-btn" disabled={busy} onClick={() => setConfirm({ device: d })}>Revoke device</button>}
    </article>)}</section>
    {confirm && <div role="group" aria-label="Confirm revocation" className="edge-identity">
      <strong>Revoke {confirm.mount?.alias || confirm.device.device_name}?</strong>
      <p>{confirm.mount ? "Sessions will lose access to this workspace." : "Sessions will lose access to every workspace on this device."}</p>
      <div className="actions"><button ref={keepAccess} className="secondary" disabled={busy} onClick={() => setConfirm(null)}>Keep access</button>
        <button className="primary" disabled={busy} onClick={() => void change("/edge/devices/" + encodeURIComponent(confirm.device.device_id) +
          (confirm.mount ? "/mounts/" + encodeURIComponent(confirm.mount.mount_id) : ""), { method: "DELETE" }, "Access revoked.")}>Confirm revocation</button></div></div>}
    <PairDevice onPaired={() => { setMessage("Device paired."); setError(""); void reload(); }}/>
    {message && <p role="status">{message}</p>}{error && <p className="error" role="alert">{error}</p>}
  </dialog>;
}
