import { useState } from "react";
import { device, errorMessage, signIn } from "../../lib/gateway";
import { Brand, Icon, Orb } from "./Symbol";

export function Login({ onLogin }: { onLogin: () => Promise<void> }) {
  const [handle, setHandle] = useState("");
  const [bootstrap, setBootstrap] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  async function enter(local: boolean) {
    setError(""); setBusy(true);
    try {
      const credentials = local ? { device_fingerprint: device() } : { handle: handle.trim() };
      await signIn({ ...credentials, ...(bootstrap && { bootstrap_token: bootstrap }) });
      await onLogin();
    } catch (err) { setError(errorMessage(err)); }
    finally { setBusy(false); }
  }
  return <main className="login"><header><Brand/></header><div className="login-center">
    <div className="login-art"><div className="orbit-field"/><Orb/><span>LampOS · Personal Agent OS</span><h1>Meet Dot.</h1></div>
    <form className="login-form" onSubmit={e => { e.preventDefault(); void enter(false); }}>
      <h2>Open your workspace</h2>
      <p>Sign in to pick up your conversations, sandboxes, voice calls and self-evolving workflows.</p>
      <label htmlFor="handle">Workspace handle</label><input id="handle" type="text" autoComplete="username" maxLength={128} value={handle} onChange={e => setHandle(e.target.value)} placeholder="Your handle" required/>
      <details><summary>Bootstrap token</summary><label className="sr-only" htmlFor="bootstrap">Bootstrap token</label><input id="bootstrap" type="password" autoComplete="off" value={bootstrap} onChange={e => setBootstrap(e.target.value)} placeholder="If required by your gateway"/></details>
      {error && <p role="alert" className="error">{error}</p>}
      <button disabled={busy || !handle.trim()} className="primary">Enter workspace <Icon name="arrow"/></button>
      <button disabled={busy} type="button" className="secondary" onClick={() => void enter(true)}><Icon name="desktop"/>Continue with this device</button>
    </form></div></main>;
}
