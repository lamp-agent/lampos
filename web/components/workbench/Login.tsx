"use client";

import { useState } from "react";
import { device, errorMessage, signIn } from "../../lib/gateway";
import { Brand, Icon, Orb } from "./Symbol";
import { ThemeToggle } from "./ThemeToggle";

const quickHandles = ["personal", "architect", "demo"];

export function Login({ onLogin }: { onLogin: () => Promise<void> }) {
  const [handle, setHandle] = useState("");
  const [bootstrap, setBootstrap] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");

  async function enter(local: boolean, overrideHandle?: string) {
    setError("");
    setBusy(true);
    try {
      const target = (overrideHandle ?? handle).trim();
      const credentials = local ? { device_fingerprint: device() } : { handle: target };
      await signIn({ ...credentials, ...(bootstrap && { bootstrap_token: bootstrap }) });
      await onLogin();
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setBusy(false);
    }
  }

  return (
    <main className="login">
      <header>
        <Brand />
        <ThemeToggle />
      </header>
      <div className="login-center">
        <div className="login-art">
          <div className="orbit-field" />
          <Orb />
          <span className="login-eyebrow">
            <Icon name="sparkles" size={12} />
            LampOS v1.0 · Personal Agent OS
          </span>
          <h1>Meet Lumi.</h1>
          <p className="login-lead">
            Your persistent personal AI companion with full-duplex voice &amp; video calls, isolated cloud computers,
            and self-evolving specialist swarms.
          </p>
          <div className="login-pills" aria-hidden="true">
            <span><Icon name="phone" size={12} /> LiveKit WebRTC</span>
            <span><Icon name="desktop" size={12} /> Firecracker Sandbox</span>
            <span><Icon name="flask" size={12} /> Bounded RSI 2.0</span>
            <span><Icon name="shield" size={12} /> Zero-Trust IFC</span>
          </div>
        </div>
        <form
          className="login-form"
          onSubmit={(e) => {
            e.preventDefault();
            void enter(false);
          }}
        >
          <h2>Open your workspace</h2>
          <p>Sign in to pick up your conversations, voice &amp; video calls, cloud desktop, and active agent fleet.</p>
          <label htmlFor="handle">Workspace handle</label>
          <input
            id="handle"
            type="text"
            autoComplete="username"
            maxLength={128}
            value={handle}
            onChange={(e) => setHandle(e.target.value)}
            placeholder="e.g. personal or alice"
            required
          />
          <div className="login-quick-handles">
            <span>Quick fill:</span>
            {quickHandles.map((preset) => (
              <button
                key={preset}
                type="button"
                className="login-chip"
                onClick={() => setHandle(preset)}
              >
                {preset}
              </button>
            ))}
          </div>
          <details>
            <summary>Bootstrap token (optional)</summary>
            <label className="sr-only" htmlFor="bootstrap">
              Bootstrap token
            </label>
            <input
              id="bootstrap"
              type="password"
              autoComplete="off"
              value={bootstrap}
              onChange={(e) => setBootstrap(e.target.value)}
              placeholder="If required by your gateway"
            />
          </details>
          {error && (
            <p role="alert" className="error">
              {error}
            </p>
          )}
          <button disabled={busy || !handle.trim()} className="primary">
            {busy ? "Opening workspace…" : "Enter workspace"}
            <Icon name="arrow" size={16} />
          </button>
          <div className="login-divider">or</div>
          <button disabled={busy} type="button" className="secondary" onClick={() => void enter(true)}>
            <Icon name="desktop" size={16} />
            Continue with this device
          </button>
        </form>
      </div>
    </main>
  );
}
