"use client";

import { useEffect, useState } from "react";
import { device, errorMessage, oidcProviders, signIn, type OIDCProvider } from "../../lib/gateway";
import { Brand, Icon, Orb } from "./Symbol";
import { ThemeToggle } from "./ThemeToggle";

const quickHandles = ["personal", "architect", "demo"];

export function Login({ onLogin }: { onLogin: () => Promise<void> }) {
  const [handle, setHandle] = useState("");
  const [bootstrap, setBootstrap] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [providers, setProviders] = useState<OIDCProvider[]>([]);

  useEffect(() => {
    const abort = new AbortController();
    void oidcProviders(abort.signal).then((items) => {
      if (!abort.signal.aborted) setProviders(items);
    }).catch(() => {});
    return () => abort.abort();
  }, []);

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
            Your personal agent
          </span>
          <h1>Meet Lumi.</h1>
          <p className="login-lead">
            Talk through ideas, pick up where you left off, and hand work to specialist agents.
          </p>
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
          {providers.length > 0 && (
            <section className="login-sso" aria-label="Single sign-on">
              <div className="login-divider">Single sign-on</div>
              {providers.map((provider) => (
                <a key={provider.id} className="secondary" href={provider.login_url}>
                  <Icon name="key" size={16} />
                  Continue with {provider.label}
                </a>
              ))}
            </section>
          )}
        </form>
      </div>
    </main>
  );
}
