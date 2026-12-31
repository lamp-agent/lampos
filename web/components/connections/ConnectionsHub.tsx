"use client";

import { useCallback, useEffect, useRef, useState, type KeyboardEvent } from "react";
import { agentName, defaultAgent, type AgentDefinition } from "../../lib/agents";
import { api, errorMessage, jsonBody } from "../../lib/gateway";
import { googleEvents, googleOwnedEvents, googleRead, type ConnectorCatalog, type OAuthConnection } from "../../lib/connectorSnapshots";
import { changeExtension, inventory, manifestLimit, pluginError, slots, type PluginScope } from "../../lib/plugins";
import { Icon } from "../workbench/Symbol";
import { StudioHeader } from "../workbench/StudioHeader";
import "./connections.css";

const tabs = [
  { id: "oauth", label: "OAuth Connectors", icon: "key" },
  { id: "channels", label: "IM Channels", icon: "radio" },
  { id: "plugins", label: "Plugins & MCP", icon: "cpu" },
] as const;

const oauthProviders = [
  { id: "github", label: "GitHub", icon: "git-branch", detail: "Repositories and pull requests" },
  { id: "google", label: "Google", icon: "search", detail: "Google Workspace services" },
  { id: "slack", label: "Slack", icon: "stack", detail: "Workspaces and conversations" },
  { id: "linear", label: "Linear", icon: "check", detail: "Issues and project tracking" },
  { id: "notion", label: "Notion", icon: "database", detail: "Pages and databases" },
];

const channelProviders = [
  { id: "telegram", label: "Telegram", icon: "send" },
  { id: "slack", label: "Slack", icon: "stack" },
  { id: "discord", label: "Discord", icon: "headphones" },
  { id: "feishu", label: "Feishu", icon: "arrow" },
  { id: "whatsapp", label: "WhatsApp", icon: "phone" },
  { id: "email", label: "Email", icon: "archive" },
];

interface ChannelBinding {
  id: string;
  provider: string;
  agent_id: string;
  bot_name: string;
  webhook_path: string;
}

interface ChannelCatalog {
  channels: ChannelBinding[];
  catalog: { provider: string; configured: boolean }[];
}

interface MCPServer {
  id: string;
  name: string;
  category: string;
  transport: string;
  description: string;
  required_env: string[];
  installed: boolean;
  registered?: boolean;
  can_activate?: boolean;
  agent_ids?: string[];
  oauth_provider?: string;
  oauth_connection_id?: string;
  oauth_scopes?: string[];
  status?: keyof typeof mcpAccess;
}

const mcpAccess = {
  available: ["Available", "Save this server for your workspace. An operator must approve its connection first."],
  registered: ["Saved", "Your preference is saved. The server is inactive."],
  managed: ["Managed", "Your deployment supplies the connection. Agent permissions still apply."],
  extension_only: ["Extension only", "This package has no active outbound connection."],
  needs_agent: ["Needs agent access", "Add this server ID to an approved agent’s MCP policy."],
  needs_oauth: ["Sign-in required", "Authorize the approved scopes for this MCP server. Agent access is managed separately."],
  policy_ready: ["Policy enabled", "The runtime checks the connection and tool permissions on each personal turn."],
} as const;

const loadConnectors = (signal: AbortSignal) => api<ConnectorCatalog>("/connectors", { signal });
const loadChannels = (signal: AbortSignal) => api<ChannelCatalog>("/channels", { signal });
const loadMCPServers = (signal: AbortSignal) => api<{ servers: MCPServer[] }>("/mcp/catalog", { signal });

function useCatalog<T>(load: (signal: AbortSignal) => Promise<T>, message = errorMessage) {
  const [data, setData] = useState<T>();
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const request = useRef<AbortController | null>(null);

  const reload = useCallback(async () => {
    request.current?.abort();
    const controller = new AbortController();
    request.current = controller;
    setLoading(true);
    setError("");
    try {
      const result = await load(controller.signal);
      if (!controller.signal.aborted) setData(result);
    } catch (err) {
      if (!controller.signal.aborted) {
        setData(undefined);
        setError(message(err));
      }
    } finally {
      if (!controller.signal.aborted) setLoading(false);
    }
  }, [load, message]);

  useEffect(() => {
    void reload();
    return () => request.current?.abort();
  }, [reload]);

  return { data, loading, error, reload };
}

function CatalogFeedback({ loading, error, noun }: { loading: boolean; error: string; noun: string }) {
  return <>
    {loading && <p className="connection-feedback" role="status">Loading {noun}…</p>}
    {error && <p className="connection-feedback connection-error" role="alert">{error}</p>}
  </>;
}

function Configured({ ready }: { ready: boolean }) {
  return <span className="studio-badge" data-tone={ready ? "success" : "warning"}>{ready ? "Configured" : "Setup Required"}</span>;
}

function Refresh({ noun, run, disabled }: { noun: string; run: () => Promise<void>; disabled: boolean }) {
  return <button type="button" className="studio-button" aria-label={`Refresh ${noun}`} disabled={disabled}
    onClick={() => void run()}><Icon name="refresh" size={15} /> Refresh</button>;
}

function statusLabel(value: string) {
  const lower = value.toLowerCase().replaceAll("_", " ");
  return lower.charAt(0).toUpperCase() + lower.slice(1);
}

function oauthDestination(value: string) {
  const url = new URL(value);
  const allowedProtocol = url.protocol === "https:" || url.protocol === "http:";
  if (!allowedProtocol || url.username || url.password) {
    throw new Error("This sign-in address couldn’t be opened.");
  }
  return url.href;
}

type OAuthProvider = (typeof oauthProviders)[number];

function AddAccount({ provider, accounts, busy, onConnect, allowPrep }: {
  provider: OAuthProvider;
  accounts: OAuthConnection[];
  busy: string;
  allowPrep: boolean;
  onConnect: (provider: OAuthProvider, label: string, replaceID?: string, scopes?: string[]) => Promise<void>;
}) {
  const [label, setLabel] = useState("");
  const [scope, setScope] = useState("");
  const prep = scope === googleOwnedEvents || scope === googleEvents;
  const value = label.trim();
  const duplicate = accounts.some(account => account.account_label === value);
  const invalid = new TextEncoder().encode(value).length > 160 || /[\p{Cc}\p{Cf}]/u.test(value);
  const hint = invalid ? "Choose a shorter label without control characters."
    : duplicate ? "Use a different label to add another account."
    : value ? "Use this label when asking Lumi to select an account." : "Leave blank to use as the default account.";
  return <form className="connection-add-account" onSubmit={event => {
    event.preventDefault();
    if (busy || duplicate || invalid || (prep && !allowPrep)) return;
    void onConnect(provider, value, undefined, prep ? [googleRead.calendar, scope] : scope ? [scope] : undefined);
  }}>
    <label htmlFor={`account-label-${provider.id}`}>Account label</label>
    <input id={`account-label-${provider.id}`} maxLength={160} value={label} autoComplete="off"
      aria-describedby={`account-help-${provider.id}`} placeholder="Work or personal"
      onChange={event => setLabel(event.currentTarget.value)} />
    <small id={`account-help-${provider.id}`}>{hint}</small>
    {provider.id === "google" && <>
      <label className="studio-field">
        <span>Google permissions</span>
        <select value={scope} onChange={event => setScope(event.target.value)} disabled={Boolean(busy)}>
          <option value="">Workspace defaults</option>
          <option value={googleRead.events}>Calendar events · Read only</option>
          <option value={googleRead.calendar}>Calendar · Read only</option>
          <option value={googleRead.mail}>Gmail · Read only</option>
          {(allowPrep || prep) && <optgroup label="Calendar preparation" disabled={!allowPrep}>
            <option value={googleOwnedEvents}>Calendar · Preparation (owned)</option>
            <option value={googleEvents}>Calendar · Preparation (all editable)</option>
          </optgroup>}
        </select>
      </label>
      <small>{prep && !allowPrep ? "Calendar preparation is unavailable. Refresh to check permissions." : prep ? <>
        Grants calendar read access and event editing on {scope === googleOwnedEvents
          ? "calendars you own." : "all editable calendars. Choose owned calendars if possible."} Connect the same Google account separately with Calendar · Read only.
      </> : scope
        ? "The workspace must allow this permission. Review Google's consent screen before connecting."
        : "To use a scheduled snapshot, connect a separate read-only account."}</small>
    </>}
    <button type="submit" className="studio-button" disabled={Boolean(busy) || duplicate || invalid || (prep && !allowPrep)}
      aria-label={`Connect ${provider.label}`}>
      <Icon name="plug" size={16} /> {busy === provider.id ? "Opening…" : accounts.length ? "Add account" : "Connect"}
    </button>
  </form>;
}

type SignInProvider = Pick<OAuthProvider, "id" | "label">;
type AccountSummary = Pick<OAuthConnection, "id" | "provider" | "account_label" | "status">;

function useOAuthActions(reload: () => Promise<void>, connections?: AccountSummary[]) {
  const work = useRef<AbortController | null>(null);
  const awaitingReturn = useRef<{ provider: SignInProvider; label: string; previousID?: string } | null>(null);
  const [busy, setBusy] = useState("");
  const [issue, setIssue] = useState("");
  const [notice, setNotice] = useState("");
  const [link, setLink] = useState<{ url: string; label: string }>();

  useEffect(() => {
    const pending = awaitingReturn.current;
    if (pending && connections?.some(account => account.provider === pending.provider.id &&
        account.account_label === pending.label && account.status === "ACTIVE" && account.id !== pending.previousID)) {
      awaitingReturn.current = null;
      setLink(undefined);
      setNotice(`${pending.provider.label} account connected.`);
    }
  }, [connections]);

  useEffect(() => {
    function onFocus() {
      if (!work.current && awaitingReturn.current) void reload();
    }
    window.addEventListener("focus", onFocus);
    // The callback carries no identity or grant. Only a fresh authenticated
    // catalog read can mark an account connected.
    const updates = typeof BroadcastChannel !== "undefined" ? new BroadcastChannel("lamp-connector-updates") : null;
    updates?.addEventListener("message", onFocus);
    return () => {
      updates?.close();
      window.removeEventListener("focus", onFocus);
      work.current?.abort();
    };
  }, [reload]);

  async function connect(provider: SignInProvider, accountLabel: string, replaceID?: string, scopes?: string[]) {
    if (work.current) return;
    awaitingReturn.current = null;
    const controller = new AbortController();
    work.current = controller;
    setBusy(provider.id);
    setIssue("");
    setNotice("");
    setLink(undefined);
    const popup = window.open("about:blank", "_blank");
    if (popup) popup.opener = null;
    try {
      const result = await api<{ authorize_url: string }>(`/connectors/${encodeURIComponent(provider.id)}/authorize`, {
        ...jsonBody({ account_label: accountLabel, replace_connection_id: replaceID, scopes }),
        signal: controller.signal, redirect: "error",
      });
      if (controller.signal.aborted) {
        popup?.close();
        return;
      }
      const url = oauthDestination(result.authorize_url);
      if (provider.id.startsWith("mcp.") && !url.startsWith("https://")) throw new Error("MCP sign-in requires HTTPS.");
      awaitingReturn.current = { provider, label: accountLabel, previousID: replaceID };
      if (popup && !popup.closed) {
        popup.location.replace(url);
        setNotice(`Finish connecting ${provider.label} in the sign-in tab.`);
      } else {
        setLink({ url, label: provider.label });
      }
    } catch (err) {
      popup?.close();
      if (!controller.signal.aborted) setIssue(errorMessage(err));
    } finally {
      if (!controller.signal.aborted) {
        work.current = null;
        setBusy("");
      }
    }
  }

  async function revoke(connection: Pick<OAuthConnection, "id">) {
    if (work.current) return;
    const controller = new AbortController();
    work.current = controller;
    setBusy(connection.id);
    setIssue("");
    setNotice("");
    try {
      await api(`/connectors/${encodeURIComponent(connection.id)}`, {
        method: "DELETE", signal: controller.signal, redirect: "error",
      });
      if (!controller.signal.aborted) {
        setNotice("Connection revoked.");
        await reload();
      }
    } catch (err) {
      if (!controller.signal.aborted) setIssue(errorMessage(err));
    } finally {
      if (!controller.signal.aborted) {
        work.current = null;
        setBusy("");
      }
    }
  }

  const feedback = <>
    {issue && <p className="connection-feedback connection-error" role="alert">{issue}</p>}
    {notice && <p className="connection-feedback" role="status">{notice}</p>}
    {link && <a className="studio-button" href={link.url} target="_blank" rel="noopener noreferrer">
      Continue to {link.label} <Icon name="arrow" size={15} />
    </a>}
  </>;
  return { busy, connect, revoke, feedback };
}

function OAuthConnectors({ personal }: { personal: boolean }) {
  const { data, loading, error, reload } = useCatalog(loadConnectors);
  const [allowPrep, setAllowPrep] = useState(false);
  useEffect(() => {
    if (!personal || !data?.configured_providers.includes("google")) return;
    const controller = new AbortController();
    api<{ available: string[] }>("/system/Capabilities", { signal: controller.signal }).then(({ available }) => {
      if (!controller.signal.aborted) setAllowPrep(available.includes("pulse_calendar_prep"));
    }).catch(() => {
      if (!controller.signal.aborted) setAllowPrep(false);
    });
    return () => controller.abort();
  }, [personal, data]);
  const { busy, connect, revoke, feedback } = useOAuthActions(reload, data?.connections);
  const delegated = data?.connections.filter(row => row.provider.startsWith("mcp.") && row.status === "ACTIVE") ?? [];
  return <>
    <div className="connection-toolbar">
      <div><h2>Connected accounts</h2><p>Choose which services your agents can use.</p></div>
      <Refresh noun="connectors" run={reload} disabled={loading || Boolean(busy)} />
    </div>
    <CatalogFeedback loading={loading && !data} error={error} noun="connectors" />
    {feedback}
    {delegated.length > 0 && <ul className="connection-account-list" aria-label="Delegated MCP accounts">
      {delegated.map(row => <li key={row.id}>
        <strong>{row.provider}</strong>
        <button type="button" className="connection-text-action" disabled={Boolean(busy)}
          aria-label={`Revoke ${row.provider}`} onClick={() => void revoke(row)}>Revoke</button>
      </li>)}
    </ul>}
    {data && <div className="connection-grid">
      {oauthProviders.map(provider => {
        const configured = data.configured_providers.includes(provider.id);
        const accounts = data.connections.filter(item => item.provider === provider.id && item.status.toLowerCase() !== "revoked");
        return <article className="studio-panel connection-card connection-provider" key={provider.id}
          data-connected={accounts.length > 0}>
          <header className="connection-card-head">
            <span className="connection-icon"><Icon name={provider.icon} size={21} /></span>
            <Configured ready={configured} />
          </header>
          <div className="connection-card-title"><h3>{provider.label}</h3><p>{provider.detail}</p></div>
          {accounts.length > 0 && <ul className="connection-account-list" aria-label={`${provider.label} accounts`}>
            {accounts.map(account => <li key={account.id}>
              <div className="connection-record">
                <div className="connection-record-title">
                  <strong><bdi>{account.account_label || "Default account"}</bdi></strong>
                  <span className="studio-badge" data-tone={account.status.toLowerCase() === "active" ? "success" : undefined}>
                    {statusLabel(account.status)}
                  </span>
                </div>
                {account.scopes.length > 0 && <ul className="connection-scopes" aria-label="Granted scopes">
                  {account.scopes.map(scope => <li key={scope}><code>{scope}</code></li>)}
                </ul>}
              </div>
              <div className="connection-actions">
                {configured && <button type="button" className="connection-text-action connection-reconnect"
                  aria-label={`Reconnect ${provider.label} ${account.account_label || "default account"}`} disabled={Boolean(busy)}
                  onClick={() => void connect(provider, account.account_label, account.id, provider.id === "google" ? account.scopes : undefined)}>Reconnect</button>}
                <button type="button" className="connection-text-action" aria-label={`Revoke ${account.account_label || provider.label}`}
                  disabled={Boolean(busy)} onClick={() => void revoke(account)}>{busy === account.id ? "Revoking…" : "Revoke"}</button>
              </div>
            </li>)}
          </ul>}
          <footer className="connection-card-foot">
            {configured
              ? <AddAccount key={accounts.length} provider={provider} accounts={accounts} busy={busy} onConnect={connect}
                allowPrep={personal && allowPrep && provider.id === "google"} />
              : <p>Ask your administrator to set up {provider.label}.</p>}
          </footer>
        </article>;
      })}
    </div>}
  </>;
}

function MessagingChannels() {
  const { data, loading, error, reload } = useCatalog(loadChannels);
  const [copied, setCopied] = useState("");
  const [copyError, setCopyError] = useState("");

  async function copy(binding: ChannelBinding) {
    setCopyError("");
    try {
      await navigator.clipboard.writeText(binding.webhook_path);
      setCopied(binding.id);
    } catch {
      setCopyError("Couldn’t copy the webhook path.");
    }
  }

  return <>
    <div className="connection-toolbar">
      <div><h2>Messaging channels</h2><p>Find agent bindings and their incoming webhook paths.</p></div>
      <Refresh noun="channels" run={reload} disabled={loading} />
    </div>
    <CatalogFeedback loading={loading && !data} error={error} noun="channels" />
    {copyError && <p className="connection-feedback connection-error" role="alert">{copyError}</p>}
    {data && <div className="connection-grid">
      {channelProviders.map(provider => {
        const configured = data.catalog.find(entry => entry.provider === provider.id)?.configured ?? false;
        const bindings = data.channels.filter(binding => binding.provider === provider.id);
        return <article className="studio-panel connection-card" key={provider.id}>
          <header className="connection-card-head">
            <span className="connection-icon"><Icon name={provider.icon} size={21} /></span>
            <Configured ready={configured} />
          </header>
          <div className="connection-card-title"><h3>{provider.label}</h3>
            <p>{bindings.length ? `${bindings.length} active ${bindings.length === 1 ? "binding" : "bindings"}` : "No active bindings"}</p>
          </div>
          {bindings.length > 0 && <ul className="connection-binding-list" aria-label={`${provider.label} bindings`}>
            {bindings.map(binding => <li key={binding.id}>
              <strong>{binding.bot_name || binding.id}</strong>
              <dl className="connection-details">
                <div><dt>Binding</dt><dd><code>{binding.id}</code></dd></div>
                <div><dt>Agent</dt><dd>{agentName(binding.agent_id)}</dd></div>
              </dl>
              <code className="connection-path">{binding.webhook_path}</code>
              <button type="button" className="studio-button" onClick={() => void copy(binding)}>
                <Icon name={copied === binding.id ? "check" : "copy"} size={15} />
                {copied === binding.id ? "Copied" : "Copy webhook path"}
              </button>
            </li>)}
          </ul>}
        </article>;
      })}
    </div>}
  </>;
}

const pluginCatalogError = (err: unknown) => pluginError(err, false);

function MCPHub({ owned }: { owned: AgentDefinition[] }) {
  const { data, loading, error, reload } = useCatalog(loadMCPServers);
  const [category, setCategory] = useState("");
  const [installing, setInstalling] = useState("");
  const [issue, setIssue] = useState("");
  const work = useRef<AbortController | null>(null);
  useEffect(() => () => work.current?.abort(), []);
  const servers = data?.servers ?? [];
  const oauth = useOAuthActions(reload, servers.flatMap(server => server.oauth_provider && server.oauth_connection_id &&
    server.status !== "needs_oauth" ? [{ id: server.oauth_connection_id, provider: server.oauth_provider,
      account_label: "", status: "ACTIVE" }] : []));
  const disabled = loading || Boolean(installing || oauth.busy);
  const categories = [...new Set(servers.map(server => server.category))].sort();

  async function update(server: MCPServer, action: "save" | "activate" | "remove", ids?: string[]) {
    if (work.current) return;
    const controller = new AbortController();
    work.current = controller;
    setInstalling(server.id);
    setIssue("");
    try {
      await api(`/mcp/catalog/${encodeURIComponent(server.id)}/install`, {
        ...(action === "remove" ? { method: "DELETE" } : jsonBody(action === "activate" ? { activate: true, agent_ids: ids } : {})),
        signal: controller.signal,
      });
      if (!controller.signal.aborted) await reload();
    } catch (err) {
      if (!controller.signal.aborted) setIssue(errorMessage(err));
    } finally {
      if (!controller.signal.aborted) {
        work.current = null;
        setInstalling("");
      }
    }
  }

  return <>
    <div className="connection-toolbar">
      <h2>Outbound MCP Hub</h2>
      <div className="connection-actions">
        <div className="studio-field">
          <label htmlFor="mcp-server-category">Category</label>
          <select id="mcp-server-category" value={category} onChange={event => setCategory(event.target.value)}>
            <option value="">All categories</option>
            {categories.map(value => <option key={value} value={value}>{statusLabel(value)}</option>)}
          </select>
        </div>
        <Refresh noun="MCP servers" run={reload} disabled={disabled} />
      </div>
    </div>
    <CatalogFeedback loading={loading && !data} error={error} noun="MCP servers" />
    {oauth.feedback}
    {issue && <p className="connection-feedback connection-error" role="alert">{issue}</p>}
    {data && <div className="connection-grid" aria-label="MCP servers">
      {servers.filter(server => !category || server.category === category).map(server =>
        <article key={server.id} className="studio-panel connection-card">
          <header className="connection-card-head">
            <span className="connection-icon"><Icon name="plug" size={21} /></span>
            {server.status ? <span className="studio-badge" data-tone={server.status === "policy_ready" ? "success" : undefined}>
              {mcpAccess[server.status]?.[0] ?? "Unknown"}
            </span> : server.installed && <span className="studio-badge">Installed</span>}
          </header>
          <div className="connection-card-title"><h3>{server.name}</h3><p>{server.description}</p></div>
          <dl className="connection-details">
            <div><dt>Category</dt><dd>{statusLabel(server.category)}</dd></div>
            <div><dt>Transport</dt><dd>{server.transport}</dd></div>
            {!!server.oauth_scopes?.length && <div><dt>OAuth scopes</dt><dd>
              <ul className="connection-scopes">{server.oauth_scopes.map(scope => <li key={scope}><code>{scope}</code></li>)}</ul>
            </dd></div>}
            {!!server.required_env?.length && <div><dt>Required env</dt><dd>
              <ul className="connection-scopes">{server.required_env.map(name => <li key={name}><code>{name}</code></li>)}</ul>
            </dd></div>}
          </dl>
          <footer className="connection-card-foot">
            {server.status && <p>{server.can_activate && server.status === "available"
              ? "Choose who can use this server during your personal turns." : mcpAccess[server.status]?.[1]}</p>}
            {server.oauth_provider === `mcp.${server.id}` && <div className="connection-actions">
              <button type="button" className="studio-button" disabled={disabled} onClick={() =>
                void oauth.connect({ id: `mcp.${server.id}`, label: `${server.name} MCP` }, "", server.oauth_connection_id)}>
                <Icon name="key" size={16} /> {server.oauth_connection_id ? "Reconnect" : "Connect"} {server.name} MCP
              </button>
              {server.oauth_connection_id && <button type="button" className="connection-text-action" disabled={disabled}
                aria-label={`Revoke ${server.name} MCP`} onClick={() => server.oauth_connection_id &&
                  void oauth.revoke({ id: server.oauth_connection_id })}>Revoke</button>}
            </div>}
            {server.can_activate && server.status !== "needs_oauth" && <form className="connection-mcp-access" key={JSON.stringify(server.agent_ids ?? [])}
              onSubmit={event => {
                event.preventDefault();
                const ids = new FormData(event.currentTarget).getAll("agent").map(String);
                if (!ids.length || ids.length > 32) return setIssue("Choose between 1 and 32 agents.");
                void update(server, "activate", ids);
              }}>
              <fieldset disabled={disabled}>
                <legend>Agents allowed to use <code>{server.id}</code></legend>
                {[defaultAgent, ...owned.map(a => a.agent_id)].map(id =>
                  <label key={id}><input type="checkbox" name="agent" value={id}
                    defaultChecked={server.agent_ids?.includes(id) ?? false} /> {agentName(id)}</label>)}
              </fieldset>
              <button type="submit" className="studio-button" disabled={disabled}
                aria-label={`Enable ${server.name} for selected agents`}>
                <Icon name="check" size={16} /> Enable for selected agents
              </button>
            </form>}
            {!server.can_activate && !server.installed &&
            <button type="button" className="studio-button" disabled={disabled}
              aria-label={`${server.status ? "Save" : "Install"} ${server.name}`} onClick={() => void update(server, "save")}>
              <Icon name="plus" size={16} /> {installing === server.id ? "Saving…" : server.status ? "Save" : "Install"}
            </button>}
            {server.registered && <button type="button" className="studio-button" data-variant="danger"
              disabled={disabled} aria-label={`Remove ${server.name} registration`} onClick={() => void update(server, "remove")}>
              <Icon name="trash" size={16} /> Remove registration
            </button>}
          </footer>
        </article>)}
    </div>}
  </>;
}

function PluginInventory({ agent }: { agent: string }) {
  const load = useCallback((signal: AbortSignal) => inventory(agent ? { kind: "agent", id: agent } : { kind: "global" }, signal), [agent]);
  const { data, loading, error, reload } = useCatalog(load, pluginCatalogError);
  const dialog = useRef<HTMLDialogElement>(null);
  const work = useRef<AbortController | null>(null);
  const [manifest, setManifest] = useState("");
  const [issue, setIssue] = useState("");
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState(false);
  const [editing, setEditing] = useState(false);
  const bytes = new TextEncoder().encode(manifest).length;
  const registered = data?.plugins.filter(plugin => !(plugin.health === "installed" && plugin.id.startsWith("extension."))) ?? [];

  useEffect(() => () => work.current?.abort(), []);

  async function change(update: { manifest: string } | { remove: string }) {
    if (!agent || work.current) return;
    const scope: PluginScope = { kind: "agent", id: agent };
    const controller = new AbortController();
    work.current = controller;
    setBusy(true);
    setIssue("");
    setNotice("");
    try {
      await changeExtension(scope, update, controller.signal);
      if (controller.signal.aborted) return;
      const installing = "manifest" in update;
      setNotice(installing ? "Plugin installed." : "Plugin uninstalled.");
      if (installing) dialog.current?.close();
      await reload();
    } catch (err) {
      if (!controller.signal.aborted) setIssue(pluginError(err, true));
    } finally {
      if (!controller.signal.aborted) {
        work.current = null;
        setBusy(false);
      }
    }
  }

  return <>
    <div className="connection-toolbar connection-plugins-toolbar">
      <div><h2>{agent ? `Extensions for ${agentName(agent)}` : "Platform plugins"}</h2>
        <p>{agent ? "Install and manage extensions for this agent." : "Select an agent you own to manage extensions."}</p>
      </div>
      <div className="connection-actions">
        <Refresh noun="plugins" run={reload} disabled={loading || busy} />
        {agent && <button type="button" className="studio-button" data-variant="primary" disabled={busy} onClick={() => {
          setIssue("");
          setNotice("");
          dialog.current?.showModal();
          setEditing(true);
        }}><Icon name="plus" size={16} /> Install plugin</button>}
      </div>
    </div>
    <CatalogFeedback loading={loading && !data} error={error} noun="plugins" />
    {issue && !editing && <p className="connection-feedback connection-error" role="alert">{issue}</p>}
    {notice && <p className="connection-feedback" role="status">{notice}</p>}
    {data && agent && <section className="studio-panel connection-list-panel" aria-labelledby="installed-extensions-title">
      <h3 id="installed-extensions-title">Installed extensions</h3>
      {data.extensions.length === 0 && <p className="connection-empty">No extensions installed for this agent.</p>}
      {data.extensions.map(extension => <article key={extension.id} className="connection-list-row">
        <div className="connection-record">
          <div className="connection-record-title"><strong>{extension.id}</strong> <code>v{extension.version}</code></div>
          <ul className="connection-plugin-counts" aria-label="Extension contributions">
            {([
              ["Tools", extension.tools],
              ["Cards", extension.enrichers],
              ["Triggers", extension.triggers],
            ] as const).map(([label, names]) => names?.length ? <li key={label}>{label} · {names.join(", ")}</li> : null)}
          </ul>
        </div>
        <span className="studio-badge" data-tone="success">Installed</span>
        <button type="button" className="studio-button" data-variant="danger" disabled={busy}
          aria-label={`Uninstall ${extension.id}`} onClick={() => void change({ remove: extension.id })}>
          <Icon name="trash" size={15} /> Uninstall
        </button>
      </article>)}
    </section>}
    {data && <section className="studio-panel connection-list-panel" aria-labelledby="platform-plugins-title">
      <h3 id="platform-plugins-title">Registered plugins</h3>
      {registered.length === 0 && <p className="connection-empty">No registered plugins to display.</p>}
      {registered.map(plugin => <article key={`${plugin.kind}/${plugin.id}/${plugin.version}`} className="connection-list-row">
        <span className="connection-icon"><Icon name={plugin.id === "tools.mcp" ? "plug" : "cpu"} size={18} /></span>
        <div className="connection-record">
          <div className="connection-record-title"><strong>{plugin.id === "tools.mcp" ? "MCP adapter" : plugin.id}</strong> <code>v{plugin.version}</code></div>
          <p>{slots[plugin.kind]}</p>
          {plugin.id === "tools.mcp" && <dl className="connection-details">
            <div><dt>Transports</dt><dd>Streamable HTTP, stdio</dd></div>
            <div><dt>Endpoints</dt><dd>Managed by your deployment</dd></div>
          </dl>}
        </div>
        <span className="studio-badge" data-tone={plugin.health === "healthy" ? "success" : plugin.health === "unhealthy" ? "danger" : undefined}>
          {statusLabel(plugin.health)}
        </span>
      </article>)}
    </section>}
    {agent && <dialog ref={dialog} className="studio-dialog connection-install" aria-labelledby="install-plugin-title"
      onCancel={event => { if (busy) event.preventDefault(); }}
      onClose={() => { setEditing(false); setManifest(""); setIssue(""); }}>
      <form onSubmit={event => { event.preventDefault(); if (!busy && manifest.trim() && bytes <= manifestLimit) void change({ manifest }); }}>
        <header className="connection-toolbar">
          <div><h2 id="install-plugin-title">Install plugin</h2><p>Target agent · {agentName(agent)}</p></div>
          <button type="button" className="icon-btn" aria-label="Close install plugin" disabled={busy} onClick={() => dialog.current?.close()}>
            <Icon name="close" />
          </button>
        </header>
        <label className="studio-field">
          <span>Plugin manifest</span>
          <textarea required rows={11} placeholder="Paste a YAML or JSON manifest" value={manifest} onChange={event => setManifest(event.target.value)}
            aria-describedby="plugin-manifest-size" disabled={busy} spellCheck={false} />
        </label>
        <p id="plugin-manifest-size" className={bytes > manifestLimit ? "connection-size connection-error" : "connection-size"}>
          {bytes.toLocaleString()} / {manifestLimit.toLocaleString()} B
        </p>
        {issue && <p className="connection-feedback connection-error" role="alert">{issue}</p>}
        <div className="connection-actions">
          <button type="button" className="studio-button" disabled={busy} onClick={() => dialog.current?.close()}>Cancel</button>
          <button type="submit" className="studio-button" data-variant="primary" disabled={busy || !manifest.trim() || bytes > manifestLimit}>
            {busy ? "Installing…" : "Install plugin"}
          </button>
        </div>
      </form>
    </dialog>}
  </>;
}

function Plugins({ definitions, userId }: { definitions: AgentDefinition[]; userId: string }) {
  const [selected, setSelected] = useState<string | null>(null);
  const owned = definitions.filter(agent => agent.owner_user_id === userId && agent.visibility !== "SYSTEM");
  const agent = selected === "" ? "" : owned.find(entry => entry.agent_id === selected)?.agent_id ?? owned[0]?.agent_id ?? "";
  return <>
    <MCPHub owned={owned} />
    {owned.length > 0 && <label className="studio-field connection-agent-select">
      <span>Plugin scope</span>
      <select value={agent} onChange={event => setSelected(event.target.value)}>
        <option value="">Platform</option>
        {owned.map(entry => <option value={entry.agent_id} key={entry.agent_id}>{agentName(entry.agent_id)}</option>)}
      </select>
    </label>}
    <PluginInventory key={agent} agent={agent} />
  </>;
}

export function ConnectionsHub({ definitions, userId, personal, onDock }: {
  definitions: AgentDefinition[];
  userId: string;
  personal: boolean;
  onDock: () => void;
}) {
  const [active, setActive] = useState<(typeof tabs)[number]["id"]>("oauth");
  const tabButtons = useRef<(HTMLButtonElement | null)[]>([]);

  function moveTab(event: KeyboardEvent<HTMLButtonElement>, index: number) {
    const end = tabs.length - 1;
    const to = {
      ArrowLeft: (index + end) % tabs.length,
      ArrowRight: (index + 1) % tabs.length,
      Home: 0,
      End: end,
    }[event.key];
    if (to === undefined) return;
    event.preventDefault();
    tabButtons.current[to]?.focus();
    setActive(tabs[to].id);
  }

  return <main className="studio-page connections-hub">
    <StudioHeader title="Connections Hub" description="Manage the accounts, messaging channels, and tools that connect your agents to your work." icon="plug" onDock={onDock} />
    <div className="studio-content">
      <div className="studio-tabs connection-tabs" role="tablist" aria-label="Connection types">
        {tabs.map((tab, index) => <button type="button" role="tab" key={tab.id} id={`connection-tab-${tab.id}`}
          aria-selected={active === tab.id} aria-controls={`connection-panel-${tab.id}`} tabIndex={active === tab.id ? 0 : -1}
          ref={node => { tabButtons.current[index] = node; }} onClick={() => setActive(tab.id)} onKeyDown={event => moveTab(event, index)}>
          <Icon name={tab.icon} size={17} /> {tab.label}
        </button>)}
      </div>
      {tabs.map(tab => <div className="connection-tab-panel" role="tabpanel" id={`connection-panel-${tab.id}`} key={tab.id}
        aria-labelledby={`connection-tab-${tab.id}`} hidden={active !== tab.id}>
        {active === tab.id && (tab.id === "oauth" ? <OAuthConnectors personal={personal} /> : tab.id === "channels" ? <MessagingChannels /> :
          <Plugins definitions={definitions} userId={userId} />)}
      </div>)}
    </div>
  </main>;
}
