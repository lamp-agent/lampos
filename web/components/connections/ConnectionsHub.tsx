"use client";

import { useCallback, useEffect, useRef, useState, type KeyboardEvent } from "react";
import { agentName, type AgentDefinition } from "../../lib/agents";
import { api, errorMessage, jsonBody } from "../../lib/gateway";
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

interface OAuthConnection {
  id: string;
  provider: string;
  account_label: string;
  scopes: string[];
  status: string;
}

interface ConnectorCatalog {
  connections: OAuthConnection[];
  configured_providers: string[];
}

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
}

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

function OAuthConnectors() {
  const { data, loading, error, reload } = useCatalog(loadConnectors);
  const work = useRef<AbortController | null>(null);
  const awaitingReturn = useRef(false);
  const [busy, setBusy] = useState("");
  const [issue, setIssue] = useState("");
  const [notice, setNotice] = useState("");
  const [link, setLink] = useState<{ url: string; label: string }>();

  useEffect(() => {
    function onFocus() {
      if (!work.current && awaitingReturn.current) void reload();
    }
    window.addEventListener("focus", onFocus);
    return () => {
      window.removeEventListener("focus", onFocus);
      work.current?.abort();
    };
  }, [reload]);

  async function connect(provider: (typeof oauthProviders)[number]) {
    if (work.current) return;
    const controller = new AbortController();
    work.current = controller;
    setBusy(provider.id);
    setIssue("");
    setNotice("");
    setLink(undefined);
    const popup = window.open("about:blank", "_blank");
    if (popup) popup.opener = null;
    try {
      const result = await api<{ authorize_url: string }>(`/connectors/${provider.id}/authorize`, {
        ...jsonBody({}), signal: controller.signal, redirect: "error",
      });
      if (controller.signal.aborted) {
        popup?.close();
        return;
      }
      const url = oauthDestination(result.authorize_url);
      awaitingReturn.current = true;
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

  async function revoke(connection: OAuthConnection) {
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

  return <>
    <div className="connection-toolbar">
      <div><h2>Connected accounts</h2><p>Choose which services your agents can use.</p></div>
      <Refresh noun="connectors" run={reload} disabled={loading || Boolean(busy)} />
    </div>
    <CatalogFeedback loading={loading && !data} error={error} noun="connectors" />
    {issue && <p className="connection-feedback connection-error" role="alert">{issue}</p>}
    {notice && <p className="connection-feedback" role="status">{notice}</p>}
    {link && <a className="studio-button" href={link.url} target="_blank" rel="noopener noreferrer">
      Continue to {link.label} <Icon name="arrow" size={15} />
    </a>}
    {data && <div className="connection-grid">
      {oauthProviders.map(provider => {
        const configured = data.configured_providers.includes(provider.id);
        const accounts = data.connections.filter(item => item.provider === provider.id && item.status.toLowerCase() !== "revoked");
        return <article className="studio-panel connection-card" key={provider.id}>
          <header className="connection-card-head">
            <span className="connection-icon"><Icon name={provider.icon} size={21} /></span>
            <Configured ready={configured} />
          </header>
          <div className="connection-card-title"><h3>{provider.label}</h3><p>{provider.detail}</p></div>
          {accounts.length > 0 && <ul className="connection-account-list" aria-label={`${provider.label} accounts`}>
            {accounts.map(account => <li key={account.id}>
              <div className="connection-record">
                <div className="connection-record-title">
                  <strong>{account.account_label || `${provider.label} account`}</strong>
                  <span className="studio-badge" data-tone={account.status.toLowerCase() === "active" ? "success" : undefined}>
                    {statusLabel(account.status)}
                  </span>
                </div>
                {account.scopes.length > 0 && <ul className="connection-scopes" aria-label="Granted scopes">
                  {account.scopes.map(scope => <li key={scope}><code>{scope}</code></li>)}
                </ul>}
              </div>
              <button type="button" className="connection-text-action" aria-label={`Revoke ${account.account_label || provider.label}`}
                disabled={Boolean(busy)} onClick={() => void revoke(account)}>{busy === account.id ? "Revoking…" : "Revoke"}</button>
            </li>)}
          </ul>}
          <footer className="connection-card-foot">
            {configured
              ? <button type="button" className="studio-button" disabled={Boolean(busy)}
                aria-label={`Connect ${provider.label}`} onClick={() => void connect(provider)}>
                <Icon name="plug" size={16} /> {busy === provider.id ? "Opening…" : "Connect"}
              </button>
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

function MCPHub() {
  const { data, loading, error, reload } = useCatalog(loadMCPServers);
  const [category, setCategory] = useState("");
  const [installing, setInstalling] = useState("");
  const [issue, setIssue] = useState("");
  const work = useRef<AbortController | null>(null);
  useEffect(() => () => work.current?.abort(), []);
  const servers = data?.servers ?? [];
  const categories = [...new Set(servers.map(server => server.category))].sort();

  async function install(server: MCPServer) {
    if (work.current || server.installed) return;
    const controller = new AbortController();
    work.current = controller;
    setInstalling(server.id);
    setIssue("");
    try {
      await api(`/mcp/catalog/${encodeURIComponent(server.id)}/install`, {
        ...jsonBody({}), signal: controller.signal,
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
        <Refresh noun="MCP servers" run={reload} disabled={loading || Boolean(installing)} />
      </div>
    </div>
    <CatalogFeedback loading={loading && !data} error={error} noun="MCP servers" />
    {issue && <p className="connection-feedback connection-error" role="alert">{issue}</p>}
    {data && <div className="connection-grid" aria-label="MCP servers">
      {servers.filter(server => !category || server.category === category).map(server =>
        <article key={server.id} className="studio-panel connection-card">
          <header className="connection-card-head">
            <span className="connection-icon"><Icon name="plug" size={21} /></span>
            {server.installed && <span className="studio-badge" data-tone="success"><Icon name="check" size={13} /> Installed</span>}
          </header>
          <div className="connection-card-title"><h3>{server.name}</h3><p>{server.description}</p></div>
          <dl className="connection-details">
            <div><dt>Category</dt><dd>{statusLabel(server.category)}</dd></div>
            <div><dt>Transport</dt><dd>{server.transport}</dd></div>
            {!!server.required_env?.length && <div><dt>Required env</dt><dd>
              <ul className="connection-scopes">{server.required_env.map(name => <li key={name}><code>{name}</code></li>)}</ul>
            </dd></div>}
          </dl>
          {!server.installed && <footer className="connection-card-foot">
            <button type="button" className="studio-button" disabled={loading || Boolean(installing)}
              aria-label={`Install ${server.name}`} onClick={() => void install(server)}>
              <Icon name="plus" size={16} /> {installing === server.id ? "Installing…" : "Install"}
            </button>
          </footer>}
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
    <MCPHub />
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

export function ConnectionsHub({ definitions, userId, onDock }: {
  definitions: AgentDefinition[];
  userId: string;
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
        {active === tab.id && (tab.id === "oauth" ? <OAuthConnectors /> : tab.id === "channels" ? <MessagingChannels /> :
          <Plugins definitions={definitions} userId={userId} />)}
      </div>)}
    </div>
  </main>;
}
