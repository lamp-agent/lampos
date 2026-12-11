"use client";

import { useEffect, useState, type FormEvent, type ReactNode } from "react";
import { defaultAgent, type AgentBinding, type AgentDefinition } from "../../lib/agents";
import { api, errorMessage, GatewayError, jsonBody, type Me } from "../../lib/gateway";
import { StudioHeader } from "../workbench/StudioHeader";
import { Icon } from "../workbench/Symbol";
import { useTheme } from "../workbench/ThemeToggle";
import "./settings.css";

interface Props {
  me: Me;
  bindings: AgentBinding[];
  definitions: AgentDefinition[];
  onDock: () => void;
}

interface Capabilities {
  roles?: string[];
  available?: string[];
  sync_call_context?: boolean;
}

const roles = ["owner", "admin", "member", "viewer"] as const;
type Role = typeof roles[number];

interface Organization {
  id: string;
  name: string;
  status: string;
  role: Role;
}

interface OrganizationList {
  enabled: boolean;
  items: Organization[];
}

interface Member {
  user_id: string;
  role: Role;
}

interface MemberPage {
  items: Member[];
  next_cursor?: string;
}

interface Mount {
  mount_id: string;
  alias: string;
  root_path_display: string;
  status: string;
  online: boolean;
}

interface Device {
  device_id: string;
  device_name: string;
  os_arch: string;
  online: boolean;
  status: string;
  last_seen_at?: string;
  mounts: Mount[] | null;
}

function label(value: string) {
  const text = value.toLowerCase().replaceAll("_", " ");
  return text.charAt(0).toUpperCase() + text.slice(1);
}

function SectionHeading({ title, icon, children }: { title: string; icon: string; children?: ReactNode }) {
  return <header className="settings-section-heading">
    <div><Icon name={icon} size={18} /><h2>{title}</h2></div>
    {children}
  </header>;
}

function WorkspaceInfo({ me, bindings, definitions }: Pick<Props, "me" | "bindings" | "definitions">) {
  const [capabilities, setCapabilities] = useState<Capabilities>();
  const [error, setError] = useState("");
  useEffect(() => {
    const controller = new AbortController();
    void api<Capabilities>("/system/Capabilities", { signal: controller.signal })
      .then(data => { if (!controller.signal.aborted) setCapabilities(data); })
      .catch(e => { if (!controller.signal.aborted) setError(errorMessage(e)); });
    return () => controller.abort();
  }, []);
  const installed = new Set([me.primary_session.agent_id || defaultAgent, ...bindings.map(binding => binding.agent_id)]);
  const disabled = new Set(definitions.filter(definition => definition.status && definition.status !== "ACTIVE").map(definition => definition.agent_id));
  const count = [...installed].filter(id => !disabled.has(id)).length;
  const available = capabilities?.available ?? [];
  return <section className="studio-panel settings-panel">
    <SectionHeading title="Identity & Workspace" icon="key" />
    <dl className="settings-identity">
      <div><dt>User ID</dt><dd><code>{me.user.id}</code></dd></div>
      <div><dt>Tenant ID</dt><dd><code>{me.user.tenant_id}</code></dd></div>
      <div><dt>Primary Session ID</dt><dd><code>{me.primary_session.id}</code></dd></div>
      <div><dt>Active Agents</dt><dd>{count}</dd></div>
    </dl>
    {error && <p className="settings-error" role="alert">{error}</p>}
    {!capabilities && !error && <p className="settings-muted" role="status">Loading capabilities…</p>}
    {capabilities && <details className="settings-capabilities">
      <summary><strong>Capabilities</strong><span>{available.length} available</span></summary>
      <div className="settings-capability-content">
        <dl className="settings-capability-meta">
          {!!capabilities.roles?.length && <div><dt>Services</dt><dd>{capabilities.roles.map(label).join(", ")}</dd></div>}
          <div><dt>Call history sync</dt><dd>{capabilities.sync_call_context ? "On" : "Off"}</dd></div>
        </dl>
        <ul className="settings-capability-tags">
          {available.map(key => <li className="studio-badge" key={key}>{label(key)}</li>)}
        </ul>
      </div>
    </details>}
  </section>;
}

function Appearance() {
  const { theme, setMode } = useTheme();
  return <section className="studio-panel settings-panel">
    <SectionHeading title="Appearance & Preferences" icon="sliders" />
    <fieldset className="settings-themes">
      <legend>Color theme</legend>
      {(["dark", "light"] as const).map(mode => <label key={mode} className="settings-theme-option" data-selected={theme === mode}>
        <span className="settings-theme-preview" data-theme={mode} aria-hidden="true">
          <span /><span /><span />
        </span>
        <span className="settings-theme-label">
          <strong>{mode === "dark" ? "Dark" : "Light"}</strong>
          <small>{mode === "dark" ? "Obsidian-Emerald" : "Warm-Alabaster"}</small>
        </span>
        <input type="radio" name="settings-color-theme" value={mode} checked={theme === mode} onChange={() => setMode(mode)} />
      </label>)}
    </fieldset>
  </section>;
}

function RoleOptions({ owner }: { owner: boolean }) {
  return <>{roles.filter(role => owner || role !== "owner").map(role => <option key={role} value={role}>{label(role)}</option>)}</>;
}

function Members({ org, user, onOwnRole }: { org: Organization; user: string; onOwnRole: (role: Role | null) => void }) {
  const [page, setPage] = useState<MemberPage>();
  const [error, setError] = useState("");
  const [status, setStatus] = useState("");
  const [busy, setBusy] = useState(false);
  const [revision, setRevision] = useState(0);
  const [remove, setRemove] = useState("");
  const [memberID, setMemberID] = useState("");
  const [memberRole, setMemberRole] = useState<Role>("member");
  const editable = org.role === "owner" || org.role === "admin";
  const owner = org.role === "owner";
  const path = "/orgs/" + encodeURIComponent(org.id) + "/members";

  useEffect(() => {
    const controller = new AbortController();
    void api<MemberPage>(path, { signal: controller.signal })
      .then(data => { if (!controller.signal.aborted) setPage(data); })
      .catch(e => { if (!controller.signal.aborted) { setPage(undefined); setError(errorMessage(e)); } });
    return () => controller.abort();
  }, [path, revision]);

  async function loadMore() {
    if (busy || !page?.next_cursor) return;
    setBusy(true);
    setError("");
    try {
      const next = await api<MemberPage>(path + "?after=" + encodeURIComponent(page.next_cursor));
      const members = new Map(page.items.map(member => [member.user_id, member]));
      next.items.forEach(member => members.set(member.user_id, member));
      setPage({ ...next, items: [...members.values()] });
    } catch (e) {
      setError(errorMessage(e));
    } finally {
      setBusy(false);
    }
  }

  async function changeMember(id: string, role: Role | null) {
    if (busy) return;
    setBusy(true);
    setError("");
    setStatus("");
    try {
      const endpoint = path + "/" + encodeURIComponent(id);
      if (role) {
        const updated = await api<Member>(endpoint, { ...jsonBody({ role }), method: "PUT" });
        setPage(current => {
          if (!current) return current;
          const items = current.items.some(member => member.user_id === id)
            ? current.items.map(member => member.user_id === id ? updated : member)
            : [...current.items, updated].sort((a, b) => a.user_id.localeCompare(b.user_id));
          return { ...current, items };
        });
        if (id === memberID.trim()) {
          setMemberID("");
          setMemberRole("member");
        }
        setStatus("Member role saved.");
      } else {
        await api(endpoint, { method: "DELETE" });
        setPage(current => current && { ...current, items: current.items.filter(member => member.user_id !== id) });
        setRemove("");
        setStatus("Member removed.");
      }
      if (id === user) onOwnRole(role);
    } catch (e) {
      setError(e instanceof GatewayError && e.status === 409 ? "The organization needs at least one owner." : errorMessage(e));
    } finally {
      setBusy(false);
    }
  }

  return <div className="settings-roster">
    <h3>Members</h3>
    {!page && !error && <p className="settings-muted" role="status">Loading members…</p>}
    {page?.items.length === 0 && <p className="settings-muted">No members to display.</p>}
    {page && <ul className="settings-member-list">
      {page.items.map(member => <li key={member.user_id} className="settings-member">
        <div className="settings-member-id"><code>{member.user_id}</code>{member.user_id === user && <span className="studio-badge">You</span>}</div>
        {editable && (owner || member.role !== "owner") ? remove === member.user_id ?
          <div className="settings-actions">
            <button type="button" className="studio-button" disabled={busy} onClick={() => setRemove("")}>Keep member</button>
            <button type="button" className="studio-button" data-variant="danger" disabled={busy} onClick={() => void changeMember(member.user_id, null)}>Confirm removal</button>
          </div>
          : <form className="settings-actions" onSubmit={e => {
            e.preventDefault();
            const role = new FormData(e.currentTarget).get("role") as Role;
            if (role !== member.role) void changeMember(member.user_id, role);
          }}>
            <select className="settings-select" key={member.role} name="role" defaultValue={member.role} aria-label={"Role for " + member.user_id} disabled={busy}>
              <RoleOptions owner={owner} />
            </select>
            <button className="studio-button" disabled={busy}>Save role</button>
            <button type="button" className="studio-button" data-variant="danger" disabled={busy} aria-label={"Remove " + member.user_id} onClick={() => setRemove(member.user_id)}>Remove</button>
          </form>
          : <span className="studio-badge">{label(member.role)}</span>}
      </li>)}
    </ul>}
    {page?.next_cursor && <button type="button" className="studio-button" disabled={busy} onClick={() => void loadMore()}>Load more members</button>}
    {page && editable && <form className="settings-add-member" onSubmit={e => {
      e.preventDefault();
      if (memberID.trim()) void changeMember(memberID.trim(), memberRole);
    }}>
      <label className="studio-field">User ID<input value={memberID} onChange={e => setMemberID(e.target.value)} required placeholder="Workspace user ID" /></label>
      <label className="studio-field">Role<select className="settings-select" value={memberRole} onChange={e => setMemberRole(e.target.value as Role)}><RoleOptions owner={owner} /></select></label>
      <button className="studio-button" data-variant="primary" disabled={busy || !memberID.trim()}><Icon name="plus" size={15} />Add member</button>
    </form>}
    {error && <p className="settings-error" role="alert">{error}</p>}
    {!page && error && <button type="button" className="studio-button" onClick={() => { setError(""); setRevision(value => value + 1); }}>Retry</button>}
    {status && <p className="settings-feedback" role="status">{status}</p>}
  </div>;
}

function OrganizationSettings({ me }: { me: Me }) {
  const [list, setList] = useState<OrganizationList>();
  const [selected, setSelected] = useState("");
  const [name, setName] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [revision, setRevision] = useState(0);
  const org = list?.items.find(item => item.id === selected) ?? list?.items[0];

  useEffect(() => {
    const controller = new AbortController();
    void api<OrganizationList>("/orgs", { signal: controller.signal })
      .then(data => { if (!controller.signal.aborted) setList(data); })
      .catch(e => { if (!controller.signal.aborted) setError(errorMessage(e)); });
    return () => controller.abort();
  }, [revision]);

  async function create(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    if (busy || !name.trim()) return;
    setError("");
    setBusy(true);
    try {
      const created = await api<Organization>("/orgs", jsonBody({ id: me.user.tenant_id, name: name.trim() }));
      setList({ enabled: true, items: [created] });
      setSelected(created.id);
      setName("");
    } catch (e) {
      setError(e instanceof GatewayError && e.status === 403 ? "Your account cannot create this organization." : errorMessage(e));
    } finally {
      setBusy(false);
    }
  }

  function ownRoleChanged(role: Role | null) {
    if (!list || !org) return;
    setList({ ...list, items: role ? list.items.map(item => item.id === org.id ? { ...item, role } : item) : list.items.filter(item => item.id !== org.id) });
    if (!role) setRevision(value => value + 1);
  }

  return <section className="studio-panel settings-panel">
    <SectionHeading title="Organization & Team RBAC" icon="users" />
    {!list && !error && <p className="settings-muted" role="status">Loading organization settings…</p>}
    {list?.enabled === false && <div className="settings-notice">
      <Icon name="shield" size={21} />
      <p><strong>Single-user workspace</strong> · Enterprise Organization RBAC is disabled in gateway config</p>
    </div>}
    {list?.enabled && !org && <form className="settings-create-org" onSubmit={e => void create(e)}>
      <label className="studio-field">Organization name<input value={name} onChange={e => setName(e.target.value)} maxLength={200} required placeholder="Your organization" /></label>
      <button className="studio-button" data-variant="primary" disabled={busy || !name.trim()}><Icon name="plus" size={15} />Create organization</button>
    </form>}
    {org && <div className="settings-org">
      {list && list.items.length > 1 && <label className="studio-field">Organization<select className="settings-select" value={org.id} onChange={e => setSelected(e.target.value)}>
        {list.items.map(item => <option key={item.id} value={item.id}>{item.name}</option>)}
      </select></label>}
      <div className="settings-org-banner">
        <div><h3>{org.name}</h3><code>{org.id}</code></div>
        <div className="settings-actions">
          <span className="studio-badge" data-tone={org.status === "ACTIVE" ? "success" : "warning"}>{label(org.status)}</span>
          <span className="studio-badge">{label(org.role)}</span>
        </div>
      </div>
      <Members key={org.id} org={org} user={me.user.id} onOwnRole={ownRoleChanged} />
    </div>}
    {error && <p className="settings-error" role="alert">{error}</p>}
    {!list && error && <button type="button" className="studio-button" onClick={() => { setError(""); setRevision(value => value + 1); }}>Retry</button>}
  </section>;
}

function presence(status: string, online: boolean) {
  if (status === "REVOKED") return "Revoked";
  if (status !== "ACTIVE") return "Unavailable";
  return online ? "Online" : "Offline";
}

function EdgeSettings() {
  const [devices, setDevices] = useState<Device[]>();
  const [error, setError] = useState("");
  const [status, setStatus] = useState("");
  const [busy, setBusy] = useState("");
  const [loading, setLoading] = useState(true);
  const [revision, setRevision] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    setLoading(true);
    void api<{ items: Device[] | null }>("/edge/devices", { signal: controller.signal })
      .then(data => { if (!controller.signal.aborted) setDevices(data.items ?? []); })
      .catch(e => {
        if (!controller.signal.aborted) setError(e instanceof GatewayError && e.status === 404 ? "Device pairing is unavailable in this workspace." : errorMessage(e));
      })
      .finally(() => { if (!controller.signal.aborted) setLoading(false); });
    return () => controller.abort();
  }, [revision]);

  async function revoke(device: Device, mount?: Mount) {
    if (busy || loading) return;
    const path = "/edge/devices/" + encodeURIComponent(device.device_id) + (mount ? "/mounts/" + encodeURIComponent(mount.mount_id) : "");
    setBusy(path);
    setError("");
    setStatus("");
    try {
      await api(path, { method: "DELETE" });
      setStatus(mount ? "Workspace unmounted." : "Device access revoked.");
      setDevices(current => current?.map(item => {
        if (item.device_id !== device.device_id) return item;
        const mounts = item.mounts?.map(entry => !mount || entry.mount_id === mount.mount_id ? { ...entry, online: false, status: "REVOKED" } : entry) ?? null;
        return { ...item, mounts, ...(mount ? {} : { online: false, status: "REVOKED" }) };
      }));
    } catch (e) {
      setError(errorMessage(e));
    } finally {
      setBusy("");
    }
  }

  return <section className="studio-panel settings-panel">
    <SectionHeading title="Connected Edge Devices & Mounts" icon="devices">
      <button type="button" className="studio-button" disabled={loading || !!busy} onClick={() => { setError(""); setStatus(""); setRevision(value => value + 1); }}>
        <Icon name="refresh" size={15} />Refresh
      </button>
    </SectionHeading>
    {!devices && loading && <p className="settings-muted" role="status">Loading paired devices…</p>}
    {devices?.length === 0 && <div className="settings-notice"><Icon name="devices" size={21} /><p>No devices paired yet.</p></div>}
    {!!devices?.length && <ul className="settings-devices">
      {devices.map(device => <li key={device.device_id} className="settings-device">
        <div className="settings-device-header">
          <div>
            <h3>{device.device_name}</h3>
            <p className="settings-muted">{device.os_arch}{device.last_seen_at && <> · Last seen <time dateTime={device.last_seen_at}>{new Date(device.last_seen_at).toLocaleString()}</time></>}</p>
          </div>
          <div className="settings-actions">
            <span className="studio-badge" data-tone={device.status === "ACTIVE" && device.online ? "success" : undefined}>{presence(device.status, device.online)}</span>
            {device.status === "ACTIVE" && <button type="button" className="studio-button" data-variant="danger" disabled={loading || !!busy} onClick={() => void revoke(device)}>Revoke device</button>}
          </div>
        </div>
        <ul className="settings-mount-list">
          {device.mounts?.map(mount => <li key={mount.mount_id} className="settings-mount">
            <div><strong>{mount.alias}</strong><code>{mount.root_path_display}</code></div>
            <div className="settings-actions">
              <span className="studio-badge" data-tone={mount.status === "ACTIVE" && mount.online ? "success" : undefined}>{presence(mount.status, mount.online)}</span>
              {device.status === "ACTIVE" && mount.status === "ACTIVE" &&
                <button type="button" className="studio-button" data-variant="danger" disabled={loading || !!busy} aria-label={"Unmount " + mount.alias} onClick={() => void revoke(device, mount)}>Unmount</button>}
            </div>
          </li>)}
        </ul>
        {!device.mounts?.length && <p className="settings-muted">No mounted workspaces.</p>}
      </li>)}
    </ul>}
    {error && <p className="settings-error" role="alert">{error}</p>}
    {status && <p className="settings-feedback" role="status">{status}</p>}
  </section>;
}

export function SettingsHub({ me, bindings, definitions, onDock }: Props) {
  return <main className="studio-page settings-hub">
    <StudioHeader title="Settings" description="Manage your workspace, team access, and connected devices." icon="settings" onDock={onDock} />
    <div className="studio-content settings-content">
      <div className="settings-overview">
        <WorkspaceInfo me={me} bindings={bindings} definitions={definitions} />
        <Appearance />
      </div>
      <OrganizationSettings me={me} />
      <EdgeSettings />
    </div>
  </main>;
}
