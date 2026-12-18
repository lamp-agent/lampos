"use client";

import { useEffect, useRef, useState } from "react";
import { ArrowUpRight, Bell, BellRing, Check, Clock3, RefreshCw, Search, X } from "lucide-react";
import { agentName } from "../../lib/agents";
import {
  api, approveInboxItem, dismissInboxItem, GatewayError, listInbox,
  type HistoryEvent, type ProactiveInboxItem, type Session,
} from "../../lib/gateway";

type Props = {
  items: HistoryEvent[];
  onLocate: (id: string) => void;
  onManage: () => void;
  onSession: (session: Session) => void;
  onApproved: (sessionID: string) => void;
};

const tabs = ["This Conversation", "Global Inbox & Approvals"];
const urgency = { HIGH: "High priority", NORMAL: "Normal priority", LOW: "Low priority" };
const date = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" });

// Render the exact prompt and draft as text, including any markup in the source.
function Draft({ item }: { item: ProactiveInboxItem }) {
  const fields = Object.entries(item.draft_payload ?? {});
  return <div className="pulse-draft">
    <h4>Task for {agentName(item.agent_id)}</h4>
    <p dir="auto">{item.foreground_prompt}</p>
    {fields.length > 0 && <>
      <h4>Draft preview</h4>
      <dl>{fields.map(([key, value]) => <div key={key}>
        <dt dir="auto">{key}</dt>
        <dd dir="auto">{typeof value === "string" ? value : JSON.stringify(value, null, 2)}</dd>
      </div>)}</dl>
    </>}
  </div>;
}

type Action = "approve" | "dismiss" | "open";

function GlobalItem({ item, busy, act }: {
  item: ProactiveInboxItem;
  busy: string;
  act: (action: Action) => void;
}) {
  const pendingAction = item.status === "PENDING_APPROVAL";
  const expired = pendingAction && item.expires_at && Date.parse(item.expires_at) <= Date.now();
  return <article className="pulse-item" aria-busy={busy === item.item_id}>
    <div className="pulse-source">
      <span>{agentName(item.agent_id)}</span>
      <time dateTime={item.created_at}>{date.format(new Date(item.created_at))}</time>
    </div>
    <h3 dir="auto">{item.title}</h3>
    <div className="pulse-tags">
      <span data-urgency={item.urgency}>{urgency[item.urgency]}</span>
      {item.target_connector && <span dir="auto">{item.target_connector}</span>}
      {item.target_account_label && <span dir="auto">{item.target_account_label}</span>}
    </div>
    <p dir="auto">{item.summary}</p>
    {pendingAction && <Draft item={item} />}
    {pendingAction && item.expires_at && <small>{expired ? "Expired" : "Approve by " + date.format(new Date(item.expires_at))}</small>}
    {item.status === "APPROVED" && <strong role="status"><Check size={16} /> Approved and queued</strong>}
    <div className="pulse-controls">
      {pendingAction && !expired && <button type="button" className="primary" disabled={!!busy || !item.action_hash}
        onClick={() => act("approve")}><Check size={16} />Approve &amp; Run</button>}
      {(pendingAction || item.status === "INFO_ONLY") && !expired && <button type="button" className="secondary"
        disabled={!!busy} onClick={() => act("dismiss")}>Dismiss</button>}
      {item.session_id && <button type="button" className="text-btn" disabled={!!busy}
        onClick={() => act("open")}>Open conversation <ArrowUpRight size={14} /></button>}
    </div>
  </article>;
}

export function PulseInbox({ items, onLocate, onManage, onSession, onApproved }: Props) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [open, setOpen] = useState(false);
  const [tab, setTab] = useState(0);
  const [filter, setFilter] = useState("");
  const [limit, setLimit] = useState(12);
  const [pending, setPending] = useState(0);
  const [rows, setRows] = useState<ProactiveInboxItem[]>([]);
  const [revision, setRevision] = useState(0);
  const [loading, setLoading] = useState(false);
  const [loadError, setLoadError] = useState(false);
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState("");
  const operation = useRef<AbortController | null>(null);
  const approvalKeys = useRef(new Map<string, string>());
  useEffect(() => () => operation.current?.abort(), []);

  useEffect(() => {
    const c = new AbortController();
    async function load() {
      if (open) setLoading(true);
      try {
        // Fetch pending actions separately so a busy feed cannot bury a request.
        const [actions, reports] = await Promise.all([
          listInbox("PENDING_APPROVAL", 100, c.signal),
          open ? listInbox("INFO_ONLY", 100, c.signal) : { items: [] },
        ]);
        if (c.signal.aborted) return;
        setPending(actions.items.length);
        if (open) setRows([...actions.items, ...reports.items]);
        setLoadError(false);
      } catch {
        if (c.signal.aborted) return;
        setRows([]);
        setPending(0);
        setLoadError(true);
      } finally {
        if (!c.signal.aborted) setLoading(false);
      }
    }
    void load();
    const timer = !open && setInterval(() => { if (!document.hidden) void load(); }, 60_000);
    return () => { c.abort(); if (timer) clearInterval(timer); };
  }, [open, revision]);

  function changeTab(index: number) {
    setTab(index);
    setFilter("");
    setLimit(12);
  }

  async function act(item: ProactiveInboxItem, action: Action) {
    if (operation.current) return;
    const c = new AbortController();
    operation.current = c;
    setBusy(item.item_id);
    setNotice("");
    try {
      if (action === "open") {
        const session = await api<Session>("/sessions/" + encodeURIComponent(item.session_id), { signal: c.signal });
        if (c.signal.aborted) return;
        if (session.id !== item.session_id || session.app_id || session.agent_id !== item.agent_id) throw new Error();
        dialog.current?.close();
        onSession(session);
      } else if (action === "approve" && item.action_hash) {
        const proposal = JSON.stringify([item.item_id, item.action_hash]);
        const key = approvalKeys.current.get(proposal) ?? crypto.randomUUID();
        approvalKeys.current.set(proposal, key);
        const result = await approveInboxItem(item.item_id, item.action_hash, key, c.signal);
        if (c.signal.aborted) return;
        approvalKeys.current.delete(proposal);
        setRows(previous => previous.map(row => row.item_id === item.item_id ? result.item : row));
        setPending(n => n - 1);
        onApproved(result.session_id);
      } else if (action === "dismiss") {
        await dismissInboxItem(item.item_id, c.signal);
        if (c.signal.aborted) return;
        setRows(previous => previous.filter(row => row.item_id !== item.item_id));
        if (item.status === "PENDING_APPROVAL") setPending(n => n - 1);
        setNotice("Item dismissed.");
      }
    } catch (err) {
      if (c.signal.aborted) return;
      if (action !== "open" && err instanceof GatewayError && [404, 409].includes(err.status)) {
        setNotice("This item changed or expired. Check the latest inbox before trying again.");
        setRevision(n => n + 1);
      } else {
        setNotice(action === "open" ? "Couldn’t open this conversation." : "Couldn’t update this item. Please try again.");
      }
    } finally {
      if (operation.current === c) {
        operation.current = null;
        setBusy("");
      }
    }
  }

  const query = filter.trim().toLowerCase();
  const matches = query ? items.filter(item => item.text?.toLowerCase().includes(query)) : items;
  const globalMatches = query ? rows.filter(item => [
    item.title, item.summary, agentName(item.agent_id), item.foreground_prompt, item.target_connector,
    item.target_account_label, JSON.stringify(item.draft_payload),
  ].some(field => field?.toLowerCase().includes(query))) : rows;
  const global = tab === 1;
  const count = global ? globalMatches.length : matches.length;
  const ready = open && (!global || (!loading && !loadError));
  const BellIcon = items.length || pending ? BellRing : Bell;
  const badge = pending > 99 ? "99+" : pending;
  const description = pending ? badge + (pending === 1 ? " pending approval" : " pending approvals") : undefined;
  return (
    <>
      <button className="icon-btn pulse-toggle" type="button" aria-label="Pulse inbox" aria-haspopup="dialog"
        aria-description={description} title={description || "Pulse inbox"}
        onClick={() => { setOpen(true); dialog.current?.showModal(); }}>
        <BellIcon size={16} />
        {pending > 0 && <span className="pulse-count" aria-hidden>{badge}</span>}
      </button>
      <dialog className="pulse-inbox" aria-labelledby="pulse-inbox-title" ref={dialog}
        onClose={() => {
          operation.current?.abort();
          setOpen(false); changeTab(0); setRows([]); setNotice("");
        }}>
        <header>
          <BellRing size={20} />
          <h2 id="pulse-inbox-title">Pulse inbox</h2>
          {global && <button type="button" className="icon-btn" aria-label="Refresh inbox" disabled={loading || !!busy}
            onClick={() => { setNotice(""); setRevision(n => n + 1); }}><RefreshCw size={16} /></button>}
          <button type="button" className="icon-btn" aria-label="Close inbox" onClick={() => dialog.current?.close()}><X size={18} /></button>
        </header>
        <div className="pulse-tabs" role="tablist" aria-label="Inbox">
          {tabs.map((label, i) => <button key={label} id={"pulse-tab-" + i} type="button" role="tab"
            aria-controls="pulse-panel" aria-selected={tab === i} tabIndex={tab === i ? 0 : -1}
            aria-description={i === 1 ? description : undefined} onClick={() => changeTab(i)}
            onKeyDown={e => {
              const next = { ArrowRight: 1 - i, ArrowLeft: 1 - i, Home: 0, End: 1 }[e.key];
              if (next == null) return;
              e.preventDefault(); changeTab(next);
              document.getElementById("pulse-tab-" + next)?.focus();
            }}>
            {label}{i === 1 && pending > 0 && <span aria-hidden>{badge}</span>}
          </button>)}
        </div>
        <div key={tab} className="pulse-panel" role="tabpanel" id="pulse-panel" aria-labelledby={"pulse-tab-" + tab}>
          {(global ? rows.length : items.length) > 0 && <label className="pulse-filter">
            <Search size={16} />
            <input aria-label="Search updates" placeholder={global ? "Search updates, drafts or accounts" : "Search updates"} type="search"
              value={filter} maxLength={256} onChange={e => { setFilter(e.target.value); setLimit(12); }} />
          </label>}
          {global && notice && <p className="pulse-message" role="status">{notice}</p>}
          <section aria-label="Automation updates" className="pulse-results">
            {global && loading && <p role="status">Loading inbox…</p>}
            {global && !loading && loadError && <p role="alert">Couldn’t load your inbox. Refresh to try again.</p>}
            {ready && count === 0 && <div className="pulse-empty">
              <Clock3 size={27} />
              <h3>{query ? "No matching updates" : "All quiet for now"}</h3>
              <p>{query ? "Try a different search." : global ? "New updates and approval requests will appear here." : "Updates from this conversation’s automations will appear here."}</p>
            </div>}
            {ready && global && globalMatches.slice(0, limit).map(item =>
              <GlobalItem key={item.item_id} item={item} busy={busy} act={action => void act(item, action)} />)}
            {ready && !global && matches.slice(0, limit).map(item => <article key={item.id}>
              <p dir="auto">{item.text}</p>
              <button type="button" className="text-btn" onClick={() => {
                dialog.current?.close();
                onLocate(item.id);
              }}>Show in conversation <ArrowUpRight size={14} /></button>
            </article>)}
            {ready && limit < count && <button className="secondary" type="button" onClick={() => setLimit(n => n + 12)}>Show more updates</button>}
          </section>
        </div>
        <button type="button" className="secondary" onClick={() => {
          dialog.current?.close();
          onManage();
        }}><Clock3 size={16} /> Manage automations</button>
      </dialog>
    </>
  );
}
