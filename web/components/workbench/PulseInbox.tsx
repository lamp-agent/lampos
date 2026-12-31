"use client";

import { useEffect, useImperativeHandle, useReducer, useRef, useState, type Ref } from "react";
import { ArrowUpRight, Bell, BellRing, Check, Clock3, RefreshCw, Search, X } from "lucide-react";
import { agentName } from "../../lib/agents";
import { calendarChange, isCalendarItem, matchingApproval, matchingCalendarResult } from "../../lib/calendarPrep";
import { CalendarProposal } from "./CalendarProposal";
import { InboxActivity } from "./InboxActivity";
import {
  api, approveInboxItem, dismissInboxItem, GatewayError, listInbox,
  type HistoryEvent, type ProactiveInboxItem, type Session,
} from "../../lib/gateway";

export type InboxLauncher = { openGlobal: () => void };

type Props = {
  ref: Ref<InboxLauncher>;
  conversation?: { items: HistoryEvent[]; onLocate: (id: string) => void };
  onManage: () => void;
  onSession: (session: Session) => void;
  onApproved: (sessionID: string) => void;
};

const tabs = ["This Conversation", "Global Inbox & Approvals"];
const urgency = { HIGH: "High priority", NORMAL: "Normal priority", LOW: "Low priority" };
const date = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" });

function formatted(value: string) {
  const at = Date.parse(value);
  return Number.isFinite(at) ? date.format(at) : "Time unavailable";
}

function expired(item: ProactiveInboxItem) {
  return item.status === "PENDING_APPROVAL" && !!item.expires_at && !(Date.parse(item.expires_at) > Date.now());
}

// The server sends newest first. Preserve that order for equal deadlines.
function deadline(item: ProactiveInboxItem, now: number) {
  if (!item.expires_at) return Number.MAX_SAFE_INTEGER;
  const at = Date.parse(item.expires_at);
  return at > now ? at : Infinity;
}

function accessChanged(error: unknown) {
  return error instanceof GatewayError && [401, 403].includes(error.status);
}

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
  const past = expired(item);
  const calendar = isCalendarItem(item);
  const change = calendar ? calendarChange(item) : undefined;
  return <article className="pulse-item" aria-busy={busy === item.item_id}>
    <div className="pulse-source">
      <span>{agentName(item.agent_id)}</span>
      <time dateTime={item.created_at}>{formatted(item.created_at)}</time>
    </div>
    <h3 dir="auto">{item.title}</h3>
    <div className="pulse-tags">
      <span data-urgency={item.urgency}>{urgency[item.urgency]}</span>
      {item.target_connector && <span dir="auto">{calendar ? "Google Calendar" : item.target_connector}</span>}
      {!calendar && item.target_account_label && <span dir="auto">{item.target_account_label}</span>}
    </div>
    {calendar ? <CalendarProposal change={change} account={item.target_account_label} /> : <>
      <p dir="auto">{item.summary}</p>
      {pendingAction && <Draft item={item} />}
      {item.status === "APPROVED" && <strong role="status"><Check size={16} /> Approved and queued</strong>}
    </>}
    {pendingAction && item.expires_at && <small>{past ? "Expired" : "Approve by " + formatted(item.expires_at)}
      {calendar && !past && " · Dismissing also mutes later changes to this meeting."}</small>}
    <div className="pulse-controls">
      {pendingAction && !past && (!calendar || change) && <button type="button" className="primary" disabled={!!busy || !item.action_hash}
        onClick={() => act("approve")}><Check size={16} />{calendar ? "Approve 15-minute block" : "Approve & Run"}</button>}
      {(pendingAction || item.status === "INFO_ONLY") && !past && <button type="button" className="secondary"
        disabled={!!busy} onClick={() => act("dismiss")}>Dismiss</button>}
      {item.session_id && <button type="button" className="text-btn" disabled={!!busy}
        onClick={() => act("open")}>Open conversation <ArrowUpRight size={14} /></button>}
    </div>
  </article>;
}

export function PulseInbox({ ref, conversation, onManage, onSession, onApproved }: Props) {
  const items = conversation?.items ?? [];
  const inChat = !!conversation;
  const dialog = useRef<HTMLDialogElement>(null);
  const [mode, setMode] = useState<"closed" | "auto" | "conversation" | "global">("closed");
  const open = mode !== "closed";
  const [filter, setFilter] = useState("");
  const [limit, setLimit] = useState(12);
  const [pending, setPending] = useState(0);
  const tab = mode === "conversation" || (mode === "auto" && !pending) ? 0 : 1;
  const [rows, setRows] = useState<ProactiveInboxItem[]>([]);
  const [revision, setRevision] = useState(0);
  const [activityRevision, refreshActivity] = useReducer((value: number) => value + 1, 0);
  const [loading, setLoading] = useState(false);
  const [loadError, setLoadError] = useState(false);
  const [briefingError, setBriefingError] = useState(false);
  const [resultError, setResultError] = useState(false);
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState("");
  const operation = useRef<AbortController | null>(null);
  const approvalKeys = useRef(new Map<string, string>());
  useEffect(() => () => operation.current?.abort(), []);

  function show(initial: "global" | "auto") {
    setLoading(true);
    setLoadError(false);
    setBriefingError(false);
    setResultError(false);
    setMode(initial);
  }
  useImperativeHandle(ref, () => ({ openGlobal: () => show("global") }), []);
  useEffect(() => {
    if (open && !dialog.current?.open) dialog.current?.showModal();
  }, [open]);

  useEffect(() => {
    // A workspace outside chat has no badge. Only fetch when explicitly opened.
    if (!open && !inChat) return;
    const c = new AbortController();
    async function readFeed(status: "INFO_ONLY" | "APPROVED") {
      if (!open) return { items: [] };
      try {
        return await listInbox(status, 100, c.signal);
      } catch (error) {
        if (accessChanged(error)) throw error;
        return null;
      }
    }
    async function load() {
      if (open) setLoading(true);
      try {
        // Fetch pending actions separately so a busy feed cannot bury a request.
        const [actions, reports, approved] = await Promise.all([
          listInbox("PENDING_APPROVAL", 100, c.signal),
          readFeed("INFO_ONLY"),
          readFeed("APPROVED"),
        ]);
        if (c.signal.aborted) return;
        // Approval may commit between these reads. Show it only once and
        // never leave the older Approve button alongside the receipt.
        const results = new Map((approved?.items ?? []).filter(item => item.status === "APPROVED" && isCalendarItem(item))
          .map(item => [item.item_id, item]));
        const now = Date.now();
        const requests = actions.items.filter(item => item.status === "PENDING_APPROVAL" && !results.has(item.item_id))
          .sort((a, b) => deadline(a, now) - deadline(b, now));
        const live = requests.filter(item => !expired(item)).length;
        setPending(live);
        if (open) {
          // A new proposal can arrive between the last badge poll and opening.
          // Never override a tab the owner picked while these reads were in flight.
          setMode(current => current === "auto" ? (live ? "global" : "conversation") : current);
          const feed = [...results.values(), ...(reports?.items ?? []).filter(item => item.status === "INFO_ONLY")];
          feed.sort((a, b) => Date.parse(b.decided_at ?? b.created_at) - Date.parse(a.decided_at ?? a.created_at));
          setRows([...requests, ...feed]);
          setBriefingError(!reports);
          setResultError(!approved);
        }
        setLoadError(false);
      } catch {
        if (c.signal.aborted) return;
        setRows([]);
        setPending(0);
        setLoadError(true);
        if (open) setMode(current => current === "auto" ? "global" : current);
      } finally {
        if (!c.signal.aborted) setLoading(false);
      }
    }
    void load();
    const timer = !open && setInterval(() => { if (!document.hidden) void load(); }, 60_000);
    return () => { c.abort(); if (timer) clearInterval(timer); };
  }, [open, inChat, revision]);

  useEffect(() => {
    if (!open || busy || loading) return;
    const next = Math.min(...rows.flatMap(item => item.status === "PENDING_APPROVAL" && item.expires_at
      && !expired(item) ? [Date.parse(item.expires_at)] : []));
    if (!Number.isFinite(next)) return;
    const timer = setTimeout(() => setRevision(n => n + 1), Math.min(86_400_000, next - Date.now() + 1));
    return () => clearTimeout(timer);
  }, [open, rows, busy, loading]);

  // Read receipts only while visible. Never replay a write to learn its result.
  useEffect(() => {
    if (!open || tab !== 1 || busy || loading) return;
    const queued = rows.filter(item => item.execution_status === "QUEUED" && calendarChange(item));
    if (!queued.length) return;
    const c = new AbortController();
    let delay = 3000;
    let timer = setTimeout(check, delay);
    async function check() {
      if (!document.hidden) {
        try {
          const { items } = await listInbox("APPROVED", 100, c.signal);
          if (c.signal.aborted) return;
          const updated = new Map<string, ProactiveInboxItem>();
          let missing = false;
          for (const item of queued) {
            const result = items.find(next => next.item_id === item.item_id);
            if (!result || !matchingCalendarResult(item, result)) missing = true;
            else if (result.execution_status !== "QUEUED") updated.set(item.item_id, result);
          }
          setResultError(missing);
          if (updated.size) {
            setRows(current => current.map(item => updated.get(item.item_id) ?? item));
            refreshActivity();
          }
        } catch (error) {
          if (!c.signal.aborted && accessChanged(error)) {
            setRows([]);
            setPending(0);
            setLoadError(true);
            return;
          }
          if (!c.signal.aborted) setResultError(true);
        }
        delay = Math.min(30_000, delay * 2);
      }
      if (!c.signal.aborted) timer = setTimeout(check, delay);
    }
    return () => { c.abort(); clearTimeout(timer); };
  }, [open, tab, rows, busy, loading, revision]);

  function changeTab(index: number) {
    setMode(index === 1 ? "global" : "conversation");
    setFilter("");
    setLimit(12);
  }

  async function act(item: ProactiveInboxItem, action: Action) {
    if (operation.current) return;
    if (action !== "open" && expired(item)) {
      setNotice("This proposal expired. Refreshing the inbox.");
      setRevision(n => n + 1);
      return;
    }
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
        if (!matchingApproval(item, result)) throw new Error("Invalid approval receipt.");
        approvalKeys.current.delete(proposal);
        setRows(previous => previous.map(row => row.item_id === item.item_id ? result.item : row));
        refreshActivity();
        setPending(n => Math.max(0, n - 1));
        onApproved(result.session_id);
      } else if (action === "dismiss") {
        const result = await dismissInboxItem(item.item_id, c.signal);
        if (c.signal.aborted) return;
        if (result.item.status !== "DISMISSED" || result.item.item_id !== item.item_id ||
          result.session_id !== item.session_id || result.item.session_id !== item.session_id) throw new Error("Invalid dismissal.");
        setRows(previous => previous.filter(row => row.item_id !== item.item_id));
        refreshActivity();
        if (item.status === "PENDING_APPROVAL") setPending(n => Math.max(0, n - 1));
        setNotice(isCalendarItem(item) ? "Dismissed. Later changes to this occurrence are muted." : "Item dismissed.");
      }
    } catch (err) {
      if (c.signal.aborted) return;
      if (accessChanged(err)) {
        setRows([]);
        setPending(0);
        setLoading(true);
        setNotice(isCalendarItem(item) && action !== "open"
          ? "Access denied. Check your calendar connections and agent permissions."
          : "Access changed. Check the refreshed inbox.");
        setRevision(n => n + 1);
      } else if (action !== "open" && err instanceof GatewayError && [404, 409, 410].includes(err.status)) {
        setNotice("This item changed or expired. Check the latest inbox before trying again.");
        setRevision(n => n + 1);
      } else if (action !== "open" && isCalendarItem(item)) {
        setNotice("Couldn’t verify the response. Check the refreshed calendar status before trying again.");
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
    item.target_account_label, item.execution_status, isCalendarItem(item) ? "Google Calendar preparation" : undefined,
    JSON.stringify(item.draft_payload),
  ].some(field => field?.toLowerCase().includes(query))) : rows;
  const global = tab === 1;
  const count = global ? globalMatches.length : matches.length;
  const ready = open && mode !== "auto" && (!global || (!loading && !loadError));
  const BellIcon = items.length || pending ? BellRing : Bell;
  const badge = pending > 99 ? "99+" : pending;
  const description = loadError ? "Couldn’t refresh pending approvals" :
    pending ? badge + (pending === 1 ? " pending approval" : " pending approvals") : undefined;
  return (
    <>
      {inChat && <button className="icon-btn pulse-toggle" type="button" aria-label="Pulse inbox" aria-haspopup="dialog"
        aria-description={description} title={description || "Pulse inbox"}
        onClick={() => show(items.length ? "auto" : "global")}>
        <BellIcon size={16} />
        {pending > 0 && <span className="pulse-count" aria-hidden>{badge}</span>}
      </button>}
      <dialog className="pulse-inbox" aria-labelledby="pulse-inbox-title" ref={dialog}
        onClose={() => {
          operation.current?.abort();
          operation.current = null;
          setBusy("");
          setMode("closed"); setFilter(""); setLimit(12); setRows([]); setNotice("");
        }}>
        <header>
          <BellRing size={20} />
          <h2 id="pulse-inbox-title">Pulse inbox</h2>
          {global && <button type="button" className="icon-btn" aria-label="Refresh inbox" disabled={loading || !!busy}
            onClick={() => { setNotice(""); setRevision(n => n + 1); }}><RefreshCw size={16} /></button>}
          <button type="button" className="icon-btn" aria-label="Close inbox" onClick={() => dialog.current?.close()}><X size={18} /></button>
        </header>
        {inChat && <div className="pulse-tabs" role="tablist" aria-label="Inbox">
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
        </div>}
        <div key={tab} className="pulse-panel" role={inChat ? "tabpanel" : undefined} id="pulse-panel"
          aria-labelledby={inChat ? "pulse-tab-" + tab : undefined}>
          {ready && (!!filter || (global ? rows.length : items.length) > 0) && <label className="pulse-filter">
            <Search size={16} />
            <input aria-label="Search updates" placeholder={global ? "Search inbox" : "Search updates"} type="search"
              value={filter} maxLength={256} onChange={e => { setFilter(e.target.value); setLimit(12); }} />
          </label>}
          {global && notice && <p className="pulse-message" role="status">{notice}</p>}
          {global && ready && briefingError && <p className="pulse-message" role="alert">Briefings couldn’t load. Refresh your inbox to try again.</p>}
          {global && ready && resultError && <p className="pulse-message" role="alert">Calendar results may be out of date. Refresh your inbox to check again.</p>}
          <section aria-label="Automation updates" className="pulse-results">
            {global && ready && <InboxActivity revision={activityRevision} />}
            {(global || mode === "auto") && loading && <p role="status">Loading inbox…</p>}
            {global && !loading && loadError && <p role="alert">Couldn’t load your inbox. Refresh to try again.</p>}
            {ready && count === 0 && !(global && (briefingError || resultError)) && <div className="pulse-empty">
              <Clock3 size={27} />
              <h3>{query ? "No matching updates" : global ? "No pending approvals" : "No updates in this conversation"}</h3>
              <p>{query ? "Try a different search." : global ? "New briefings and calendar results will appear here."
                : "This tab shows updates posted in this conversation."}</p>
              {!query && !global && <button type="button" className="text-btn" onClick={() => changeTab(1)}>
                {pending > 0 ? "Review pending approvals" : "View global inbox"} <ArrowUpRight size={14} />
              </button>}
            </div>}
            {ready && global && globalMatches.slice(0, limit).map(item =>
              <GlobalItem key={item.item_id} item={item} busy={busy} act={action => void act(item, action)} />)}
            {ready && !global && matches.slice(0, limit).map(item => <article key={item.id}>
              <p dir="auto">{item.text}</p>
              <button type="button" className="text-btn" onClick={() => {
                dialog.current?.close();
                conversation?.onLocate(item.id);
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
