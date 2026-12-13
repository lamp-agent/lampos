"use client";

import { useRef, useState } from "react";
import { ArrowUpRight, Bell, BellRing, Clock3, Search, X } from "lucide-react";
import type { HistoryEvent } from "../../lib/gateway";

type Props = {
  items: HistoryEvent[];
  onLocate: (id: string) => void;
  onManage: () => void;
};

// The inbox is a view of the active, authorized timeline. Do not cache
// automation text in browser storage or turn it into executable rich cards.
export function PulseInbox({ items, onLocate, onManage }: Props) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [open, setOpen] = useState(false);
  const [filter, setFilter] = useState("");
  const [limit, setLimit] = useState(12);
  const query = filter.trim().toLowerCase();
  const matches = query ? items.filter(item => item.text?.toLowerCase().includes(query)) : items;
  const BellIcon = items.length ? BellRing : Bell;
  return (
    <>
      <button className="icon-btn pulse-toggle" type="button" aria-label="Pulse inbox" aria-haspopup="dialog"
        title="Pulse inbox" onClick={() => { setOpen(true); dialog.current?.showModal(); }}>
        <BellIcon size={16} />
        {items.length > 0 && <span className="pulse-count" aria-hidden>{items.length > 99 ? "99+" : items.length}</span>}
      </button>
      <dialog className="pulse-inbox" aria-labelledby="pulse-inbox-title" ref={dialog}
        onClose={() => { setOpen(false); setFilter(""); setLimit(12); }}>
        <header>
          <BellRing size={20} />
          <h2 id="pulse-inbox-title">Pulse inbox</h2>
          <button type="button" className="icon-btn" aria-label="Close inbox" onClick={() => dialog.current?.close()}><X size={18} /></button>
        </header>
        <p>Updates from automations in this conversation</p>
        {!!items.length && <label className="pulse-filter">
          <Search size={16} />
          <input aria-label="Search updates" placeholder="Search updates" type="search"
            value={filter} maxLength={256} onChange={e => { setFilter(e.target.value); setLimit(12); }} />
        </label>}
        <section aria-label="Automation updates" className="pulse-results">
          {matches.length === 0 && <div className="pulse-empty">
            <Clock3 size={27} />
            <h3>{query ? "No matching updates" : "All quiet for now"}</h3>
            <p>{query ? "Try a different search." : "Only published updates appear here. Check scheduling availability in Automations."}</p>
          </div>}
          {open && matches.slice(0, limit).map(item => <article key={item.id}>
            <p dir="auto">{item.text}</p>
            <button type="button" className="text-btn" onClick={() => {
              dialog.current?.close();
              onLocate(item.id);
            }}>Show in conversation <ArrowUpRight size={14} /></button>
          </article>)}
          {limit < matches.length && <button className="secondary" type="button" onClick={() => setLimit(n => n + 12)}>Show earlier updates</button>}
        </section>
        <button type="button" className="secondary" onClick={() => {
          dialog.current?.close();
          onManage();
        }}><Clock3 size={16} /> Manage automations</button>
      </dialog>
    </>
  );
}
