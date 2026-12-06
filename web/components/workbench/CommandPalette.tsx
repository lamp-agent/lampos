"use client";

import { useEffect, useMemo, useRef, useState } from "react";
import { Icon } from "./Symbol";

export interface PaletteAction {
  id: string;
  label: string;
  section: string;
  hint?: string;
  icon: string;
  run: () => void;
}

export function CommandPalette({
  open,
  onClose,
  actions,
}: {
  open: boolean;
  onClose: () => void;
  actions: PaletteAction[];
}) {
  const [query, setQuery] = useState("");
  const [cursor, setCursor] = useState(0);
  const inputRef = useRef<HTMLInputElement>(null);

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return actions;
    return actions.filter(
      (a) =>
        a.label.toLowerCase().includes(q) ||
        a.section.toLowerCase().includes(q) ||
        (a.hint && a.hint.toLowerCase().includes(q)),
    );
  }, [actions, query]);

  useEffect(() => {
    if (!open) return;
    setQuery("");
    setCursor(0);
    const id = requestAnimationFrame(() => inputRef.current?.focus());
    return () => cancelAnimationFrame(id);
  }, [open]);

  useEffect(() => {
    setCursor(0);
  }, [query]);

  if (!open) return null;

  function choose(action: PaletteAction) {
    onClose();
    action.run();
  }

  return (
    <div
      className="palette-backdrop"
      role="dialog"
      aria-modal="true"
      aria-label="Command palette"
      onClick={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
      onKeyDown={(e) => {
        if (e.key === "Escape") {
          e.preventDefault();
          onClose();
        } else if (e.key === "ArrowDown") {
          e.preventDefault();
          setCursor((v) => (filtered.length ? (v + 1) % filtered.length : 0));
        } else if (e.key === "ArrowUp") {
          e.preventDefault();
          setCursor((v) => (filtered.length ? (v - 1 + filtered.length) % filtered.length : 0));
        } else if (e.key === "Enter" && filtered[cursor]) {
          e.preventDefault();
          choose(filtered[cursor]);
        }
      }}
    >
      <div className="palette-sheet">
        <div className="palette-input-row">
          <Icon name="search" size={16} />
          <input
            ref={inputRef}
            type="text"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="Jump to workspace, call studio, computer, agent, or action…"
            aria-label="Search commands"
          />
          <kbd className="kbd">ESC</kbd>
        </div>
        <div className="palette-list" role="listbox">
          {filtered.length === 0 && (
            <p className="palette-empty">No matching commands.</p>
          )}
          {filtered.map((item, idx) => (
            <button
              key={item.id}
              type="button"
              role="option"
              aria-selected={idx === cursor}
              className={"palette-item" + (idx === cursor ? " active" : "")}
              onMouseEnter={() => setCursor(idx)}
              onClick={() => choose(item)}
            >
              <span className="palette-item-icon">
                <Icon name={item.icon} size={15} />
              </span>
              <span className="palette-item-body">
                <strong>{item.label}</strong>
                {item.hint && <small>{item.hint}</small>}
              </span>
              <span className="palette-item-section">{item.section}</span>
            </button>
          ))}
        </div>
      </div>
    </div>
  );
}
