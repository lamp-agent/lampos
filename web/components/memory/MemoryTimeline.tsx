import { useState } from "react";
import { agentName } from "../../lib/agents";
import { Icon } from "../workbench/Symbol";
import { MemoryEvidence } from "./MemoryEvidence";
import { MemoryLink, MemoryUses, type InspectMemory } from "./MemoryUses";

export type Kind = "SEMANTIC" | "PROCEDURAL";
export type Scope = "USER_GLOBAL" | "AGENT_SCOPED";
export const kindLabels: Record<Kind, string> = { SEMANTIC: "Semantic", PROCEDURAL: "Procedural" };

export interface MemoryItem {
  id: string;
  kind: Kind;
  scope: Scope;
  agent_id: string;
  fact: string;
  salience: number;
  valid_from: string;
  ingested_at: string | null;
  superseded_at?: string;
  merged?: boolean;
  revision?: string;
  corrected?: boolean;
  superseded_by_id?: string;
  evidence_count?: number;
  evidence?: { session_id: string; start_seq: number; end_seq: number };
}

const presets = [["any", "Any time"], ["today", "Today"], ["week", "Last 7 days"], ["custom", "Custom"]] as const;
const axes = {
  recorded: ["Recorded", "When the memory was saved."],
  valid: ["In effect", "Facts that were valid at any point in this period."],
  evidence: ["Conversation", "When a source message was sent. Entries without a source are excluded."],
} as const;

type Preset = typeof presets[number][0];
type Axis = keyof typeof axes;
export type TimeFilter = { axis: Axis; preset: Preset; start: string; end: string; history: boolean };
export const initialTime: TimeFilter = { axis: "recorded", preset: "any", start: "", end: "", history: false };

function localDay(offset: number) {
  const day = new Date();
  day.setDate(day.getDate() + offset);
  return [day.getFullYear(), String(day.getMonth() + 1).padStart(2, "0"), String(day.getDate()).padStart(2, "0")].join("-");
}

// Show both calendar dates as inclusive. Advance in local calendar days
// because a day across a daylight-saving change need not be 24 hours.
export function applyTime(params: URLSearchParams, filter: TimeFilter) {
  if (filter.history) params.set("history", "true");
  if (filter.preset === "any") return "";
  if (!filter.start || !filter.end) return "Choose a start and end date.";
  const from = new Date(filter.start + "T00:00:00");
  const until = new Date(filter.end + "T00:00:00");
  until.setDate(until.getDate() + 1);
  if (!(from < until)) return "End date must be on or after the start date.";
  if (until.getTime() - from.getTime() > 366 * 86400000) return "Choose a period of up to 366 days.";
  if (filter.end > "9998-12-31" || until.getFullYear() > 9999 || from.getFullYear() < 1) return "Choose dates between years 1 and 9998.";
  params.set("axis", filter.axis);
  params.set("from", from.toISOString());
  params.set("until", until.toISOString());
  return "";
}

export function MemoryTimeline({ filter, evidenceAvailable, onChange }: {
  filter: TimeFilter;
  evidenceAvailable: boolean;
  onChange: (next: TimeFilter) => void;
}) {
  function choose(preset: Preset) {
    if (preset === "custom" && filter.start) return onChange({ ...filter, preset });
    onChange({ ...filter, preset, start: localDay(preset === "week" ? -6 : 0), end: localDay(0) });
  }

  return (
    <div className="memory-time" role="group" aria-label="Time and history">
      <div className="memory-time-bar">
        <Icon name="clock" size={15} />
        {presets.map(([preset, label]) => (
          <button type="button" key={preset} aria-pressed={filter.preset === preset} onClick={() => choose(preset)}>{label}</button>
        ))}
      </div>
      {filter.preset !== "any" && <>
        <div className="memory-time-bounds">
          <label className="studio-field">
            <span>Time field</span>
            <select value={filter.axis} onChange={event => onChange({ ...filter, axis: event.target.value as Axis })}>
              {(Object.keys(axes) as Axis[]).map(axis => (
                <option key={axis} value={axis} disabled={axis === "evidence" && !evidenceAvailable}>{axes[axis][0]}</option>
              ))}
            </select>
          </label>
          <label className="studio-field"><span>Start date</span>
            <input type="date" value={filter.start} max="9998-12-31" onChange={event => onChange({ ...filter, preset: "custom", start: event.target.value })} />
          </label>
          <label className="studio-field"><span>End date</span>
            <input type="date" value={filter.end} max="9998-12-31" onChange={event => onChange({ ...filter, preset: "custom", end: event.target.value })} />
          </label>
        </div>
        <p>{axes[filter.axis][1]} Dates use {Intl.DateTimeFormat().resolvedOptions().timeZone}.</p>
        {!evidenceAvailable && <p>Conversation time is unavailable in this workspace.</p>}
      </>}
      <label className="memory-history">
        <input type="checkbox" checked={filter.history} onChange={event => onChange({ ...filter, history: event.target.checked })} />
        Include superseded memories
      </label>
      {filter.history && <p>You can forget a corrected version separately. Deleted memories stay hidden.</p>}
    </div>
  );
}

function stamp(date: string) {
  return <time dateTime={date} title={date}>{new Date(date).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" })}</time>;
}

export function MemoryCard({ item, saving, remove, correct, previousID, replacementVisible, onInspect }: {
  item: MemoryItem;
  onInspect: InspectMemory;
  previousID?: string;
  saving?: string;
  replacementVisible: boolean;
  remove: (id: string, historical: boolean) => Promise<void>;
  correct: (item: MemoryItem, fact: string) => Promise<void>;
}) {
  const [confirm, setConfirm] = useState(false);
  const [draft, setDraft] = useState<string>();
  const { evidence, superseded_at: ended } = item;
  const usesPath = "/memory/items/" + encodeURIComponent(item.id) + "/uses" + (ended ? "?history=true" : "");
  const text = draft?.trim() ?? "";
  const overLimit = new TextEncoder().encode(text).byteLength > 2048;
  const canSave = !!text && !overLimit && !text.includes("\0") && text !== item.fact && !saving;
  function locate(id?: string) {
    const card = document.getElementById("memory-version-" + id);
    card?.focus({ preventScroll: true });
    card?.scrollIntoView({ block: "nearest" });
  }
  return (
    <li className="memory-card" id={"memory-version-" + item.id} data-history={!!ended} tabIndex={-1}>
      <div className="memory-card-meta">
        <span className="memory-state">{ended ? item.merged ? "Merged" : item.corrected ? "Corrected" : "Superseded" : "Current"}</span>
        <span className="studio-badge">{kindLabels[item.kind]}</span>
        <span className="studio-badge">{item.scope === "AGENT_SCOPED" ? `${agentName(item.agent_id)} · Agent-Scoped` : "User Global"}</span>
      </div>
      <p>{item.fact}</p>
      {draft !== undefined && !ended && <form className="memory-correction" onSubmit={event => {
        event.preventDefault();
        if (canSave) void correct(item, text);
      }}>
        <label className="studio-field">
          <span>Corrected memory</span>
          <textarea autoFocus rows={3} value={draft} disabled={!!saving} onChange={event => setDraft(event.target.value)} />
        </label>
        {overLimit || text.includes("\0") ? <p className="memory-error" role="alert">
          {overLimit ? "Use up to 2,048 UTF-8 bytes." : "Remove null characters from the memory."}
        </p> : <p>The previous version, matching copies and their sources will stay in history. The new version keeps the same scope.</p>}
        <div className="memory-actions">
          <button className="studio-button" type="button" disabled={!!saving} onClick={() => setDraft(undefined)}>Cancel</button>
          <button className="studio-button" data-variant="primary" type="submit" disabled={!canSave}>
            {saving === item.id ? "Saving…" : "Save correction"}
          </button>
        </div>
      </form>}
      <div className="memory-dates">
        <span>Valid from {stamp(item.valid_from)}</span>
        {ended && <span>Superseded {stamp(ended)}</span>}
        {item.ingested_at && <span>Recorded {stamp(item.ingested_at)}</span>}
      </div>
      {(!ended || !!item.evidence_count) && <MemoryEvidence memoryID={item.id} count={item.evidence_count ?? 0} readOnly={!!ended} />}
      {!saving && !confirm && draft === undefined &&
        <MemoryUses key={usesPath + item.revision} path={usesPath} onInspect={onInspect} />}
      <div className="memory-card-footer">
        <span className="memory-salience"><meter min={0} max={10} value={item.salience} aria-label="Memory salience" /><span>{item.salience}/10</span></span>
        {evidence ? (
          <details className="memory-source">
            <summary>Conversation evidence</summary>
            <p>Session <code>{evidence.session_id}</code></p>
            <p>Events {evidence.start_seq}–{evidence.end_seq}</p>
            {!saving && !confirm && draft === undefined &&
              <MemoryLink path={usesPath} session={evidence.session_id} seq={evidence.start_seq} onInspect={onInspect} />}
          </details>
        ) : <span>No linked conversation</span>}
        {!confirm && draft === undefined && <div className="memory-actions">
          {previousID && <button type="button" className="studio-button" onClick={() => locate(previousID)}>View previous version</button>}
          {replacementVisible && <button type="button" className="studio-button" onClick={() => locate(item.superseded_by_id)}>View replacement</button>}
          {!ended && item.revision && <button className="studio-button" type="button" disabled={!!saving}
            onClick={() => setDraft(item.fact)}>Correct</button>}
          {(!ended || item.corrected) && <button className="studio-button" data-variant="danger" type="button" disabled={!!saving} onClick={() => setConfirm(true)}>
            <Icon name="trash" size={14} /> {ended ? "Forget version" : "Delete"}
          </button>}
        </div>}
      </div>
      {confirm && <div className="memory-remove" role="group" aria-label="Confirm deletion">
        <p>{ended ? "Forget this version, its sources and merged copies? Its replacement and the original conversation will stay intact."
          : "Delete this memory and any merged copies? Other versions and the original conversation will stay intact."}</p>
        <div className="memory-actions">
          <button className="studio-button" type="button" disabled={!!saving} onClick={() => setConfirm(false)}>Cancel</button>
          <button className="studio-button" data-variant="danger" type="button" disabled={!!saving} onClick={() => void remove(item.id, !!ended)}>
            {saving === item.id ? "Deleting…" : ended ? "Forget this version" : "Delete memory"}
          </button>
        </div>
      </div>}
    </li>
  );
}
