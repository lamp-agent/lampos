"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { agentName, type AgentBinding } from "../../lib/agents";
import { snapshots } from "../../lib/connectorSnapshots";
import { api, type Me } from "../../lib/gateway";
import { StudioHeader } from "../workbench/StudioHeader";
import { Icon } from "../workbench/Symbol";
import { PulseDialog, TestEventDialog, TriggerEditor } from "./TriggerDialogs";
import {
  displayDate, ifMatch, listTriggers, pulseError, triggerChanged, triggerKinds, triggerPath,
  configurationNotice, personalNotice, type PulseMode, type Trigger, type TriggerKind,
} from "./triggers";
import "./automations.css";

type Filter = "All" | TriggerKind;
type Dialog =
  | { kind: "create" }
  | { kind: "edit" | "cancel" | "test"; trigger: Trigger };
const kinds = Object.keys(triggerKinds) as TriggerKind[];
const statuses = { ACTIVE: "Active", COMPLETED: "Completed", CANCELED: "Canceled" };

function TriggerDetails({ trigger, mode }: { trigger: Trigger; mode: PulseMode }) {
  const zone = trigger.timezone || undefined;
  return (
    <dl className="pulse-meta">
      {trigger.kind === "CRON" && (
        <>
          <div><dt>Cron</dt><dd className="pulse-mono">{trigger.cron}</dd></div>
          <div><dt>Timezone</dt><dd className="pulse-mono">{zone || "UTC"}</dd></div>
          {trigger.snapshot && <div><dt>Read-only snapshot</dt><dd>
            {snapshots[trigger.snapshot.kind]?.title ?? "Unsupported snapshot"} · {trigger.snapshot.connection_id.slice(-8)}
          </dd></div>}
          {trigger.snapshot?.kind === "google_calendar_prep" && <div><dt>After approval</dt><dd>
            Private 15-minute block · {trigger.snapshot.prep_connection_id?.slice(-8) || "Connection unavailable"}
          </dd></div>}
        </>
      )}
      {trigger.fire_at && (
        <div><dt>Run at (local)</dt><dd><time dateTime={trigger.fire_at}>{displayDate(trigger.fire_at)}</time></dd></div>
      )}
      {trigger.kind === "EVENT_STREAM" && (
        <div><dt>Coalesce window</dt><dd className="pulse-mono">{(trigger.coalesce_window_ms ?? 30000) / 1000} s</dd></div>
      )}
      {mode === "scheduled" && <div>
        <dt>Next run</dt>
        <dd>
          {trigger.next_fire_at
            ? <time dateTime={trigger.next_fire_at}>{displayDate(trigger.next_fire_at, zone)}</time>
            : trigger.kind === "EVENT_STREAM" && trigger.status === "ACTIVE" ? "Waiting for events" : "—"}
        </dd>
      </div>}
      <div><dt>Revision</dt><dd className="pulse-mono">{trigger.revision}</dd></div>
    </dl>
  );
}

function TriggerRow({ trigger, mode, show }: { trigger: Trigger; mode: PulseMode; show: (dialog: Dialog) => void }) {
  const active = trigger.status === "ACTIVE";
  const paused = active && trigger.pause_reason === "CONNECTION_UNAVAILABLE";
  return (
    <li className="studio-panel pulse-row">
      <div className="pulse-row-main">
        <span className="pulse-kind-icon"><Icon name={trigger.kind === "EVENT_STREAM" ? "radio" : "clock"} size={20} /></span>
        <div className="pulse-row-heading">
          <h2>{triggerKinds[trigger.kind]} <span>· {agentName(trigger.agent_id)}</span></h2>
          <div className="pulse-badges">
            <span className="studio-badge" data-tone={paused ? "warning" : active && mode === "scheduled" ? "success" : undefined}>
              {paused ? "Paused" : mode === "configuration" ? "Configuration only" : mode === "unverified" ? "Execution unverified" : statuses[trigger.status]}
            </span>
            {trigger.signed_events && <span className="studio-badge"><Icon name="shield" size={13} /> Signed webhook</span>}
          </div>
        </div>
      </div>
      <p className="pulse-instruction">{trigger.instruction}</p>
      {paused && <p className="pulse-notice">A Google connection is unavailable. Reconnect in Connections, then edit this trigger and select your accounts again.</p>}
      <div className="pulse-row-footer">
        <TriggerDetails trigger={trigger} mode={mode} />
        {active && (
          <div className="pulse-row-actions">
            {trigger.kind === "EVENT_STREAM" && mode === "scheduled" && (
              <button type="button" className="studio-button" onClick={() => show({ kind: "test", trigger })}>
                <Icon name="send" size={15} /> Send test event
              </button>
            )}
            <button type="button" className="studio-button" disabled={mode === "unverified"} onClick={() => show({ kind: "edit", trigger })}>Edit</button>
            <button type="button" className="studio-button" data-variant="danger" onClick={() => show({ kind: "cancel", trigger })}>Cancel trigger</button>
          </div>
        )}
      </div>
    </li>
  );
}

function CancelDialog({ trigger, onClose, onCancel, onRefresh }: {
  trigger: Trigger;
  onClose: () => void;
  onCancel: () => void;
  onRefresh: () => void;
}) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [conflict, setConflict] = useState(false);

  async function cancel() {
    if (busy || conflict) return;
    setBusy(true);
    setError("");
    try {
      await api<void>(triggerPath(trigger.id), { method: "DELETE", headers: ifMatch(trigger.revision) });
      onCancel();
    } catch (cause) {
      setError(pulseError(cause));
      setConflict(triggerChanged(cause));
    } finally {
      setBusy(false);
    }
  }

  return (
    <PulseDialog title="Cancel trigger" busy={busy} onClose={onClose}>
      <p className="pulse-confirm">This {triggerKinds[trigger.kind].toLowerCase()} for {agentName(trigger.agent_id)} will stop running.</p>
      {error && <p className="pulse-error" role="alert">{error}</p>}
      <div className="pulse-dialog-actions">
        <button type="button" className="studio-button" disabled={busy} onClick={onClose}>Keep trigger</button>
        {conflict
          ? <button type="button" className="studio-button" data-variant="primary" onClick={onRefresh}>Refresh triggers</button>
          : <button type="button" className="studio-button" data-variant="danger" disabled={busy} onClick={() => void cancel()}>{busy ? "Canceling…" : "Cancel trigger"}</button>}
      </div>
    </PulseDialog>
  );
}

export function AutomationsHub({ me, bindings, onDock }: {
  me: Me;
  bindings: AgentBinding[];
  onDock: () => void;
}) {
  const [rows, setRows] = useState<Trigger[]>([]);
  const [filter, setFilter] = useState<Filter>("All");
  const [dialog, setDialog] = useState<Dialog | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [available, setAvailable] = useState<string[]>([]);
  const mode: PulseMode = available.includes("pulse_config_only") ? "configuration"
    : available.includes("pulse_triggers") ? "scheduled" : "unverified";
  const personal = !me.primary_session.app_id && !me.user.tenant_id.startsWith("app.");
  const request = useRef<AbortController | null>(null);

  const refresh = useCallback(() => {
    request.current?.abort();
    const controller = new AbortController();
    request.current = controller;
    setLoading(true);
    setError("");
    void api<{ available: string[] }>("/system/Capabilities", { signal: controller.signal, cache: "no-store" })
      .then(result => {
        if (!controller.signal.aborted) setAvailable(result.available ?? []);
      }).catch(() => {
        if (!controller.signal.aborted) setAvailable([]);
      });
    void listTriggers(controller.signal).then((triggers) => {
      if (!controller.signal.aborted) setRows(triggers);
    }).catch((cause) => {
      if (!controller.signal.aborted) setError(pulseError(cause));
    }).finally(() => {
      if (!controller.signal.aborted) setLoading(false);
    });
  }, []);

  useEffect(() => {
    refresh();
    return () => request.current?.abort();
  }, [refresh]);

  const visible = rows.filter((row) => row.status !== "CANCELED" && (filter === "All" || row.kind === filter));
  visible.sort((a, b) => {
    if (a.status !== b.status) return a.status === "ACTIVE" ? -1 : 1;
    const nextA = a.next_fire_at ?? "";
    const nextB = b.next_fire_at ?? "";
    if (nextA && nextB) return Date.parse(nextA) - Date.parse(nextB);
    if (nextA || nextB) return nextA ? -1 : 1;
    return Date.parse(b.updated_at) - Date.parse(a.updated_at);
  });

  function show(next: Dialog) {
    setNotice("");
    setDialog(next);
  }

  function upsert(row: Trigger) {
    setRows((current) => [...current.filter((item) => item.id !== row.id), row]);
  }

  const close = () => setDialog(null);

  return (
    <main className="studio-page pulse-page">
      <StudioHeader title="Automations & Pulse" description={mode === "scheduled"
        ? "Schedule a briefing or respond to incoming events." : "Review schedules, timers and event streams."} icon="clock" onDock={onDock}>
        <div className="pulse-header-actions">
          <button type="button" className="studio-button" data-variant="primary" disabled={mode === "unverified"} onClick={() => show({ kind: "create" })}>
            <Icon name="plus" /> Create trigger
          </button>
        </div>
      </StudioHeader>
      <div className="studio-content">
        {mode === "configuration" && <p className="pulse-notice" role="status">{configurationNotice}</p>}
        {mode === "unverified" && !loading && <p className="pulse-notice" role="status">This workspace has not confirmed trigger execution. Refresh to check availability.</p>}
        {mode === "scheduled" && personal && <p className="pulse-notice">{personalNotice}</p>}
        <div className="pulse-toolbar">
          <div className="studio-tabs pulse-filters" role="group" aria-label="Filter triggers">
            {(["All", ...kinds] as const).map((kind) => (
              <button type="button" key={kind} aria-pressed={filter === kind} onClick={() => setFilter(kind)}>
                {kind === "All" ? kind : triggerKinds[kind]}
              </button>
            ))}
          </div>
          <button type="button" className="studio-button" onClick={refresh} disabled={loading}>
            <Icon name="refresh" size={15} /> Refresh
          </button>
        </div>
        {notice && <p className="pulse-notice" role="status"><Icon name="check" size={16} /> {notice}</p>}
        {error && <p className="pulse-error" role="alert">{error}</p>}
        {visible.length > 0
          ? <ul className="pulse-rows" aria-label="Triggers" aria-busy={loading}>
              {visible.map((trigger) => <TriggerRow key={trigger.id} trigger={trigger} show={show} mode={mode} />)}
            </ul>
          : !error && (
            <div className="studio-panel pulse-empty">
              <Icon name="clock" size={24} />
              <h2>{loading ? "Loading triggers…" : filter === "All" ? "No triggers yet" : "No triggers of this type"}</h2>
              {!loading && filter === "All" && mode !== "unverified" && <p>{mode === "configuration"
                ? "Try the editor with a temporary configuration." : "Create a trigger to schedule work or respond to an event."}</p>}
            </div>
          )}
      </div>
      {(dialog?.kind === "create" || dialog?.kind === "edit") && (
        <TriggerEditor
          key={dialog.kind === "edit" ? dialog.trigger.id + ":" + dialog.trigger.revision : "create"}
          trigger={dialog.kind === "edit" ? dialog.trigger : undefined}
          primary={me.primary_session.id}
          personal={personal}
          mode={mode}
          allowSnapshot={personal && mode === "scheduled" && available.includes("pulse_personal_snapshots")}
          allowPrep={available.includes("pulse_calendar_prep")}
          bindings={bindings}
          onClose={close}
          onSave={(row) => {
            upsert(row);
            setFilter("All");
            close();
            setNotice(mode === "configuration" ? "Temporary configuration saved." : dialog.kind === "create" ? "Trigger created." : "Trigger updated.");
            refresh();
          }}
          onReload={(row) => {
            upsert(row);
            if (row.status === "ACTIVE") setDialog({ kind: "edit", trigger: row });
            else {
              close();
              setNotice("This trigger is no longer active.");
            }
          }}
        />
      )}
      {dialog?.kind === "test" && mode === "scheduled" && (
        <TestEventDialog trigger={dialog.trigger} onClose={close} onSend={(duplicate) => {
          close();
          setNotice(duplicate ? "Test event already received." : "Test event received.");
          refresh();
        }} />
      )}
      {dialog?.kind === "cancel" && (
        <CancelDialog trigger={dialog.trigger} onClose={close} onRefresh={() => { close(); refresh(); }} onCancel={() => {
          setRows((current) => current.filter((row) => row.id !== dialog.trigger.id));
          close();
          setNotice("Trigger canceled.");
          refresh();
        }} />
      )}
    </main>
  );
}
