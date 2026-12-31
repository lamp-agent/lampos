import { useId, useLayoutEffect, useRef, useState, type FormEvent, type ReactNode } from "react";
import { agentName, defaultAgent, type AgentBinding } from "../../lib/agents";
import { emptySnapshot } from "../../lib/connectorSnapshots";
import { api, GatewayError, jsonBody } from "../../lib/gateway";
import { Icon } from "../workbench/Symbol";
import { SnapshotFields, useSnapshotAccounts } from "./SnapshotFields";
import {
  ifMatch, localDateInput, pulseError, triggerChanged, triggerKinds, triggerPath,
  configurationNotice, personalNotice, type PulseMode, type Trigger, type TriggerKind, type TriggerSpec,
} from "./triggers";

const cronPresets = [
  { label: "Every morning 09:00", value: "0 9 * * *" },
  { label: "Hourly", value: "0 * * * *" },
  { label: "Weekdays 18:00", value: "0 18 * * 1-5" },
] as const;
const prepPresets = [
  { label: "Every 5 minutes", value: "*/5 * * * *" },
  { label: "Every 15 minutes", value: "*/15 * * * *" },
  cronPresets[1],
];

export function PulseDialog({ title, busy, onClose, children }: {
  title: string;
  busy: boolean;
  onClose: () => void;
  children: ReactNode;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const titleId = useId();
  useLayoutEffect(() => {
    const element = dialog.current;
    element?.showModal();
    return () => element?.close();
  }, []);
  return (
    <dialog
      className="studio-dialog pulse-dialog"
      ref={dialog}
      aria-labelledby={titleId}
      onCancel={(event) => { event.preventDefault(); if (!busy) onClose(); }}
    >
      <div className="pulse-dialog-heading">
        <h2 id={titleId}>{title}</h2>
        <button type="button" className="icon-btn" aria-label="Close dialog" disabled={busy} onClick={onClose}>
          <Icon name="close" />
        </button>
      </div>
      {children}
    </dialog>
  );
}

type Draft = Pick<TriggerSpec, "agent_id" | "session_id" | "kind" | "instruction"> & {
  cron: string;
  snapshot?: TriggerSpec["snapshot"];
  timezone: string;
  misfire_policy: NonNullable<TriggerSpec["misfire_policy"]>;
  fire_at: string;
  coalesce: string;
  signingRef: string;
};

function initialDraft(primary: string, trigger?: Trigger): Draft {
  return {
    agent_id: trigger?.agent_id ?? defaultAgent,
    session_id: trigger?.session_id ?? primary,
    kind: trigger?.kind ?? "CRON",
    instruction: trigger?.instruction ?? "",
    cron: trigger?.cron ?? cronPresets[0].value,
    snapshot: trigger?.pause_reason && trigger.snapshot ? emptySnapshot(trigger.snapshot.kind) : trigger?.snapshot,
    timezone: trigger?.timezone || "UTC",
    misfire_policy: trigger?.misfire_policy ?? "FIRE_ONCE_NOW",
    fire_at: trigger?.fire_at ? localDateInput(new Date(trigger.fire_at)) : "",
    coalesce: String((trigger?.coalesce_window_ms || 30000) / 1000),
    signingRef: "",
  };
}

function buildSpec(draft: Draft, original?: Trigger): TriggerSpec {
  const spec: TriggerSpec = {
    agent_id: draft.agent_id,
    session_id: draft.session_id.trim(),
    kind: draft.kind,
    instruction: draft.instruction.trim(),
  };
  if (!spec.session_id || !spec.instruction) throw new Error("Enter a session ID and an instruction.");
  if (new TextEncoder().encode(spec.instruction).byteLength > 8192) {
    throw new Error("The instruction must fit within 8 KiB.");
  }
  switch (draft.kind) {
    case "CRON": {
      const cron = draft.cron.trim().replace(/\s+/g, " ");
      if (!["@hourly", "@daily"].includes(cron) && cron.split(" ").length !== 5) {
        throw new Error("Enter a cron expression with five fields.");
      }
      return {
        ...spec, cron, timezone: draft.timezone.trim() || "UTC", snapshot: draft.snapshot,
        misfire_policy: draft.misfire_policy, max_catchup_seconds: original?.max_catchup_seconds,
      };
    }
    case "ONE_SHOT_TIMER": {
      const time = new Date(draft.fire_at);
      if (Number.isNaN(time.getTime()) || localDateInput(time) !== draft.fire_at) {
        throw new Error("Choose a valid date and time in your local timezone.");
      }
      const originalDate = original?.fire_at;
      const fireAt = originalDate && localDateInput(new Date(originalDate)) === draft.fire_at
        ? originalDate : time.toISOString();
      if (new Date(fireAt).getTime() <= Date.now()) throw new Error("Choose a time in the future.");
      return { ...spec, fire_at: fireAt };
    }
    case "EVENT_STREAM": {
      const windowMs = Math.round(Number(draft.coalesce) * 1000);
      if (!Number.isFinite(windowMs) || windowMs < 1 || windowMs > 86400000) {
        throw new Error("Enter a coalesce window between 0.001 and 86,400 seconds.");
      }
      if (original?.signed_events && !draft.signingRef.trim()) throw new Error("Enter the current signing key reference.");
      return {
        ...spec, coalesce_window_ms: windowMs, max_batch_size: original?.max_batch_size,
        hmac_secret_ref: draft.signingRef.trim() || undefined,
      };
    }
  }
}

function operationID(operation: { current: { content: string; id: string } }, content: string) {
  if (operation.current.content !== content) {
    operation.current = { content, id: crypto.randomUUID() };
  }
  return operation.current.id;
}

export function TriggerEditor({ trigger, primary, personal, mode, allowSnapshot, allowPrep, bindings, onClose, onSave, onReload }: {
  trigger?: Trigger;
  primary: string;
  personal: boolean;
  mode: PulseMode;
  allowSnapshot: boolean;
  allowPrep: boolean;
  bindings: AgentBinding[];
  onClose: () => void;
  onSave: (row: Trigger) => void;
  onReload: (row: Trigger) => void;
}) {
  const [draft, setDraft] = useState(() => initialDraft(primary, trigger));
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [conflict, setConflict] = useState(false);
  const prep = draft.snapshot?.kind === "google_calendar_prep";
  const paused = trigger?.pause_reason === "CONNECTION_UNAVAILABLE";
  const enabled = allowSnapshot && draft.kind === "CRON" && (!prep || allowPrep);
  const bound = draft.agent_id === defaultAgent || bindings.some(binding => binding.agent_id === draft.agent_id);
  const accounts = useSnapshotAccounts(enabled ? draft.snapshot : undefined, bound ? draft.agent_id : undefined);
  const blocked = mode === "unverified" || (!!draft.snapshot && (!enabled || !accounts.valid)) ||
    (paused && (!draft.snapshot || draft.snapshot.kind !== trigger.snapshot?.kind));
  const operation = useRef({ content: "", id: "" });
  const installed = Array.from(new Set([defaultAgent, draft.agent_id, ...bindings.map((binding) => binding.agent_id)]));
  const names = new Map<string, number>();
  for (const id of installed) names.set(agentName(id), (names.get(agentName(id)) ?? 0) + 1);
  const set = <K extends keyof Draft>(key: K, value: Draft[K]) => setDraft((old) => ({ ...old, [key]: value }));

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (busy || conflict || blocked) return;
    setBusy(true);
    setError("");
    try {
      const spec = buildSpec(draft, trigger);
      if (!trigger) spec.operation_id = operationID(operation, JSON.stringify(spec));
      const request = jsonBody(spec);
      const saved = trigger
        ? await api<Trigger>(triggerPath(trigger.id), {
          ...request, method: "PUT", headers: { ...request.headers, ...ifMatch(trigger.revision) },
        })
        : await api<Trigger>("/triggers", request);
      if (spec.snapshot?.kind === "google_calendar_prep" && (
        !saved?.id || (trigger && saved.id !== trigger.id) || saved.agent_id !== spec.agent_id ||
        saved.session_id !== spec.session_id || saved.kind !== "CRON" ||
        saved.snapshot?.kind !== spec.snapshot.kind || saved.snapshot.connection_id !== spec.snapshot.connection_id ||
        saved.snapshot.prep_connection_id !== spec.snapshot.prep_connection_id
      )) throw new Error("Couldn’t confirm the calendar connections. Refresh your triggers before trying again.");
      onSave(saved);
    } catch (cause) {
      if (draft.snapshot && cause instanceof GatewayError && cause.status === 403) {
        setError(prep
          ? "Meeting checks were denied. Confirm this agent’s personal session and both Google grants. Refresh permissions before retrying."
          : "Snapshot denied. Check the account's permissions and the target agent's tool and connector policy.");
        accounts.refresh();
      } else {
        setError(pulseError(cause));
      }
      setConflict(triggerChanged(cause));
    } finally {
      setBusy(false);
    }
  }

  async function loadLatest() {
    if (!trigger || busy) return;
    setBusy(true);
    setError("");
    try {
      onReload(await api<Trigger>(triggerPath(trigger.id)));
    } catch (cause) {
      setError(pulseError(cause));
    } finally {
      setBusy(false);
    }
  }

  return (
    <PulseDialog title={trigger ? "Edit trigger" : "Create trigger"} busy={busy} onClose={onClose}>
      <form className="pulse-form" onSubmit={save}>
        {mode === "configuration" && <p className="pulse-notice">{configurationNotice}</p>}
        {mode === "scheduled" && personal && <p className="pulse-notice">{prep
          ? "Check every 5 minutes to catch changes in time. The schedule only reads your calendar."
          : personalNotice}</p>}
        <fieldset className="pulse-form-grid" disabled={busy}>
          <label className="studio-field">
            <span>Target agent</span>
            <select value={draft.agent_id} disabled={!!trigger} onChange={(event) => {
              const id = event.target.value;
              const session = id === defaultAgent ? primary : bindings.find((binding) => binding.agent_id === id)?.primary_session_id;
              setDraft((old) => ({ ...old, agent_id: id, session_id: session ?? "", snapshot: undefined }));
            }}>
              {installed.map(id => <option key={id} value={id}>
                {(names.get(agentName(id)) ?? 0) > 1 ? agentName(id) + " · " + id : agentName(id)}
              </option>)}
            </select>
          </label>
          <label className="studio-field">
            <span>Trigger type</span>
            <select value={draft.kind} disabled={!!trigger} onChange={(event) => {
              const kind = event.target.value as TriggerKind;
              setDraft(old => ({ ...old, kind, snapshot: undefined }));
            }}>
              {Object.entries(triggerKinds).map(([kind, label]) => <option key={kind} value={kind}>{label}</option>)}
            </select>
          </label>
          <label className="studio-field pulse-form-wide">
            <span>Session ID</span>
            <input className="pulse-mono" value={draft.session_id} onChange={(event) => {
              const session_id = event.target.value;
              setDraft(old => ({ ...old, session_id, snapshot: undefined }));
            }} readOnly={!!trigger} required />
          </label>
          {draft.kind === "CRON" && (
            <>
              <div className="pulse-form-wide pulse-cron">
                <label className="studio-field">
                  <span>Cron expression</span>
                  <input className="pulse-mono" value={draft.cron} onChange={(event) => set("cron", event.target.value)} spellCheck={false} required />
                </label>
                <div className="pulse-presets" role="group" aria-label="Schedule presets">
                  {(prep ? prepPresets : cronPresets).map(({ label, value }) => (
                    <button type="button" className="studio-button" key={value} aria-pressed={draft.cron === value} onClick={() => set("cron", value)}>{label}</button>
                  ))}
                </div>
              </div>
              <label className="studio-field">
                <span>Timezone</span>
                <input className="pulse-mono" value={draft.timezone} onChange={(event) => set("timezone", event.target.value)} placeholder="America/New_York" spellCheck={false} required />
              </label>
              <label className="studio-field">
                <span>If a run is missed</span>
                <select value={draft.misfire_policy} onChange={(event) => set("misfire_policy", event.target.value as Draft["misfire_policy"])}>
                  <option value="FIRE_ONCE_NOW">Run once when available</option>
                  <option value="SKIP_MISSED">Skip missed runs</option>
                </select>
              </label>
              {enabled && (
                <SnapshotFields selected={draft.snapshot} state={accounts} allowPrep={allowPrep} paused={paused} onChange={snapshot => {
                  set("snapshot", snapshot);
                  setError("");
                }} />
              )}
              {personal && mode !== "unverified" && (!allowSnapshot || !allowPrep) && !draft.snapshot && (
                <small className="pulse-form-wide" role="status">
                  {mode === "configuration" ? "Meeting changes require a PostgreSQL workspace with scheduling enabled."
                    : "Meeting changes are unavailable. Ask your administrator to check Google Calendar scopes, the approval inbox and worker support."}
                </small>
              )}
              {!enabled && draft.snapshot && (
                <div className="pulse-form-wide pulse-snapshot">
                  <p role="alert">{prep ? "Meeting preparation is unavailable in this workspace." : "This workspace cannot verify the saved read-only snapshot."}</p>
                  {!paused && <button type="button" className="studio-button" onClick={() => set("snapshot", undefined)}>Remove snapshot</button>}
                </div>
              )}
            </>
          )}
          {draft.kind === "ONE_SHOT_TIMER" && (
            <label className="studio-field pulse-form-wide">
              <span>Run at (local time)</span>
              <input type="datetime-local" value={draft.fire_at} onChange={(event) => set("fire_at", event.target.value)} required />
            </label>
          )}
          {draft.kind === "EVENT_STREAM" && (
            <>
              <label className="studio-field">
                <span>Coalesce window (seconds)</span>
                <input type="number" min="0.001" max="86400" step="0.001" value={draft.coalesce} onChange={(event) => set("coalesce", event.target.value)} required />
              </label>
              <label className="studio-field">
                <span>Signing key reference{trigger?.signed_events ? "" : " (optional)"}</span>
                <input className="pulse-mono" value={draft.signingRef} onChange={(event) => set("signingRef", event.target.value)} autoComplete="off" spellCheck={false} required={trigger?.signed_events} maxLength={128} />
              </label>
            </>
          )}
          <label className="studio-field pulse-form-wide">
            <span>{prep ? "Schedule label" : "Instruction"}</span>
            <textarea value={draft.instruction} onChange={(event) => set("instruction", event.target.value)} maxLength={8192}
              placeholder={prep ? "Watch for meeting changes" : personal ? "What should your briefing cover?" : "Tell the agent what to do when this trigger runs."} rows={prep ? 1 : 3} required />
            {prep && <small>The label helps you find this schedule. It cannot change the rule or grant permission.</small>}
          </label>
        </fieldset>
        {error && <p className="pulse-error" role="alert">{error}</p>}
        <div className="pulse-dialog-actions">
          <button type="button" className="studio-button" onClick={onClose} disabled={busy}>Cancel</button>
          {conflict
            ? <button type="button" className="studio-button" data-variant="primary" onClick={() => void loadLatest()} disabled={busy}>Load latest trigger</button>
            : <button type="submit" className="studio-button" data-variant="primary" disabled={busy || blocked}>
                {busy ? "Saving…" : mode === "configuration" ? "Save configuration" : trigger ? "Save changes" : "Create trigger"}
              </button>}
        </div>
      </form>
    </PulseDialog>
  );
}

export function TestEventDialog({ trigger, onClose, onSend }: {
  trigger: Trigger;
  onClose: () => void;
  onSend: (duplicate: boolean) => void;
}) {
  const [payload, setPayload] = useState("{}");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const operation = useRef({ content: "", id: "" });
  const secret = useRef<HTMLInputElement>(null);

  async function send(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (busy) return;
    setError("");
    setBusy(true);
    try {
      if (trigger.signed_events && !crypto.subtle) throw new Error("Open LampOS over HTTPS to sign a test event.");
      let data: unknown;
      try { data = JSON.parse(payload); }
      catch { throw new Error("Enter a valid JSON payload."); }
      const request = jsonBody({ external_event_id: operationID(operation, JSON.stringify(data)), trigger_revision: trigger.revision, payload: data });
      const body = new TextEncoder().encode(String(request.body));
      if (body.byteLength > 65536) throw new Error("The test event must fit within 64 KiB.");
      const headers = new Headers(request.headers);
      if (trigger.signed_events) {
        const bytes = new TextEncoder().encode(secret.current?.value ?? "");
        if (bytes.byteLength < 32 || bytes.byteLength > 1024) throw new Error("Enter a signing key between 32 and 1,024 bytes.");
        const key = await crypto.subtle.importKey("raw", bytes, { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
        const digest = await crypto.subtle.sign("HMAC", key, body);
        const hex = Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, "0")).join("");
        headers.set("X-Lamp-Signature-256", "sha256=" + hex);
      }
      const receipt = await api<{ duplicate: boolean }>(triggerPath(trigger.id) + "/events", { ...request, headers });
      onSend(receipt.duplicate);
    } catch (cause) {
      setError(pulseError(cause));
    } finally {
      if (secret.current) secret.current.value = "";
      setBusy(false);
    }
  }

  return (
    <PulseDialog title="Send test event" busy={busy} onClose={onClose}>
      <form className="pulse-form" onSubmit={send}>
        <label className="studio-field">
          <span>JSON payload</span>
          <textarea className="pulse-mono" value={payload} onChange={(event) => setPayload(event.target.value)} spellCheck={false} rows={6} disabled={busy} required />
        </label>
        {trigger.signed_events && (
          <label className="studio-field">
            <span>Webhook signing key</span>
            <input ref={secret} type="password" autoComplete="off" disabled={busy} required />
            <small>LampOS uses this key in your browser to sign the request.</small>
          </label>
        )}
        {error && <p className="pulse-error" role="alert">{error}</p>}
        <div className="pulse-dialog-actions">
          <button type="button" className="studio-button" onClick={onClose} disabled={busy}>Cancel</button>
          <button type="submit" className="studio-button" data-variant="primary" disabled={busy}>{busy ? "Sending…" : "Send test event"}</button>
        </div>
      </form>
    </PulseDialog>
  );
}
