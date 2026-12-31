import { api, errorMessage, GatewayError } from "../../lib/gateway";
import type { Snapshot } from "../../lib/connectorSnapshots";

export const triggerKinds = {
  CRON: "Schedule",
  ONE_SHOT_TIMER: "One-time timer",
  EVENT_STREAM: "Event stream",
} as const;

export type TriggerKind = keyof typeof triggerKinds;
type MisfirePolicy = "FIRE_ONCE_NOW" | "SKIP_MISSED";
export type PulseMode = "scheduled" | "configuration" | "unverified";

export const configurationNotice = "Configuration only. These triggers never run, cannot receive events and disappear on restart.";
export const personalNotice = "Personal subscriptions run in the background. They cannot send email or write to connected apps. Review proposed actions in your Pulse inbox.";

export interface TriggerSpec {
  agent_id: string;
  session_id: string;
  kind: TriggerKind;
  instruction: string;
  cron?: string;
  snapshot?: Snapshot;
  timezone?: string;
  misfire_policy?: MisfirePolicy;
  max_catchup_seconds?: number;
  fire_at?: string;
  coalesce_window_ms?: number;
  max_batch_size?: number;
  hmac_secret_ref?: string;
  operation_id?: string;
}

export interface Trigger extends Omit<TriggerSpec, "hmac_secret_ref"> {
  id: string;
  status: "ACTIVE" | "COMPLETED" | "CANCELED";
  pause_reason?: "CONNECTION_UNAVAILABLE";
  revision: number;
  signed_events: boolean;
  next_fire_at?: string;
  updated_at: string;
}

export const triggerPath = (id: string) => "/triggers/" + encodeURIComponent(id);
export const ifMatch = (revision: number) => ({ "If-Match": '"' + revision + '"' });
export const triggerChanged = (error: unknown) => error instanceof GatewayError && error.status === 412;

export function pulseError(error: unknown) {
  if (error instanceof GatewayError) {
    switch (error.status) {
      case 400: return "Review the trigger settings and try again.";
      case 403: return "The workspace denied this request.";
      case 404: return "The trigger or target session could not be found.";
      case 409: return error.message === "trigger_pending_events"
        ? "This stream has pending events. Wait for processing to finish or cancel the trigger before changing its instructions or signing key."
        : "The trigger could not accept this change. Refresh its status before trying again.";
      case 412: return "This trigger changed. Load the latest revision before trying again.";
      case 413: return "The request must fit within 64 KiB.";
      case 429: return "The event queue is full. Try again shortly.";
      case 503: return "Pulse is currently unavailable. Try again later.";
    }
  }
  return errorMessage(error);
}

export async function listTriggers(signal: AbortSignal) {
  const result: Trigger[] = [];
  let after = "";
  for (;;) {
    const query = new URLSearchParams({ limit: "200" });
    if (after) query.set("after", after);
    const rows = await api<Trigger[]>("/triggers?" + query, { signal });
    result.push(...rows);
    if (rows.length < 200) return result;
    const last = rows[rows.length - 1].id;
    if (!last || last === after) throw new Error("Could not load the next page of triggers.");
    after = last;
  }
}

export function localDateInput(date: Date) {
  const digits = (value: number) => String(value).padStart(2, "0");
  return date.getFullYear() + "-" + digits(date.getMonth() + 1) + "-" + digits(date.getDate())
    + "T" + digits(date.getHours()) + ":" + digits(date.getMinutes());
}

export function displayDate(value: string, timezone?: string) {
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return "—";
  const style = { dateStyle: "medium", timeStyle: "short" } as const;
  try {
    return new Intl.DateTimeFormat(undefined, { ...style, timeZone: timezone }).format(date);
  } catch {
    return new Intl.DateTimeFormat(undefined, style).format(date);
  }
}
